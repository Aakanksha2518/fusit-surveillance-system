// ============================================
// ELECTRON MAIN PROCESS (main.js)
// ============================================

const { app, BrowserWindow, ipcMain, dialog } = require('electron');
const path = require('path');
const fs = require('fs');
const FormData = require('form-data');
const axios = require('axios');
const WebSocket = require('ws');

// Configuration
const API_BASE_URL = process.env.FUSIT_API_URL || 'http://localhost:8000';
const WS_URL = process.env.FUSIT_WS_URL || 'ws://localhost:8000';

let mainWindow;
let wsConnection;

function createWindow() {
  mainWindow = new BrowserWindow({
    width: 1920,
    height: 1080,
    minWidth: 1280,
    minHeight: 720,
    webPreferences: {
      nodeIntegration: false,
      contextIsolation: true,
      preload: path.join(__dirname, 'preload.js')
    },
    icon: path.join(__dirname, 'assets/icon.png'),
    backgroundColor: '#0f172a',
    titleBarStyle: 'hidden',
    frame: false
  });

  // Load React app
  if (process.env.NODE_ENV === 'development') {
    mainWindow.loadURL('http://localhost:3000');
    mainWindow.webContents.openDevTools();
  } else {
    mainWindow.loadFile(path.join(__dirname, 'build/index.html'));
  }

  // Initialize WebSocket connection
  initWebSocket();
}

app.whenReady().then(() => {
  createWindow();

  app.on('activate', () => {
    if (BrowserWindow.getAllWindows().length === 0) {
      createWindow();
    }
  });
});

app.on('window-all-closed', () => {
  if (process.platform !== 'darwin') {
    app.quit();
  }
});

// ============================================
// WEBSOCKET CONNECTION
// ============================================

function initWebSocket() {
  wsConnection = new WebSocket(`${WS_URL}/ws/alerts`);

  wsConnection.on('open', () => {
    console.log('✓ WebSocket connected');
    mainWindow.webContents.send('ws-status', { connected: true });
  });

  wsConnection.on('message', (data) => {
    const message = JSON.parse(data);
    // Forward real-time alerts to renderer
    mainWindow.webContents.send('new-alert', message);
  });

  wsConnection.on('close', () => {
    console.log('✗ WebSocket disconnected, reconnecting...');
    mainWindow.webContents.send('ws-status', { connected: false });
    setTimeout(initWebSocket, 5000); // Reconnect after 5s
  });

  wsConnection.on('error', (error) => {
    console.error('WebSocket error:', error);
  });
}

// ============================================
// IPC HANDLERS - API COMMUNICATION
// ============================================

// Fetch alerts
ipcMain.handle('fetch-alerts', async (event, filters) => {
  try {
    const params = new URLSearchParams(filters);
    const response = await axios.get(`${API_BASE_URL}/api/v1/alerts?${params}`);
    return { success: true, data: response.data };
  } catch (error) {
    return { success: false, error: error.message };
  }
});

// Fetch data sources
ipcMain.handle('fetch-sources', async () => {
  try {
    const response = await axios.get(`${API_BASE_URL}/api/v1/sources`);
    return { success: true, data: response.data };
  } catch (error) {
    return { success: false, error: error.message };
  }
});

// Fetch dashboard stats
ipcMain.handle('fetch-dashboard-stats', async () => {
  try {
    const response = await axios.get(`${API_BASE_URL}/api/v1/stats/dashboard`);
    return { success: true, data: response.data };
  } catch (error) {
    return { success: false, error: error.message };
  }
});

// Update alert status
ipcMain.handle('update-alert-status', async (event, { alertId, status }) => {
  try {
    const response = await axios.patch(
      `${API_BASE_URL}/api/v1/alerts/${alertId}/status`,
      { status }
    );
    return { success: true, data: response.data };
  } catch (error) {
    return { success: false, error: error.message };
  }
});

// ============================================
// FILE UPLOAD HANDLERS
// ============================================

// Open file dialog and upload
ipcMain.handle('upload-file', async (event, { fileType, metadata }) => {
  try {
    // Show file picker
    const result = await dialog.showOpenDialog(mainWindow, {
      properties: ['openFile', 'multiSelections'],
      filters: getFileFilters(fileType)
    });

    if (result.canceled) {
      return { success: false, error: 'Upload cancelled' };
    }

    const filePaths = result.filePaths;
    const uploadResults = [];

    for (const filePath of filePaths) {
      const uploadResult = await uploadSingleFile(filePath, fileType, metadata);
      uploadResults.push(uploadResult);
    }

    return { success: true, data: uploadResults };
  } catch (error) {
    return { success: false, error: error.message };
  }
});

async function uploadSingleFile(filePath, fileType, metadata) {
  const form = new FormData();
  form.append('file', fs.createReadStream(filePath));
  form.append('source_type', fileType);
  form.append('location', metadata.location || '');
  form.append('coordinates', JSON.stringify(metadata.coordinates || {}));
  form.append('metadata', JSON.stringify(metadata || {}));

  const endpoint = getUploadEndpoint(fileType);

  try {
    const response = await axios.post(`${API_BASE_URL}${endpoint}`, form, {
      headers: form.getHeaders(),
      maxContentLength: Infinity,
      maxBodyLength: Infinity,
      onUploadProgress: (progressEvent) => {
        const percentCompleted = Math.round((progressEvent.loaded * 100) / progressEvent.total);
        mainWindow.webContents.send('upload-progress', {
          fileName: path.basename(filePath),
          progress: percentCompleted
        });
      }
    });

    return {
      fileName: path.basename(filePath),
      jobId: response.data.job_id,
      status: 'uploaded'
    };
  } catch (error) {
    return {
      fileName: path.basename(filePath),
      error: error.message,
      status: 'failed'
    };
  }
}

function getUploadEndpoint(fileType) {
  const endpoints = {
    'video': '/api/v1/upload/video',
    'image': '/api/v1/upload/image',
    'seismic': '/api/v1/upload/seismic',
    'humint': '/api/v1/upload/humint'
  };
  return endpoints[fileType] || '/api/v1/upload/video';
}

function getFileFilters(fileType) {
  const filters = {
    'video': [{ name: 'Videos', extensions: ['mp4', 'avi', 'mov', 'mkv'] }],
    'image': [{ name: 'Images', extensions: ['jpg', 'jpeg', 'png', 'bmp'] }],
    'seismic': [{ name: 'Data Files', extensions: ['csv', 'json', 'txt'] }],
    'humint': [{ name: 'Documents', extensions: ['pdf', 'txt', 'docx'] }]
  };
  return filters[fileType] || [{ name: 'All Files', extensions: ['*'] }];
}

// Check analysis job status
ipcMain.handle('check-analysis-status', async (event, jobId) => {
  try {
    const response = await axios.get(`${API_BASE_URL}/api/v1/analysis/${jobId}`);
    return { success: true, data: response.data };
  } catch (error) {
    return { success: false, error: error.message };
  }
});

// ============================================
// WINDOW CONTROLS
// ============================================

ipcMain.on('minimize-window', () => {
  mainWindow.minimize();
});

ipcMain.on('maximize-window', () => {
  if (mainWindow.isMaximized()) {
    mainWindow.unmaximize();
  } else {
    mainWindow.maximize();
  }
});

ipcMain.on('close-window', () => {
  mainWindow.close();
});

// ============================================
// PRELOAD SCRIPT (preload.js)
// ============================================

/*
// Save this as preload.js
const { contextBridge, ipcRenderer } = require('electron');

contextBridge.exposeInMainWorld('electronAPI', {
  // Alerts
  fetchAlerts: (filters) => ipcRenderer.invoke('fetch-alerts', filters),
  updateAlertStatus: (data) => ipcRenderer.invoke('update-alert-status', data),
  
  // Data sources
  fetchSources: () => ipcRenderer.invoke('fetch-sources'),
  
  // Dashboard
  fetchDashboardStats: () => ipcRenderer.invoke('fetch-dashboard-stats'),
  
  // File uploads
  uploadFile: (data) => ipcRenderer.invoke('upload-file', data),
  checkAnalysisStatus: (jobId) => ipcRenderer.invoke('check-analysis-status', jobId),
  
  // Real-time events
  onNewAlert: (callback) => ipcRenderer.on('new-alert', (event, data) => callback(data)),
  onUploadProgress: (callback) => ipcRenderer.on('upload-progress', (event, data) => callback(data)),
  onWSStatus: (callback) => ipcRenderer.on('ws-status', (event, data) => callback(data)),
  
  // Window controls
  minimizeWindow: () => ipcRenderer.send('minimize-window'),
  maximizeWindow: () => ipcRenderer.send('maximize-window'),
  closeWindow: () => ipcRenderer.send('close-window')
});
*/

// ============================================
// REACT INTEGRATION EXAMPLE (App.jsx)
// ============================================

/*
// In your React app, use the Electron API like this:

import React, { useEffect, useState } from 'react';

function Dashboard() {
  const [alerts, setAlerts] = useState([]);
  const [stats, setStats] = useState({});
  const [wsConnected, setWsConnected] = useState(false);

  useEffect(() => {
    // Load initial data
    loadDashboardData();

    // Listen for real-time alerts
    window.electronAPI.onNewAlert((alert) => {
      setAlerts(prev => [alert, ...prev]);
      // Show notification
      new Notification('New Alert', {
        body: alert.title,
        icon: '/icon.png'
      });
    });

    // Listen for WebSocket status
    window.electronAPI.onWSStatus((status) => {
      setWsConnected(status.connected);
    });
  }, []);

  const loadDashboardData = async () => {
    const statsResult = await window.electronAPI.fetchDashboardStats();
    if (statsResult.success) {
      setStats(statsResult.data);
    }

    const alertsResult = await window.electronAPI.fetchAlerts({ limit: 50 });
    if (alertsResult.success) {
      setAlerts(alertsResult.data);
    }
  };

  const handleFileUpload = async (fileType) => {
    const result = await window.electronAPI.uploadFile({
      fileType,
      metadata: {
        location: 'Sector 12-A',
        coordinates: { lat: 34.2847, lng: 74.8123 }
      }
    });

    if (result.success) {
      console.log('Files uploaded:', result.data);
      
      // Poll for analysis results
      result.data.forEach(upload => {
        pollAnalysisStatus(upload.jobId);
      });
    }
  };

  const pollAnalysisStatus = async (jobId) => {
    const interval = setInterval(async () => {
      const result = await window.electronAPI.checkAnalysisStatus(jobId);
      
      if (result.success && result.data.status === 'completed') {
        clearInterval(interval);
        console.log('Analysis complete!', result.data);
        loadDashboardData(); // Refresh dashboard
      }
    }, 3000); // Check every 3 seconds
  };

  const handleAlertAction = async (alertId, status) => {
    const result = await window.electronAPI.updateAlertStatus({
      alertId,
      status
    });

    if (result.success) {
      loadDashboardData();
    }
  };

  return (
    <div className="dashboard">
      <div className="status-indicator">
        WebSocket: {wsConnected ? '🟢 Connected' : '🔴 Disconnected'}
      </div>
      
      <div className="stats">
        <h2>Dashboard Statistics</h2>
        <p>Active Threats: {stats.active_threats}</p>
        <p>Live Feeds: {stats.live_feeds}</p>
        <p>AI Confidence: {stats.ai_confidence_avg}%</p>
      </div>

      <div className="upload-section">
        <button onClick={() => handleFileUpload('video')}>Upload Video</button>
        <button onClick={() => handleFileUpload('image')}>Upload Image</button>
        <button onClick={() => handleFileUpload('seismic')}>Upload Seismic Data</button>
      </div>

      <div className="alerts">
        {alerts.map(alert => (
          <div key={alert.id} className="alert-card">
            <h3>{alert.title}</h3>
            <p>{alert.description}</p>
            <button onClick={() => handleAlertAction(alert.id, 'reviewed')}>
              Mark Reviewed
            </button>
            <button onClick={() => handleAlertAction(alert.id, 'resolved')}>
              Resolve
            </button>
          </div>
        ))}
      </div>
    </div>
  );
}
*/

// ============================================
// PACKAGE.JSON
// ============================================

/*
{
  "name": "fusit-desktop",
  "version": "1.0.0",
  "description": "FusIT AI Surveillance Desktop Application",
  "main": "main.js",
  "scripts": {
    "start": "electron .",
    "dev": "NODE_ENV=development electron .",
    "build": "electron-builder",
    "build:win": "electron-builder --win",
    "build:linux": "electron-builder --linux"
  },
  "build": {
    "appId": "com.fusit.desktop",
    "productName": "FusIT Command",
    "directories": {
      "output": "dist"
    },
    "files": [
      "build/**/*",
      "main.js",
      "preload.js",
      "assets/**/*"
    ],
    "win": {
      "target": "nsis",
      "icon": "assets/icon.ico"
    },
    "linux": {
      "target": ["AppImage", "deb"],
      "icon": "assets/icon.png",
      "category": "Security"
    }
  },
  "dependencies": {
    "axios": "^1.6.0",
    "ws": "^8.14.0",
    "form-data": "^4.0.0"
  },
  "devDependencies": {
    "electron": "^27.0.0",
    "electron-builder": "^24.6.0"
  }
}
*/

// ============================================
// BUILD INSTRUCTIONS
// ============================================

/*
1. Install dependencies:
   npm install

2. Development mode:
   npm run dev

3. Build for production:
   npm run build

4. Build for specific platform:
   npm run build:win    (Windows)
   npm run build:linux  (Linux)

5. The built application will be in the 'dist' folder

DEPLOYMENT NOTES:
- For military deployment, ensure the app runs on air-gapped networks
- Configure API_BASE_URL to point to on-premise servers
- Use certificate pinning for API communication
- Enable auto-update only for approved update channels
- Store logs locally with encryption
*/
