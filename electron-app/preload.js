// ============================================
// PRELOAD.JS - Electron Preload Script
// Bridge between main process and renderer
// ============================================

const { contextBridge, ipcRenderer } = require('electron');

// Expose protected methods to renderer process
contextBridge.exposeInMainWorld('electronAPI', {
  // ============================================
  // ALERTS API
  // ============================================
  
  /**
   * Fetch all alerts from backend
   * @param {Object} filters - Filter options (status, type, limit, offset)
   * @returns {Promise<Object>} - { success: boolean, data: Array }
   */
  fetchAlerts: (filters) => ipcRenderer.invoke('fetch-alerts', filters),
  
  /**
   * Update alert status
   * @param {Object} data - { alertId: number, status: string }
   * @returns {Promise<Object>}
   */
  updateAlertStatus: (data) => ipcRenderer.invoke('update-alert-status', data),
  
  // ============================================
  // DATA SOURCES API
  // ============================================
  
  /**
   * Fetch all data sources (CCTV, drones, sensors)
   * @returns {Promise<Object>}
   */
  fetchSources: () => ipcRenderer.invoke('fetch-sources'),
  
  // ============================================
  // DASHBOARD API
  // ============================================
  
  /**
   * Fetch dashboard statistics
   * @returns {Promise<Object>} - { success: boolean, data: Object }
   */
  fetchDashboardStats: () => ipcRenderer.invoke('fetch-dashboard-stats'),
  
  // ============================================
  // FILE UPLOAD API
  // ============================================
  
  /**
   * Upload file to backend
   * @param {Object} data - { fileType: string, metadata: Object }
   * fileType: 'video' | 'image' | 'seismic' | 'humint'
   * @returns {Promise<Object>}
   */
  uploadFile: (data) => ipcRenderer.invoke('upload-file', data),
  
  /**
   * Check analysis job status
   * @param {string} jobId - Job ID returned from upload
   * @returns {Promise<Object>}
   */
  checkAnalysisStatus: (jobId) => ipcRenderer.invoke('check-analysis-status', jobId),
  
  // ============================================
  // REAL-TIME EVENTS (WebSocket)
  // ============================================
  
  /**
   * Listen for new alerts
   * @param {Function} callback - Called when new alert arrives
   */
  onNewAlert: (callback) => {
    ipcRenderer.on('new-alert', (event, data) => callback(data));
  },
  
  /**
   * Listen for upload progress
   * @param {Function} callback - Called with progress updates
   */
  onUploadProgress: (callback) => {
    ipcRenderer.on('upload-progress', (event, data) => callback(data));
  },
  
  /**
   * Listen for WebSocket connection status
   * @param {Function} callback - Called when connection status changes
   */
  onWSStatus: (callback) => {
    ipcRenderer.on('ws-status', (event, data) => callback(data));
  },
  
  // ============================================
  // WINDOW CONTROLS
  // ============================================
  
  /**
   * Minimize window
   */
  minimizeWindow: () => ipcRenderer.send('minimize-window'),
  
  /**
   * Maximize/restore window
   */
  maximizeWindow: () => ipcRenderer.send('maximize-window'),
  
  /**
   * Close window
   */
  closeWindow: () => ipcRenderer.send('close-window'),
  
  // ============================================
  // SYSTEM INFO
  // ============================================
  
  /**
   * Get system information
   * @returns {Object} - { platform: string, arch: string, version: string }
   */
  getSystemInfo: () => ({
    platform: process.platform,
    arch: process.arch,
    electronVersion: process.versions.electron,
    nodeVersion: process.versions.node
  })
});

// ============================================
// SECURITY NOTE
// ============================================
// This preload script uses contextBridge to safely expose
// specific APIs to the renderer process. This prevents
// the renderer from having full access to Node.js APIs,
// which would be a security risk.
//
// The renderer can only call the functions defined above,
// nothing else from Node.js or Electron.
// ============================================
