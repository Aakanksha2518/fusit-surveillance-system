-- ============================================
-- FusIT Database Schema
-- PostgreSQL 15+ with PostGIS extension
-- ============================================

-- Enable extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "postgis";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";  -- For text search

-- ============================================
-- CORE TABLES
-- ============================================

-- Data Sources (CCTV, Drones, Satellites, Sensors)
CREATE TABLE data_sources (
    id VARCHAR(100) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    source_type VARCHAR(50) NOT NULL CHECK (source_type IN ('cctv', 'drone', 'satellite', 'seismic', 'humint', 'radar')),
    location VARCHAR(255) NOT NULL,
    coordinates GEOMETRY(POINT, 4326),  -- PostGIS for geospatial data
    status VARCHAR(20) DEFAULT 'active' CHECK (status IN ('active', 'idle', 'offline', 'maintenance')),
    stream_url TEXT,
    installation_date TIMESTAMP,
    last_active TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    metadata JSONB,  -- Store additional properties
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index for geospatial queries
CREATE INDEX idx_data_sources_location ON data_sources USING GIST(coordinates);
CREATE INDEX idx_data_sources_type ON data_sources(source_type);
CREATE INDEX idx_data_sources_status ON data_sources(status);

-- Alerts
CREATE TABLE alerts (
    id SERIAL PRIMARY KEY,
    alert_type VARCHAR(20) NOT NULL CHECK (alert_type IN ('critical', 'warning', 'info')),
    title VARCHAR(255) NOT NULL,
    description TEXT,
    location VARCHAR(255) NOT NULL,
    coordinates GEOMETRY(POINT, 4326),
    confidence DECIMAL(5,2) NOT NULL CHECK (confidence >= 0 AND confidence <= 100),
    threat_category VARCHAR(50) CHECK (threat_category IN (
        'infiltration', 'suspicious_movement', 'weapon_detection', 
        'gathering', 'tunnel_activity', 'unknown'
    )),
    source_id VARCHAR(100) REFERENCES data_sources(id),
    source_type VARCHAR(50),
    timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    video_path TEXT,
    image_path TEXT,
    metadata JSONB,
    status VARCHAR(20) DEFAULT 'active' CHECK (status IN ('active', 'reviewed', 'resolved', 'false_positive')),
    reviewed_by VARCHAR(100),
    reviewed_at TIMESTAMP,
    resolution_notes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for alert queries
CREATE INDEX idx_alerts_timestamp ON alerts(timestamp DESC);
CREATE INDEX idx_alerts_type ON alerts(alert_type);
CREATE INDEX idx_alerts_status ON alerts(status);
CREATE INDEX idx_alerts_location ON alerts USING GIST(coordinates);
CREATE INDEX idx_alerts_source ON alerts(source_id);
CREATE INDEX idx_alerts_confidence ON alerts(confidence DESC);

-- AI Analysis Results
CREATE TABLE ai_analysis (
    id SERIAL PRIMARY KEY,
    job_id VARCHAR(100) UNIQUE NOT NULL,
    alert_id INTEGER REFERENCES alerts(id),
    model_name VARCHAR(100) NOT NULL,
    model_version VARCHAR(50),
    input_type VARCHAR(50) CHECK (input_type IN ('video', 'image', 'seismic', 'text')),
    input_path TEXT NOT NULL,
    confidence DECIMAL(5,2),
    anomaly_score DECIMAL(5,2),
    detected_objects JSONB,  -- Array of detected objects with bounding boxes
    frame_annotations JSONB,  -- Frame-by-frame analysis for videos
    processing_time_ms INTEGER,
    status VARCHAR(20) DEFAULT 'queued' CHECK (status IN ('queued', 'processing', 'completed', 'failed')),
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP
);

CREATE INDEX idx_ai_analysis_job ON ai_analysis(job_id);
CREATE INDEX idx_ai_analysis_alert ON ai_analysis(alert_id);
CREATE INDEX idx_ai_analysis_status ON ai_analysis(status);

-- Uploaded Files Tracking
CREATE TABLE uploaded_files (
    id SERIAL PRIMARY KEY,
    file_name VARCHAR(255) NOT NULL,
    file_path TEXT NOT NULL,
    file_type VARCHAR(50) NOT NULL,
    file_size BIGINT,
    source_type VARCHAR(50),
    upload_location VARCHAR(255),
    upload_coordinates GEOMETRY(POINT, 4326),
    metadata JSONB,
    uploaded_by VARCHAR(100),
    uploaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed BOOLEAN DEFAULT FALSE,
    job_id VARCHAR(100)
);

CREATE INDEX idx_uploaded_files_type ON uploaded_files(file_type);
CREATE INDEX idx_uploaded_files_processed ON uploaded_files(processed);
CREATE INDEX idx_uploaded_files_job ON uploaded_files(job_id);

-- ============================================
-- INTELLIGENCE DATA TABLES
-- ============================================

-- HUMINT Reports
CREATE TABLE humint_reports (
    id SERIAL PRIMARY KEY,
    report_title VARCHAR(255),
    report_content TEXT NOT NULL,
    source_description VARCHAR(255),
    location VARCHAR(255),
    coordinates GEOMETRY(POINT, 4326),
    reliability_score DECIMAL(3,2) CHECK (reliability_score >= 0 AND reliability_score <= 1),
    classification_level VARCHAR(50),
    tags TEXT[],  -- Array of tags for categorization
    file_path TEXT,
    summary TEXT,  -- AI-generated summary
    key_entities JSONB,  -- Extracted names, locations, dates
    reported_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_humint_location ON humint_reports USING GIST(coordinates);
CREATE INDEX idx_humint_tags ON humint_reports USING GIN(tags);
CREATE INDEX idx_humint_entities ON humint_reports USING GIN(key_entities);

-- Seismic Events
CREATE TABLE seismic_events (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(100) REFERENCES data_sources(id),
    magnitude DECIMAL(5,2),
    frequency_hz DECIMAL(8,2),
    duration_seconds INTEGER,
    location VARCHAR(255),
    coordinates GEOMETRY(POINT, 4326),
    event_type VARCHAR(50) CHECK (event_type IN ('natural', 'artificial', 'tunnel', 'explosion', 'unknown')),
    confidence DECIMAL(5,2),
    waveform_data JSONB,  -- Store time-series data
    detected_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_seismic_sensor ON seismic_events(sensor_id);
CREATE INDEX idx_seismic_location ON seismic_events USING GIST(coordinates);
CREATE INDEX idx_seismic_detected ON seismic_events(detected_at DESC);

-- ============================================
-- OPERATIONAL TABLES
-- ============================================

-- Users (Army Officers)
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    username VARCHAR(100) UNIQUE NOT NULL,
    full_name VARCHAR(255) NOT NULL,
    rank VARCHAR(50),
    unit VARCHAR(100),
    email VARCHAR(255),
    phone VARCHAR(20),
    role VARCHAR(50) CHECK (role IN ('admin', 'commander', 'analyst', 'operator')),
    permissions JSONB,
    last_login TIMESTAMP,
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_users_username ON users(username);
CREATE INDEX idx_users_role ON users(role);

-- Audit Log
CREATE TABLE audit_log (
    id SERIAL PRIMARY KEY,
    user_id INTEGER REFERENCES users(id),
    action VARCHAR(100) NOT NULL,
    entity_type VARCHAR(50),  -- alert, source, report, etc.
    entity_id VARCHAR(100),
    details JSONB,
    ip_address INET,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_audit_user ON audit_log(user_id);
CREATE INDEX idx_audit_timestamp ON audit_log(timestamp DESC);
CREATE INDEX idx_audit_action ON audit_log(action);

-- Patrol Units
CREATE TABLE patrol_units (
    id SERIAL PRIMARY KEY,
    unit_name VARCHAR(100) NOT NULL,
    unit_type VARCHAR(50),
    commander_id INTEGER REFERENCES users(id),
    current_location VARCHAR(255),
    current_coordinates GEOMETRY(POINT, 4326),
    status VARCHAR(20) CHECK (status IN ('active', 'on_patrol', 'responding', 'resting', 'offline')),
    assigned_sector VARCHAR(100),
    personnel_count INTEGER,
    equipment JSONB,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_patrol_location ON patrol_units USING GIST(current_coordinates);
CREATE INDEX idx_patrol_status ON patrol_units(status);

-- Alert Responses (Tracking dispatch and resolution)
CREATE TABLE alert_responses (
    id SERIAL PRIMARY KEY,
    alert_id INTEGER REFERENCES alerts(id),
    patrol_unit_id INTEGER REFERENCES patrol_units(id),
    dispatched_by INTEGER REFERENCES users(id),
    dispatched_at TIMESTAMP NOT NULL,
    arrived_at TIMESTAMP,
    resolved_at TIMESTAMP,
    response_time_minutes INTEGER,
    outcome VARCHAR(50),
    notes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_responses_alert ON alert_responses(alert_id);
CREATE INDEX idx_responses_unit ON alert_responses(patrol_unit_id);

-- ============================================
-- ANALYTICS & REPORTING TABLES
-- ============================================

-- Daily Statistics (Pre-aggregated for dashboard)
CREATE TABLE daily_statistics (
    id SERIAL PRIMARY KEY,
    stat_date DATE UNIQUE NOT NULL,
    total_alerts INTEGER DEFAULT 0,
    critical_alerts INTEGER DEFAULT 0,
    warning_alerts INTEGER DEFAULT 0,
    info_alerts INTEGER DEFAULT 0,
    false_positives INTEGER DEFAULT 0,
    avg_confidence DECIMAL(5,2),
    avg_response_time_minutes DECIMAL(8,2),
    active_sources INTEGER DEFAULT 0,
    patrol_units_deployed INTEGER DEFAULT 0,
    data_volume_gb DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_daily_stats_date ON daily_statistics(stat_date DESC);

-- Threat Patterns (ML-detected patterns over time)
CREATE TABLE threat_patterns (
    id SERIAL PRIMARY KEY,
    pattern_type VARCHAR(100),
    description TEXT,
    location_cluster VARCHAR(255),
    coordinates GEOMETRY(POINT, 4326),
    frequency_count INTEGER,
    time_pattern VARCHAR(50),  -- 'night', 'dawn', 'seasonal', etc.
    confidence DECIMAL(5,2),
    first_detected TIMESTAMP,
    last_detected TIMESTAMP,
    related_alerts INTEGER[],  -- Array of alert IDs
    metadata JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_patterns_location ON threat_patterns USING GIST(coordinates);
CREATE INDEX idx_patterns_type ON threat_patterns(pattern_type);

-- ============================================
-- VIEWS FOR COMMON QUERIES
-- ============================================

-- Active Threats View
CREATE VIEW active_threats AS
SELECT 
    a.id,
    a.alert_type,
    a.title,
    a.location,
    ST_AsGeoJSON(a.coordinates) as coordinates_geojson,
    a.confidence,
    a.threat_category,
    a.timestamp,
    ds.name as source_name,
    ds.source_type,
    EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - a.timestamp))/60 as age_minutes
FROM alerts a
LEFT JOIN data_sources ds ON a.source_id = ds.id
WHERE a.status = 'active'
ORDER BY a.timestamp DESC;

-- Dashboard Summary View
CREATE VIEW dashboard_summary AS
SELECT 
    COUNT(CASE WHEN status = 'active' THEN 1 END) as active_threats,
    COUNT(CASE WHEN status = 'active' AND alert_type = 'critical' THEN 1 END) as critical_threats,
    (SELECT COUNT(*) FROM data_sources WHERE status = 'active') as active_sources,
    (SELECT COUNT(*) FROM patrol_units WHERE status IN ('active', 'on_patrol')) as active_patrols,
    (SELECT AVG(confidence) FROM alerts WHERE status = 'active') as avg_confidence,
    (SELECT COUNT(*) FROM alerts WHERE DATE(timestamp) = CURRENT_DATE) as alerts_today
FROM alerts
WHERE timestamp > CURRENT_TIMESTAMP - INTERVAL '24 hours';

-- Source Performance View
CREATE VIEW source_performance AS
SELECT 
    ds.id,
    ds.name,
    ds.source_type,
    ds.location,
    COUNT(a.id) as alerts_generated,
    AVG(a.confidence) as avg_alert_confidence,
    MAX(a.timestamp) as last_alert_time,
    EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - ds.last_active))/60 as minutes_since_active
FROM data_sources ds
LEFT JOIN alerts a ON ds.id = a.source_id
GROUP BY ds.id, ds.name, ds.source_type, ds.location, ds.last_active;

-- ============================================
-- FUNCTIONS & TRIGGERS
-- ============================================

-- Auto-update timestamp trigger
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Apply trigger to relevant tables
CREATE TRIGGER update_data_sources_updated_at
    BEFORE UPDATE ON data_sources
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_humint_reports_updated_at
    BEFORE UPDATE ON humint_reports
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Calculate response time automatically
CREATE OR REPLACE FUNCTION calculate_response_time()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.resolved_at IS NOT NULL AND NEW.dispatched_at IS NOT NULL THEN
        NEW.response_time_minutes = EXTRACT(EPOCH FROM (NEW.resolved_at - NEW.dispatched_at))/60;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER calc_alert_response_time
    BEFORE INSERT OR UPDATE ON alert_responses
    FOR EACH ROW
    EXECUTE FUNCTION calculate_response_time();

-- ============================================
-- SAMPLE QUERIES FOR APPLICATION
-- ============================================

-- Get all active alerts with geospatial filtering
-- SELECT * FROM active_threats 
-- WHERE ST_DWithin(
--     coordinates,
--     ST_SetSRID(ST_MakePoint(74.8123, 34.2847), 4326),
--     5000  -- 5km radius
-- );

-- Get threat heatmap data
-- SELECT 
--     location,
--     ST_AsGeoJSON(coordinates) as coords,
--     COUNT(*) as alert_count,
--     AVG(confidence) as avg_confidence
-- FROM alerts
-- WHERE timestamp > CURRENT_TIMESTAMP - INTERVAL '7 days'
-- GROUP BY location, coordinates;

-- Find patterns in specific location
-- SELECT * FROM threat_patterns
-- WHERE ST_DWithin(
--     coordinates,
--     ST_SetSRID(ST_MakePoint(74.8123, 34.2847), 4326),
--     10000  -- 10km radius
-- )
-- ORDER BY last_detected DESC;
