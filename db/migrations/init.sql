-- Database Initialization for PCrawler (Core Tables Only)
-- Suitable for SQLite / PostgreSQL

-- Drop existing tables if any
DROP TABLE IF EXISTS crawl_queue;
DROP TABLE IF EXISTS batch_progress;
DROP TABLE IF EXISTS executions;

-- ============================================
-- Table: executions (tracking crawler tasks)
-- ============================================
CREATE TABLE executions (
    id VARCHAR(100) PRIMARY KEY,
    workflow_id VARCHAR(100),
    task_id VARCHAR(100),
    status VARCHAR(50) DEFAULT 'pending',
    logs TEXT,  -- JSON array of logs
    started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP,
    error TEXT
);

CREATE INDEX idx_executions_status ON executions(status);

-- ============================================
-- Table: crawl_queue (batch management)
-- ============================================
CREATE TABLE crawl_queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    zalo_oa_id VARCHAR(100) NOT NULL UNIQUE,
    batch_number INTEGER NOT NULL,
    status VARCHAR(20) DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
    execution_id VARCHAR(100),
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    retry_count INTEGER DEFAULT 0
);

CREATE INDEX idx_crawl_queue_status ON crawl_queue(status);
CREATE INDEX idx_crawl_queue_batch ON crawl_queue(batch_number);
CREATE INDEX idx_crawl_queue_status_batch ON crawl_queue(status, batch_number);

-- ============================================
-- Table: batch_progress (overall progress tracking)
-- ============================================
CREATE TABLE batch_progress (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name VARCHAR(100) NOT NULL UNIQUE,
    total_ids INTEGER NOT NULL DEFAULT 0,
    total_batches INTEGER NOT NULL DEFAULT 0,
    completed_batches INTEGER NOT NULL DEFAULT 0,
    failed_batches INTEGER NOT NULL DEFAULT 0,
    current_batch INTEGER NOT NULL DEFAULT 0,
    started_at TIMESTAMP,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    estimated_completion TIMESTAMP
);

-- ============================================
-- Table: raw_pages (tracking downloaded HTML)
-- ============================================
DROP TABLE IF EXISTS raw_pages;

CREATE TABLE raw_pages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    url VARCHAR(500) NOT NULL,
    execution_id VARCHAR(100) NOT NULL,
    storage_path VARCHAR(500) NOT NULL,
    status VARCHAR(50) DEFAULT 'pending',
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP
);

CREATE INDEX idx_raw_pages_execution ON raw_pages(execution_id);
CREATE INDEX idx_raw_pages_status ON raw_pages(status);

