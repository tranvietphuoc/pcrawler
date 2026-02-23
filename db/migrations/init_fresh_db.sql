-- Fresh Database Initialization for PCrawler
-- Run this on a clean SQLite database

-- Drop existing tables if any
DROP TABLE IF EXISTS crawl_queue;
DROP TABLE IF EXISTS batch_progress;
DROP TABLE IF EXISTS executions;
DROP TABLE IF EXISTS zalo_oa_companies;

-- ============================================
-- Table: executions (tracking Celery tasks)
-- ============================================
CREATE TABLE executions (
    id TEXT PRIMARY KEY,
    workflow_id TEXT,
    task_id TEXT,
    status TEXT DEFAULT 'pending',
    logs TEXT,  -- JSON array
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
    zalo_oa_id TEXT NOT NULL UNIQUE,
    batch_number INTEGER NOT NULL,
    status TEXT DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
    execution_id TEXT,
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
-- Table: batch_progress (overall tracking)
-- ============================================
CREATE TABLE batch_progress (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name TEXT NOT NULL UNIQUE,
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
-- Table: zalo_oa_companies (crawled data)
-- ============================================
CREATE TABLE zalo_oa_companies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id TEXT,
    source_url TEXT UNIQUE,
    company_name TEXT,
    business_type TEXT,
    phone TEXT,
    website TEXT,
    description TEXT,
    zalo_link TEXT,
    phone_website TEXT,
    email TEXT,
    facebook TEXT,
    address TEXT,
    crawled_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX idx_zalo_oa_source_url ON zalo_oa_companies(source_url);
CREATE INDEX idx_zalo_oa_execution ON zalo_oa_companies(execution_id);
CREATE INDEX idx_zalo_oa_website ON zalo_oa_companies(website);

-- ============================================
-- Enable WAL mode for better concurrency
-- ============================================
PRAGMA journal_mode=WAL;
PRAGMA busy_timeout=30000;
PRAGMA synchronous=NORMAL;
