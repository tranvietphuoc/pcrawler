-- Migration: Create crawl_queue table for batch management (SQLite)
-- Usage: sqlite3 data/crawler_orchestrator.db < db/migrations/001_create_crawl_queue_sqlite.sql

-- Drop tables if exist
DROP TABLE IF EXISTS crawl_queue;
DROP TABLE IF EXISTS batch_progress;

-- Create batch queue table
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

-- Create indexes for fast queries
CREATE INDEX idx_crawl_queue_status ON crawl_queue(status);
CREATE INDEX idx_crawl_queue_batch ON crawl_queue(batch_number);
CREATE INDEX idx_crawl_queue_status_batch ON crawl_queue(status, batch_number);

-- Create batch progress tracking table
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
