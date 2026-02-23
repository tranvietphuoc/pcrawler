-- Migration: Create crawl_queue table for batch management
-- Usage: psql -U pcrawler -d pcrawler -f db/migrations/001_create_crawl_queue.sql

-- Drop table if exists
DROP TABLE IF EXISTS crawl_queue CASCADE;

-- Create batch queue table
CREATE TABLE crawl_queue (
    id SERIAL PRIMARY KEY,
    zalo_oa_id VARCHAR(100) NOT NULL UNIQUE,
    batch_number INT NOT NULL,
    status VARCHAR(20) DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
    execution_id VARCHAR(100),
    error_message TEXT,
    created_at TIMESTAMP DEFAULT NOW(),
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    retry_count INT DEFAULT 0
);

-- Create indexes for fast queries
CREATE INDEX idx_crawl_queue_status ON crawl_queue(status);
CREATE INDEX idx_crawl_queue_batch ON crawl_queue(batch_number);
CREATE INDEX idx_crawl_queue_status_batch ON crawl_queue(status, batch_number);

-- Create batch progress tracking table
DROP TABLE IF EXISTS batch_progress CASCADE;

CREATE TABLE batch_progress (
    id SERIAL PRIMARY KEY,
    table_name VARCHAR(100) NOT NULL UNIQUE,
    total_ids INT NOT NULL DEFAULT 0,
    total_batches INT NOT NULL DEFAULT 0,
    completed_batches INT NOT NULL DEFAULT 0,
    failed_batches INT NOT NULL DEFAULT 0,
    current_batch INT NOT NULL DEFAULT 0,
    started_at TIMESTAMP,
    last_updated TIMESTAMP DEFAULT NOW(),
    estimated_completion TIMESTAMP
);

COMMENT ON TABLE crawl_queue IS 'Queue of Zalo OA IDs to crawl, managed in batches';
COMMENT ON TABLE batch_progress IS 'Overall progress tracking for batch crawling';
