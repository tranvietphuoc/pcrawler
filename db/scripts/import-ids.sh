#!/bin/bash
# Import Zalo OA IDs from file to database queue
# Usage: ./db/scripts/import-ids.sh /path/to/ids.txt 200

set -e

IDS_FILE="${1:-/tmp/zalo_oa_ids.txt}"
BATCH_SIZE="${2:-200}"

if [ ! -f "$IDS_FILE" ]; then
    echo "Error: File not found: $IDS_FILE"
    echo "Usage: $0 <ids_file> [batch_size]"
    exit 1
fi

echo "📥 Importing IDs from: $IDS_FILE"
echo "📦 Batch size: $BATCH_SIZE"

# Count total IDs
TOTAL_IDS=$(wc -l < "$IDS_FILE")
echo "📊 Total IDs: $TOTAL_IDS"

# Calculate total batches
TOTAL_BATCHES=$(( (TOTAL_IDS + BATCH_SIZE - 1) / BATCH_SIZE ))
echo "📦 Total batches: $TOTAL_BATCHES"

# Create SQL import script
TEMP_SQL="/tmp/import_ids_$$.sql"

cat > "$TEMP_SQL" <<EOF
-- Truncate existing queue
TRUNCATE TABLE crawl_queue RESTART IDENTITY CASCADE;
TRUNCATE TABLE batch_progress RESTART IDENTITY CASCADE;

-- Create temp table for import
CREATE TEMP TABLE temp_ids (
    zalo_oa_id VARCHAR(100),
    row_num INT
);

-- Import IDs from file
\COPY temp_ids(zalo_oa_id) FROM '$IDS_FILE'

-- Add row numbers
UPDATE temp_ids SET row_num = subquery.rn
FROM (
    SELECT ctid, ROW_NUMBER() OVER (ORDER BY ctid) AS rn
    FROM temp_ids
) AS subquery
WHERE temp_ids.ctid = subquery.ctid;

-- Insert into crawl_queue with batch numbers
INSERT INTO crawl_queue (zalo_oa_id, batch_number, status)
SELECT
    TRIM(zalo_oa_id) as zalo_oa_id,
    CEIL(row_num::NUMERIC / $BATCH_SIZE) as batch_number,
    'pending' as status
FROM temp_ids
WHERE TRIM(zalo_oa_id) != ''
ORDER BY row_num;

-- Initialize batch progress
INSERT INTO batch_progress (
    table_name,
    total_ids,
    total_batches,
    completed_batches,
    failed_batches,
    current_batch,
    started_at
) VALUES (
    'zalo_oa_companies',
    (SELECT COUNT(*) FROM crawl_queue),
    (SELECT MAX(batch_number) FROM crawl_queue),
    0,
    0,
    0,
    NOW()
);

-- Show import summary
SELECT
    'Import Summary' as info,
    COUNT(*) as total_ids,
    MIN(batch_number) as first_batch,
    MAX(batch_number) as last_batch,
    COUNT(DISTINCT batch_number) as total_batches
FROM crawl_queue;

-- Show batch distribution
SELECT
    batch_number,
    COUNT(*) as ids_count,
    MIN(id) as first_id,
    MAX(id) as last_id
FROM crawl_queue
GROUP BY batch_number
ORDER BY batch_number
LIMIT 10;

DROP TABLE temp_ids;
EOF

# Execute SQL
echo "🔄 Importing to database..."
docker exec -i pcrawler-postgres psql -U pcrawler -d pcrawler < "$TEMP_SQL"

# Cleanup
rm -f "$TEMP_SQL"

echo ""
echo "✅ Import completed!"
echo ""
echo "📊 Verify import:"
echo "  docker exec pcrawler-postgres psql -U pcrawler -d pcrawler -c \"SELECT COUNT(*), MIN(batch_number), MAX(batch_number) FROM crawl_queue;\""
echo ""
echo "🚀 Ready to start scheduled crawling!"
