#!/bin/bash
# Import Zalo OA IDs to SQLite database queue
# Usage: ./db/scripts/import-ids-sqlite.sh /path/to/ids.txt 200

set -e

IDS_FILE="${1:-/tmp/zalo_oa_ids.txt}"
BATCH_SIZE="${2:-200}"
DB_PATH="${3:-data/crawler_orchestrator.db}"

if [ ! -f "$IDS_FILE" ]; then
    echo "Error: File not found: $IDS_FILE"
    echo "Usage: $0 <ids_file> [batch_size] [db_path]"
    exit 1
fi

echo "📥 Importing IDs from: $IDS_FILE"
echo "📦 Batch size: $BATCH_SIZE"
echo "💾 Database: $DB_PATH"

# Count total IDs
TOTAL_IDS=$(grep -c . "$IDS_FILE" || true)
echo "📊 Total IDs: $TOTAL_IDS"

# Calculate total batches
TOTAL_BATCHES=$(( (TOTAL_IDS + BATCH_SIZE - 1) / BATCH_SIZE ))
echo "📦 Total batches: $TOTAL_BATCHES"

# Create SQL import script
TEMP_SQL="/tmp/import_ids_$$.sql"

cat > "$TEMP_SQL" <<'EOF'
-- Truncate existing queue
DELETE FROM crawl_queue;
DELETE FROM batch_progress;
DELETE FROM sqlite_sequence WHERE name='crawl_queue';
DELETE FROM sqlite_sequence WHERE name='batch_progress';

-- Prepare import
.mode csv
.separator "\n"
.import IDS_FILE_PLACEHOLDER temp_import

-- Insert into crawl_queue with batch numbers
INSERT INTO crawl_queue (zalo_oa_id, batch_number, status)
SELECT
    TRIM(id) as zalo_oa_id,
    CAST((ROW_NUMBER() OVER (ORDER BY ROWID) + BATCH_SIZE_PLACEHOLDER - 1) / BATCH_SIZE_PLACEHOLDER AS INTEGER) as batch_number,
    'pending' as status
FROM temp_import
WHERE TRIM(id) != '';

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
    datetime('now')
);

-- Show import summary
SELECT
    'Import Summary' as info,
    COUNT(*) as total_ids,
    MIN(batch_number) as first_batch,
    MAX(batch_number) as last_batch,
    COUNT(DISTINCT batch_number) as total_batches
FROM crawl_queue;

-- Clean up
DROP TABLE temp_import;
EOF

# Replace placeholders
sed -i "s|IDS_FILE_PLACEHOLDER|$IDS_FILE|g" "$TEMP_SQL"
sed -i "s|BATCH_SIZE_PLACEHOLDER|$BATCH_SIZE|g" "$TEMP_SQL"

# Create temp table first
cat > "/tmp/create_temp_$$.sql" <<EOF
CREATE TEMP TABLE temp_import (id TEXT);
EOF

# Execute import via Docker
echo "🔄 Creating temp table..."
docker exec -i pcrawler-api sqlite3 "$DB_PATH" < "/tmp/create_temp_$$.sql"

echo "🔄 Importing IDs..."
docker exec -i pcrawler-api sh -c "
sqlite3 '$DB_PATH' <<'SQLEOF'
DELETE FROM crawl_queue;
DELETE FROM batch_progress;

-- Read file and insert line by line with batch number
.mode list
SQLEOF

# Python script for batch import
cat > /tmp/import.py <<'PYEOF'
import sqlite3
import sys

db_path = sys.argv[1]
ids_file = sys.argv[2]
batch_size = int(sys.argv[3])

conn = sqlite3.connect(db_path)
cursor = conn.cursor()

# Clear existing
cursor.execute('DELETE FROM crawl_queue')
cursor.execute('DELETE FROM batch_progress')

# Import IDs
with open(ids_file, 'r') as f:
    ids = [line.strip() for line in f if line.strip()]

batch_data = []
for idx, zalo_id in enumerate(ids, 1):
    batch_num = (idx + batch_size - 1) // batch_size
    batch_data.append((zalo_id, batch_num, 'pending'))

cursor.executemany(
    'INSERT INTO crawl_queue (zalo_oa_id, batch_number, status) VALUES (?, ?, ?)',
    batch_data
)

# Initialize progress
total_batches = max(b[1] for b in batch_data) if batch_data else 0
cursor.execute('''
    INSERT INTO batch_progress (
        table_name, total_ids, total_batches,
        completed_batches, failed_batches, current_batch
    ) VALUES (?, ?, ?, 0, 0, 0)
''', ('zalo_oa_companies', len(ids), total_batches))

conn.commit()

# Print summary
cursor.execute('SELECT COUNT(*), MIN(batch_number), MAX(batch_number) FROM crawl_queue')
print('Import Summary:', cursor.fetchone())

conn.close()
PYEOF

python3 /tmp/import.py '$DB_PATH' - $BATCH_SIZE
" < "$IDS_FILE"

# Cleanup
rm -f "$TEMP_SQL" "/tmp/create_temp_$$.sql"

echo ""
echo "✅ Import completed!"
echo ""
echo "📊 Verify import:"
echo "  docker exec pcrawler-api sqlite3 $DB_PATH 'SELECT COUNT(*), MIN(batch_number), MAX(batch_number) FROM crawl_queue;'"
echo ""
echo "🚀 Ready to start scheduled crawling!"
