#!/usr/bin/env python3
"""
Import Zalo OA IDs to SQLite crawl queue
Usage: python db/scripts/import_ids_sqlite.py <ids_file> [batch_size] [db_path]
"""

import sqlite3
import sys
from pathlib import Path

def import_ids(ids_file: str, batch_size: int = 200, db_path: str = "data/crawler_orchestrator.db"):
    """Import IDs from file to SQLite database"""

    # Read IDs
    print(f"📥 Reading IDs from: {ids_file}")
    with open(ids_file, 'r') as f:
        ids = [line.strip() for line in f if line.strip()]

    total_ids = len(ids)
    total_batches = (total_ids + batch_size - 1) // batch_size

    print(f"📊 Total IDs: {total_ids}")
    print(f"📦 Batch size: {batch_size}")
    print(f"📦 Total batches: {total_batches}")
    print(f"💾 Database: {db_path}")

    # Connect to database
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    try:
        # Clear existing data
        print("🗑️  Clearing existing queue...")
        cursor.execute('DELETE FROM crawl_queue')
        cursor.execute('DELETE FROM batch_progress')

        # Import IDs with batch numbers
        print("🔄 Importing IDs...")
        batch_data = []
        for idx, zalo_id in enumerate(ids, 1):
            batch_num = (idx + batch_size - 1) // batch_size
            batch_data.append((zalo_id, batch_num, 'pending'))

        cursor.executemany(
            'INSERT INTO crawl_queue (zalo_oa_id, batch_number, status) VALUES (?, ?, ?)',
            batch_data
        )

        # Initialize progress tracking
        print("📊 Initializing progress tracking...")
        cursor.execute('''
            INSERT INTO batch_progress (
                table_name, total_ids, total_batches,
                completed_batches, failed_batches, current_batch,
                started_at
            ) VALUES (?, ?, ?, 0, 0, 0, datetime('now'))
        ''', ('zalo_oa_companies', total_ids, total_batches))

        conn.commit()

        # Verify import
        cursor.execute('SELECT COUNT(*), MIN(batch_number), MAX(batch_number) FROM crawl_queue')
        count, min_batch, max_batch = cursor.fetchone()

        print("")
        print("✅ Import completed!")
        print(f"   Total IDs: {count}")
        print(f"   Batches: {min_batch} - {max_batch}")
        print("")

        # Show first few batches
        print("📦 First 5 batches:")
        cursor.execute('''
            SELECT batch_number, COUNT(*) as ids_count
            FROM crawl_queue
            GROUP BY batch_number
            ORDER BY batch_number
            LIMIT 5
        ''')
        for batch_num, count in cursor.fetchall():
            print(f"   Batch {batch_num}: {count} IDs")

    except Exception as e:
        print(f"❌ Error: {e}")
        conn.rollback()
        sys.exit(1)
    finally:
        conn.close()

    print("")
    print("🚀 Ready to start scheduled crawling!")
    print("")
    print("📊 Check progress:")
    print(f"   sqlite3 {db_path} 'SELECT * FROM batch_progress;'")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python import_ids_sqlite.py <ids_file> [batch_size] [db_path]")
        sys.exit(1)

    ids_file = sys.argv[1]
    batch_size = int(sys.argv[2]) if len(sys.argv) > 2 else 200
    db_path = sys.argv[3] if len(sys.argv) > 3 else "data/crawler_orchestrator.db"

    import_ids(ids_file, batch_size, db_path)
