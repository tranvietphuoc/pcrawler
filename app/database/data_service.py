from sqlalchemy import (
    create_engine,
    MetaData,
    Table,
    Column,
    String,
    Integer,
    Text,
    Boolean,
    Float,
    ForeignKey,
    inspect,
    select,
    func,
    event,
)
from sqlalchemy.engine import reflection
from typing import List, Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)


def _enable_sqlite_wal(engine):
    """Enable WAL mode + busy_timeout for SQLite engines"""

    @event.listens_for(engine, "connect")
    def _set_sqlite_pragma(dbapi_conn, connection_record):
        cursor = dbapi_conn.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=30000")
        cursor.execute("PRAGMA synchronous=NORMAL")
        cursor.close()


class DataService:
    RAW_HTML_DIR = "data/raw_html"

    def __init__(self, db_url: str):
        self.engine = create_engine(db_url)
        if "sqlite" in db_url:
            _enable_sqlite_wal(self.engine)
        self.metadata = MetaData()

    def save_raw_html(self, url: str, html: str, execution_id: str) -> str:
        """
        Save raw HTML content to disk and register it in the raw_pages table.

        Returns:
            The storage_path of the saved file.
        """
        import os
        import hashlib
        from sqlalchemy import text

        # Create directory structure: data/raw_html/{execution_id}/
        exec_dir = os.path.join(self.RAW_HTML_DIR, execution_id)
        os.makedirs(exec_dir, exist_ok=True)

        # Generate filename from URL hash to avoid filesystem issues
        url_hash = hashlib.sha256(url.encode()).hexdigest()[:16]
        file_path = os.path.join(exec_dir, f"{url_hash}.html")

        # Write HTML to disk
        with open(file_path, "w", encoding="utf-8") as f:
            f.write(html)

        # Register in raw_pages table
        with self.engine.begin() as conn:
            conn.execute(
                text("""
                INSERT INTO raw_pages (url, execution_id, storage_path, status, created_at)
                VALUES (:url, :exec_id, :path, 'pending', CURRENT_TIMESTAMP)
                """),
                {"url": url, "exec_id": execution_id, "path": file_path},
            )

        logger.info(f"[RawStorage] Saved {url} -> {file_path}")
        return file_path

    def get_pending_raw_pages(self, execution_id: str, limit: int = 100) -> list:
        """
        Get pending raw pages for a given execution_id.

        Returns:
            List of dicts with keys: id, url, storage_path
        """
        from sqlalchemy import text

        with self.engine.connect() as conn:
            result = conn.execute(
                text("""
                SELECT id, url, storage_path
                FROM raw_pages
                WHERE execution_id = :exec_id AND status = 'pending'
                ORDER BY id
                LIMIT :limit
                """),
                {"exec_id": execution_id, "limit": limit},
            )
            return [{"id": row[0], "url": row[1], "storage_path": row[2]} for row in result]

    def mark_raw_page_processed(self, page_id: int, error: str = None):
        """Mark a raw page as processed or failed."""
        from sqlalchemy import text

        status = "failed" if error else "processed"
        with self.engine.begin() as conn:
            conn.execute(
                text("""
                UPDATE raw_pages
                SET status = :status,
                    error_message = :error,
                    processed_at = CURRENT_TIMESTAMP
                WHERE id = :page_id
                """),
                {"status": status, "error": error, "page_id": page_id},
            )

    def list_tables(self) -> List[str]:
        inspector = inspect(self.engine)
        return inspector.get_table_names()

    def get_table_schema(self, table_name: str) -> List[Dict[str, Any]]:
        inspector = inspect(self.engine)
        if not inspector.has_table(table_name):
            return []

        columns = inspector.get_columns(table_name)
        return [{"name": col["name"], "type": str(col["type"])} for col in columns]

    def create_table(self, table_name: str, schema: List[Dict[str, Any]]) -> bool:
        """
        Create a new table dynamically.
        schema example: [{"name": "title", "type": "String"}, {"name": "price", "type": "Integer"}]
        """
        inspector = inspect(self.engine)
        if inspector.has_table(table_name):
            return False  # Table exists

        columns = []

        # Check if any field defines a primary key
        has_primary_key = any(field.get("primary_key", False) for field in schema)

        if not has_primary_key:
            columns.append(Column("id", Integer, primary_key=True, autoincrement=True))

        for field in schema:
            col_name = field["name"]
            if col_name == "id" and not has_primary_key:
                continue

            col_type = field.get("type", "String")
            is_pk = field.get("primary_key", False)
            is_nullable = field.get("nullable", True)
            fk_target = field.get("foreign_key", None)

            # Map simplified types to SQLAlchemy types
            sa_type = String
            type_lower = col_type.lower()
            if type_lower == "integer":
                sa_type = Integer
            elif type_lower == "text":
                sa_type = Text
            elif type_lower == "boolean":
                sa_type = Boolean
            elif type_lower == "float":
                sa_type = Float

            col_args = []
            if fk_target:
                col_args.append(ForeignKey(fk_target, ondelete="CASCADE"))

            columns.append(
                Column(
                    col_name,
                    sa_type,
                    *col_args,
                    primary_key=is_pk,
                    nullable=is_nullable
                )
            )

        table = Table(table_name, self.metadata, *columns)
        self.metadata.create_all(self.engine)
        logger.info(f"Created table: {table_name}")
        return True

    def create_table_from_data(
        self, table_name: str, sample_data: Dict[str, Any]
    ) -> bool:
        """
        Tự động tạo bảng từ dữ liệu mẫu

        Args:
            table_name: Tên bảng muốn tạo
            sample_data: Dict chứa dữ liệu mẫu để infer schema

        Example:
            data_service.create_table_from_data("companies", {
                "company_name": "ABC Corp",
                "address": "123 Main St",
                "phone": "0123456789",
                "email": "info@abc.com",
                "website": "https://abc.com"
            })

        Returns:
            True nếu tạo thành công, False nếu bảng đã tồn tại
        """
        inspector = inspect(self.engine)
        if inspector.has_table(table_name):
            logger.warning(f"Table {table_name} already exists")
            return False

        # Infer schema từ sample data
        schema = []
        for key, value in sample_data.items():
            col_type = "String"  # Default

            if isinstance(value, int):
                col_type = "Integer"
            elif isinstance(value, str) and len(value) > 255:
                col_type = "Text"

            schema.append({"name": key, "type": col_type})

        return self.create_table(table_name, schema)

    def ensure_table_exists(
        self,
        table_name: str,
        sample_data: Optional[Dict[str, Any]] = None,
        schema: Optional[List[Dict[str, str]]] = None,
    ) -> bool:
        """
        Đảm bảo bảng tồn tại, tự động tạo nếu chưa có

        Args:
            table_name: Tên bảng
            sample_data: Dữ liệu mẫu để infer schema (ưu tiên)
            schema: Schema thủ công nếu không có sample_data

        Example:
            # Tự động infer từ data
            data_service.ensure_table_exists("companies", sample_data=data)

            # Hoặc manual schema
            data_service.ensure_table_exists("companies", schema=[
                {"name": "company_name", "type": "String"},
                {"name": "address", "type": "Text"}
            ])

        Returns:
            True nếu bảng tồn tại hoặc được tạo thành công
        """
        inspector = inspect(self.engine)
        if inspector.has_table(table_name):
            return True

        if sample_data:
            return self.create_table_from_data(table_name, sample_data)
        elif schema:
            return self.create_table(table_name, schema)
        else:
            logger.error(
                f"Cannot create table {table_name}: Need either sample_data or schema"
            )
            return False

    def save_execution_data(
        self,
        execution_id: str,
        url: str,
        data: Dict[str, Any],
        table_name: Optional[str] = None,
    ) -> bool:
        """
        Lưu dữ liệu crawl vào database với auto table creation

        Args:
            execution_id: ID execution từ N8N/Airflow
            url: Source URL
            data: Extracted data
            table_name: Tên bảng (tự động từ execution_id nếu không cung cấp)

        Example:
            data_service.save_execution_data(
                execution_id="companies_20250204",
                url="https://example.com",
                data={
                    "company_name": "ABC",
                    "address": "123 Main St"
                }
            )
            # Sẽ tự động tạo bảng "companies_20250204" nếu chưa có

        Returns:
            True nếu lưu thành công
        """
        if not table_name:
            # Tự động đặt tên bảng từ execution_id
            table_name = execution_id.replace("-", "_").replace(":", "_")

        # Thêm metadata columns
        full_data = {"execution_id": execution_id, "source_url": url, **data}

        # Ensure table exists
        self.ensure_table_exists(table_name, sample_data=full_data)

        # Insert data
        return self.insert_data(table_name, full_data)

    def count_rows(self, table_name: str) -> int:
        table = Table(table_name, self.metadata, autoload_with=self.engine)
        with self.engine.connect() as conn:
            return conn.execute(select(func.count()).select_from(table)).scalar()

    def get_data(
        self, table_name: str, limit: int = 100, offset: int = 0
    ) -> List[Dict[str, Any]]:
        inspector = inspect(self.engine)
        if not inspector.has_table(table_name):
            return []

        # Reflect table to get simpler object
        table = Table(table_name, self.metadata, autoload_with=self.engine)

        with self.engine.connect() as conn:
            query = select(table).limit(limit).offset(offset)
            result = conn.execute(query)
            # Serialize rows to dict
            return [dict(row._mapping) for row in result]

    def export_csv_generator(self, table_name: str):
        inspector = inspect(self.engine)
        if not inspector.has_table(table_name):
            return

        table = Table(table_name, self.metadata, autoload_with=self.engine)

        import csv
        import io

        output = io.StringIO()
        writer = csv.writer(output)

        # Write Header
        headers = [c.name for c in table.columns]
        writer.writerow(headers)
        yield output.getvalue()
        output.seek(0)
        output.truncate(0)

        with self.engine.connect() as conn:
            # Stream result 1000 rows at a time
            # Note: SQLAlchemy stream needs special driver support or just chunk limits
            # For SQLite standard, we can verify fetchmany
            offset = 0
            chunk_size = 1000
            while True:
                query = select(table).limit(chunk_size).offset(offset)
                result = conn.execute(query)
                rows = result.fetchall()
                if not rows:
                    break

                for row in rows:
                    writer.writerow(row)

                yield output.getvalue()
                output.seek(0)
                output.truncate(0)

                offset += chunk_size

    def _auto_add_columns(self, table_name: str, data_keys: set):
        """Auto ALTER TABLE to add new columns when data has keys not in table."""
        from sqlalchemy import text

        inspector = inspect(self.engine)
        existing_cols = {col["name"] for col in inspector.get_columns(table_name)}
        new_keys = data_keys - existing_cols

        if new_keys:
            with self.engine.begin() as conn:
                for key in new_keys:
                    try:
                        conn.execute(
                            text(f'ALTER TABLE "{table_name}" ADD COLUMN "{key}" TEXT')
                        )
                        logger.info(
                            f"[AutoSchema] Added column '{key}' to {table_name}"
                        )
                    except Exception as e:
                        logger.warning(
                            f"[AutoSchema] Failed to add column '{key}': {e}"
                        )
            # Refresh metadata cache
            self.metadata.clear()

    def _ensure_unique_index(self, table_name: str, column: str = "source_url"):
        """Create a UNIQUE INDEX on a column if it doesn't exist (for upsert support)."""
        from sqlalchemy import text

        idx_name = f"uq_{table_name}_{column}"
        try:
            with self.engine.begin() as conn:
                conn.execute(
                    text(
                        f'CREATE UNIQUE INDEX IF NOT EXISTS "{idx_name}" '
                        f'ON "{table_name}" ("{column}")'
                    )
                )
        except Exception as e:
            logger.debug(f"[AutoSchema] Unique index on {column}: {e}")

    def insert_data(self, table_name: str, data: Dict[str, Any]):
        """Insert or update a single row. Uses source_url as dedup key (upsert)."""
        from sqlalchemy import text

        inspector = inspect(self.engine)
        if not inspector.has_table(table_name):
            logger.warning(f"Table {table_name} does not exist. Skipping insert.")
            return False

        # Auto-add new columns if data has new keys
        self._auto_add_columns(table_name, set(data.keys()))

        # Ensure unique index on source_url for upsert
        if "source_url" in data:
            self._ensure_unique_index(table_name, "source_url")

        table = Table(table_name, self.metadata, autoload_with=self.engine)

        # Convert lists to JSON strings for SQLite compatibility
        import json

        cleaned_data = {}
        for k, v in data.items():
            if isinstance(v, (list, dict)):
                cleaned_data[k] = json.dumps(v, ensure_ascii=False)
            else:
                cleaned_data[k] = v

        # Filter keys that exist in table columns
        valid_data = {k: v for k, v in cleaned_data.items() if k in table.columns}

        if not valid_data:
            return False

        # Use SQLite upsert: INSERT OR REPLACE
        col_names = list(valid_data.keys())
        placeholders = ", ".join([f":{c}" for c in col_names])
        cols_str = ", ".join([f'"{c}"' for c in col_names])
        # ON CONFLICT update all fields except source_url
        update_cols = [c for c in col_names if c != "source_url"]

        if "source_url" in valid_data and update_cols:
            update_set = ", ".join([f'"{c}" = excluded."{c}"' for c in update_cols])
            sql = (
                f'INSERT INTO "{table_name}" ({cols_str}) VALUES ({placeholders}) '
                f'ON CONFLICT("source_url") DO UPDATE SET {update_set}'
            )
        else:
            sql = f'INSERT INTO "{table_name}" ({cols_str}) VALUES ({placeholders})'

        with self.engine.begin() as conn:
            conn.execute(text(sql), valid_data)
        return True

    def bulk_insert_data(self, table_name: str, rows: List[Dict[str, Any]]) -> int:
        """
        Insert multiple rows in a single transaction (batch write).

        Much more efficient than calling insert_data() per row.
        Reduces SQLite lock contention from N transactions to 1.

        Args:
            table_name: Target table name
            rows: List of dicts, each dict is one row

        Returns:
            Number of rows inserted
        """
        if not rows:
            return 0

        inspector = inspect(self.engine)
        if not inspector.has_table(table_name):
            # Auto-create table from first row
            self.ensure_table_exists(table_name, sample_data=rows[0])

        # Auto-add new columns from all rows
        all_data_keys = set()
        for row in rows:
            all_data_keys.update(row.keys())
        self._auto_add_columns(table_name, all_data_keys)

        # Ensure unique index on source_url for upsert
        has_source_url = any("source_url" in row for row in rows)
        if has_source_url:
            self._ensure_unique_index(table_name, "source_url")

        table = Table(table_name, self.metadata, autoload_with=self.engine)
        col_names = {c.name for c in table.columns}

        import json

        cleaned_rows = []
        for row in rows:
            cleaned = {}
            for k, v in row.items():
                if k not in col_names:
                    continue
                if isinstance(v, (list, dict)):
                    cleaned[k] = json.dumps(v, ensure_ascii=False)
                else:
                    cleaned[k] = v
            if cleaned:
                cleaned_rows.append(cleaned)

        if not cleaned_rows:
            return 0

        # Normalize: all rows must have the same keys for bulk insert
        all_keys = set()
        for row in cleaned_rows:
            all_keys.update(row.keys())
        for row in cleaned_rows:
            for key in all_keys:
                if key not in row:
                    row[key] = None

        # Use upsert (INSERT OR REPLACE) if source_url exists
        from sqlalchemy import text

        col_list = sorted(all_keys)  # consistent column order
        cols_str = ", ".join([f'"{c}"' for c in col_list])
        placeholders = ", ".join([f":{c}" for c in col_list])
        update_cols = [c for c in col_list if c != "source_url"]

        if has_source_url and update_cols:
            update_set = ", ".join([f'"{c}" = excluded."{c}"' for c in update_cols])
            sql = (
                f'INSERT INTO "{table_name}" ({cols_str}) VALUES ({placeholders}) '
                f'ON CONFLICT("source_url") DO UPDATE SET {update_set}'
            )
        else:
            sql = f'INSERT INTO "{table_name}" ({cols_str}) VALUES ({placeholders})'

        with self.engine.begin() as conn:
            conn.execute(text(sql), cleaned_rows)

        logger.info(f"[BulkUpsert] Upserted {len(cleaned_rows)} rows into {table_name}")
        return len(cleaned_rows)

    def get_execution_data(self, execution_id: str) -> List[Dict[str, Any]]:
        """
        Get all data for a specific execution (N8N integration)

        Searches all user-created tables for rows with matching execution_id.
        """
        inspector = inspect(self.engine)
        all_results = []

        # Skip system tables
        system_tables = ["executions", "alembic_version"]

        for table_name in inspector.get_table_names():
            if table_name in system_tables:
                continue

            try:
                table = Table(table_name, self.metadata, autoload_with=self.engine)

                # Check if table has execution_id column
                if "execution_id" not in [c.name for c in table.columns]:
                    continue

                with self.engine.connect() as conn:
                    query = select(table).where(table.c.execution_id == execution_id)
                    result = conn.execute(query)
                    rows = [dict(row._mapping) for row in result]
                    all_results.extend(rows)

            except Exception as e:
                logger.warning(
                    f"Error querying {table_name} for execution {execution_id}: {e}"
                )
                continue

        return all_results

    def get_stats(self) -> Dict[str, Any]:
        """Get database statistics for monitoring"""
        inspector = inspect(self.engine)
        stats = {}

        for table_name in inspector.get_table_names():
            try:
                count = self.count_rows(table_name)
                stats[table_name] = count
            except Exception as e:
                logger.error(f"Error counting {table_name}: {e}")
                stats[table_name] = 0

        return stats
