from sqlalchemy import (
    create_engine,
    MetaData,
    Table,
    Column,
    String,
    Integer,
    Text,
    inspect,
    select,
    func,
)
from sqlalchemy.engine import reflection
from typing import List, Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)


class DataService:
    def __init__(self, db_url: str):
        self.engine = create_engine(db_url)
        self.metadata = MetaData()

    def list_tables(self) -> List[str]:
        inspector = inspect(self.engine)
        return inspector.get_table_names()

    def get_table_schema(self, table_name: str) -> List[Dict[str, Any]]:
        inspector = inspect(self.engine)
        if not inspector.has_table(table_name):
            return []

        columns = inspector.get_columns(table_name)
        return [{"name": col["name"], "type": str(col["type"])} for col in columns]

    def create_table(self, table_name: str, schema: List[Dict[str, str]]) -> bool:
        """
        Create a new table dynamically.
        schema example: [{"name": "title", "type": "String"}, {"name": "price", "type": "Integer"}]
        """
        inspector = inspect(self.engine)
        if inspector.has_table(table_name):
            return False  # Table exists

        columns = [Column("id", Integer, primary_key=True, autoincrement=True)]

        for field in schema:
            col_name = field["name"]
            col_type = field.get("type", "String")

            # Map simplified types to SQLAlchemy types
            sa_type = String
            if col_type.lower() == "integer":
                sa_type = Integer
            elif col_type.lower() == "text":
                sa_type = Text

            columns.append(Column(col_name, sa_type))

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

    def insert_data(self, table_name: str, data: Dict[str, Any]):
        inspector = inspect(self.engine)
        if not inspector.has_table(table_name):
            logger.warning(f"Table {table_name} does not exist. Skipping insert.")
            return False

        table = Table(table_name, self.metadata, autoload_with=self.engine)

        # Convert lists to JSON strings for SQLite compatibility
        import json
        cleaned_data = {}
        for k, v in data.items():
            if isinstance(v, (list, dict)):
                # Convert list/dict to JSON string
                cleaned_data[k] = json.dumps(v, ensure_ascii=False)
            else:
                cleaned_data[k] = v

        # Filter keys that exist in table columns
        valid_data = {k: v for k, v in cleaned_data.items() if k in table.columns}

        if not valid_data:
            return False

        with self.engine.begin() as conn:  # Use begin for transaction
            conn.execute(table.insert().values(**valid_data))
        return True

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
