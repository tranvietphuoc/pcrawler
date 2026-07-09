from sqlalchemy import (
    create_engine,
    Column,
    String,
    Integer,
    Text,
    DateTime,
    JSON,
    event,
)
from sqlalchemy.orm import declarative_base
from sqlalchemy.orm import sessionmaker
from datetime import datetime
import os

Base = declarative_base()


class Execution(Base):
    """Track crawl execution status for N8N/Airflow integration"""

    __tablename__ = "executions"

    id = Column(String, primary_key=True)
    workflow_id = Column(String, nullable=True)
    task_id = Column(String, nullable=True)
    status = Column(String, default="pending")  # pending, queued, running, completed, failed, cancelled
    logs = Column(JSON, default=list)
    started_at = Column(DateTime, default=datetime.utcnow)
    completed_at = Column(DateTime, nullable=True)
    error = Column(Text, nullable=True)


class CrawlQueue(Base):
    """Queue of IDs to be crawled in batches"""

    __tablename__ = "crawl_queue"

    id = Column(Integer, primary_key=True, autoincrement=True)
    zalo_oa_id = Column(String(100), nullable=False, unique=True)
    batch_number = Column(Integer, nullable=False)
    status = Column(String(20), default="pending")  # pending, processing, completed, failed
    execution_id = Column(String(100), nullable=True)
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    started_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    retry_count = Column(Integer, default=0)


class BatchProgress(Base):
    """Overall progress tracking for batch crawling"""

    __tablename__ = "batch_progress"

    id = Column(Integer, primary_key=True, autoincrement=True)
    table_name = Column(String(100), nullable=False, unique=True)
    total_ids = Column(Integer, default=0)
    total_batches = Column(Integer, default=0)
    completed_batches = Column(Integer, default=0)
    failed_batches = Column(Integer, default=0)
    current_batch = Column(Integer, default=0)
    started_at = Column(DateTime, nullable=True)
    last_updated = Column(DateTime, default=datetime.utcnow)
    estimated_completion = Column(DateTime, nullable=True)


class RawPage(Base):
    __tablename__ = "raw_pages"

    id = Column(Integer, primary_key=True, autoincrement=True)
    url = Column(String(500), nullable=False)
    execution_id = Column(String(100), nullable=False, index=True)
    storage_path = Column(String(500), nullable=False)
    status = Column(String(50), default="pending")  # pending, processed, failed
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    processed_at = Column(DateTime, nullable=True)


# Database Setup
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./data/crawler_orchestrator.db")
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})


# Enable WAL mode + busy_timeout for SQLite (better concurrency)
@event.listens_for(engine, "connect")
def _set_sqlite_pragma(dbapi_conn, connection_record):
    cursor = dbapi_conn.cursor()
    cursor.execute("PRAGMA journal_mode=WAL")
    cursor.execute("PRAGMA busy_timeout=30000")  # 30s wait instead of instant fail
    cursor.execute("PRAGMA synchronous=NORMAL")  # Faster writes, still safe with WAL
    cursor.close()


SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def init_db():
    # 1. Automatically create all core tables (Execution, CrawlQueue, BatchProgress) if not exists
    Base.metadata.create_all(bind=engine, checkfirst=True)

    # 2. Automatically load all YAML targets and create data tables
    try:
        from app.engine.yaml_parser import YAMLConfigParser
        from app.database.data_service import DataService

        parser = YAMLConfigParser()
        data_service = DataService(DATABASE_URL)

        targets = parser.list_configs()
        for target in targets:
            try:
                config = parser.load_config(target)
                table_name = config["table_name"]
                db_schema = config["db_schema"]
                data_service.ensure_table_exists(table_name, schema=db_schema)
                print(f"[Init] Dynamic table '{table_name}' verified/created from '{target}.yaml'")
            except Exception as e:
                print(f"[Init] Failed to create dynamic table for target '{target}': {e}")
    except Exception as e:
        print(f"[Init] Error during dynamic tables initialization: {e}")


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
