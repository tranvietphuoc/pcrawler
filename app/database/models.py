from sqlalchemy import (
    create_engine,
    Column,
    String,
    Integer,
    Text,
    DateTime,
    JSON,
    UniqueConstraint,
    Boolean,
    Float,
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
    __table_args__ = (UniqueConstraint("execution_id", "url", name="uq_raw_pages_exec_url"),)
    storage_path = Column(String(500), nullable=False)
    status = Column(String(50), default="pending")  # pending, processed, failed
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    processed_at = Column(DateTime, nullable=True)


class CrawlerFlow(Base):
    """User-defined crawler flow (graph of nodes) edited in the frontend"""

    __tablename__ = "crawler_flows"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(200), nullable=False)
    description = Column(Text, nullable=True)
    definition = Column(JSON, nullable=False)
    schedule = Column(String(100), nullable=True)  # 5-field cron
    schedule_enabled = Column(Boolean, nullable=False, default=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class LlmConnection(Base):
    """A provider account the user configured in the UI. API key is encrypted."""

    __tablename__ = "llm_connections"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(100), nullable=False)
    provider = Column(String(30), nullable=False)
    base_url = Column(String(500), nullable=True)
    api_key_encrypted = Column(Text, nullable=True)
    api_key_hint = Column(String(20), nullable=True)  # masked, for display
    default_model = Column(String(200), nullable=True)
    # Unused: costs come only from provider-reported usage. Kept so existing
    # databases (NOT NULL column) keep accepting inserts.
    prices = Column(JSON, nullable=False, default=dict)
    is_default = Column(Boolean, nullable=False, default=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class LlmUsage(Base):
    """Token usage per (run, connection, model), with cost at the price set at that time."""

    __tablename__ = "llm_usage"

    id = Column(Integer, primary_key=True, autoincrement=True)
    created_at = Column(DateTime, default=datetime.utcnow, index=True)
    kind = Column(String(20), nullable=False)  # run | preview | legacy
    flow_id = Column(Integer, nullable=True, index=True)
    execution_id = Column(String(100), nullable=True, index=True)
    connection_id = Column(Integer, nullable=True)
    provider = Column(String(30), nullable=False)
    model = Column(String(200), nullable=False)
    calls = Column(Integer, nullable=False, default=0)
    errors = Column(Integer, nullable=False, default=0)
    input_tokens = Column(Integer, nullable=False, default=0)
    output_tokens = Column(Integer, nullable=False, default=0)
    cache_read_tokens = Column(Integer, nullable=False, default=0)
    cache_write_tokens = Column(Integer, nullable=False, default=0)
    cost_usd = Column(Float, nullable=True)  # None when no price is configured


# Database Setup
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./data/crawler_orchestrator.db")

# Shared with DataService so API/worker use a single pool (and SQLite pragmas)
from app.database.data_service import get_engine  # noqa: E402

engine = get_engine(DATABASE_URL)


SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def init_db():
    # 1. Automatically create all core tables (Execution, CrawlQueue, BatchProgress) if not exists
    Base.metadata.create_all(bind=engine, checkfirst=True)
    # create_all doesn't alter existing tables: add the dedup index for old DBs
    from sqlalchemy import text

    try:
        with engine.begin() as conn:
            conn.execute(text(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_raw_pages_exec_url "
                "ON raw_pages (execution_id, url)"
            ))
    except Exception as e:
        print(f"[Init] Could not create raw_pages unique index (duplicates?): {e}")

    _add_missing_columns()
    seed_example_flows()


def _add_missing_columns():
    """create_all() never alters existing tables; add columns introduced later."""
    from sqlalchemy import inspect, text

    additions = {
        "crawler_flows": {
            "schedule": "VARCHAR(100)",
            "schedule_enabled": "BOOLEAN NOT NULL DEFAULT FALSE",
        },
    }
    inspector = inspect(engine)
    for table, columns in additions.items():
        if not inspector.has_table(table):
            continue
        existing = {c["name"] for c in inspector.get_columns(table)}
        with engine.begin() as conn:
            for name, ddl in columns.items():
                if name not in existing:
                    conn.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}"))
                    print(f"[Init] Added column {table}.{name}")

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


def seed_example_flows():
    """Insert example flows from config/flows/*.json when the flows table is empty."""
    import glob
    import json

    from app.flow.schema import FlowUpsert

    db = SessionLocal()
    try:
        if db.query(CrawlerFlow).count():
            return
        for path in sorted(glob.glob(os.path.join("config", "flows", "*.json"))):
            try:
                with open(path, encoding="utf-8") as f:
                    body = FlowUpsert.model_validate(json.load(f))
                db.add(CrawlerFlow(
                    name=body.name,
                    description=body.description,
                    definition=body.definition.model_dump(mode="json"),
                ))
            except Exception as e:
                print(f"[Init] Skipping example flow {path}: {e}")
        db.commit()
    finally:
        db.close()


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
