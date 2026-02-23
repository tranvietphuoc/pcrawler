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
import json
import os

Base = declarative_base()


class Execution(Base):
    """Track crawl execution status for N8N/Airflow integration"""

    __tablename__ = "executions"

    id = Column(String, primary_key=True)
    workflow_id = Column(String, nullable=True)  # For compatibility with old schema
    task_id = Column(String, nullable=True)  # Celery task ID for cancellation
    status = Column(
        String, default="pending"
    )  # pending, queued, running, completed, failed, cancelled
    logs = Column(JSON, default=list)  # Store log history
    started_at = Column(DateTime, default=datetime.utcnow)
    completed_at = Column(DateTime, nullable=True)
    error = Column(Text, nullable=True)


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
    Base.metadata.create_all(bind=engine, checkfirst=True)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
