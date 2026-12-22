"""
Typed table storage for flow `save` nodes (schema_mode strict/hybrid), plus
row browsing and CSV/XLSX export for any data table.
"""

import csv
import io
import json
import logging
import re
from datetime import date, datetime
from typing import Dict, Iterator, List, Optional, Sequence, Tuple

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    cast,
    func,
    inspect,
    or_,
    select,
    text,
)
from sqlalchemy.engine import Engine

from app.database.data_service import validate_identifier

logger = logging.getLogger(__name__)

EXTRA_COLUMN = "_extra"
META_COLUMNS = {"_execution_id": Text, "_crawled_at": Text}
TYPE_MAP = {
    "text": Text,
    "integer": BigInteger,
    "float": Float,
    "boolean": Boolean,
    "datetime": DateTime,
    "json": JSON,
}
XLSX_MAX_ROWS = 1_048_575  # Excel sheet limit minus header

_TRUE = {"true", "1", "yes", "y", "on", "có", "co", "x"}
_FALSE = {"false", "0", "no", "n", "off", "không", "khong", ""}
_DATE_FORMATS = (
    "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M", "%d/%m/%Y",
    "%d-%m-%Y %H:%M:%S", "%d-%m-%Y", "%Y/%m/%d", "%m/%d/%Y",
)


class CoercionError(ValueError):
    pass


# ------------------------------------------------------------------ coercion


def _number_text(value: object) -> str:
    text_value = str(value).strip()
    m = re.search(r"-?\d[\d.,]*", text_value)
    if not m:
        raise CoercionError(f"not a number: {value!r}")
    digits = m.group(0)
    if digits.count(".") + digits.count(",") > 1 or re.search(r"[.,]\d{3}$", digits):
        digits = re.sub(r"[.,]", "", digits)
    return digits.replace(",", ".")


def coerce(value: object, col_type: str) -> object:
    """Convert a scraped value to the column type. Empty -> None. Raises CoercionError."""
    if value is None or (isinstance(value, str) and not value.strip()) or value == []:
        return None
    if col_type == "text":
        return json.dumps(value, ensure_ascii=False) if isinstance(value, (list, dict)) else str(value)
    if col_type == "integer":
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, int):
            return value
        return int(float(_number_text(value)))
    if col_type == "float":
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
        return float(_number_text(value))
    if col_type == "boolean":
        if isinstance(value, bool):
            return value
        key = str(value).strip().lower()
        if key in _TRUE:
            return True
        if key in _FALSE:
            return False
        raise CoercionError(f"not a boolean: {value!r}")
    if col_type == "datetime":
        if isinstance(value, datetime):
            return value
        raw = str(value).strip()
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            return parsed.replace(tzinfo=None) if parsed.tzinfo else parsed
        except ValueError:
            pass
        for fmt in _DATE_FORMATS:
            try:
                return datetime.strptime(raw, fmt)
            except ValueError:
                continue
        raise CoercionError(f"not a datetime: {value!r}")
    if col_type == "json":
        if isinstance(value, str):
            try:
                return json.loads(value)
            except ValueError:
                return value
        return value
    raise CoercionError(f"unknown type {col_type}")


# -------------------------------------------------------------- table schema


def _declared_table(name: str, columns: Sequence[dict], unique_key: str, mode: str) -> Table:
    metadata = MetaData()
    cols = [Column("id", Integer, primary_key=True, autoincrement=True)]
    names = set()
    for c in columns:
        cols.append(Column(c["name"], TYPE_MAP[c["type"]], index=bool(c.get("index"))))
        names.add(c["name"])
    if unique_key not in names:  # e.g. source_url
        cols.append(Column(unique_key, Text))
        names.add(unique_key)
    if "source_url" not in names:
        cols.append(Column("source_url", Text))
    for meta_name, meta_type in META_COLUMNS.items():
        cols.append(Column(meta_name, meta_type))
    if mode == "hybrid":
        cols.append(Column(EXTRA_COLUMN, JSON))
    return Table(name, metadata, *cols)


def ensure_declared_table(
    engine: Engine, name: str, columns: Sequence[dict], unique_key: str, mode: str
) -> Table:
    """Create the table, or add declared columns missing from an existing one."""
    validate_identifier(name)
    desired = _declared_table(name, columns, unique_key, mode)
    inspector = inspect(engine)
    if not inspector.has_table(name):
        desired.create(engine)
        logger.info(f"[TableStore] created {name} ({mode})")
    else:
        existing = {c["name"]: c for c in inspector.get_columns(name)}
        with engine.begin() as conn:
            for col in desired.columns:
                if col.name in existing:
                    continue
                ddl_type = col.type.compile(dialect=engine.dialect)
                conn.execute(text(f'ALTER TABLE "{name}" ADD COLUMN "{col.name}" {ddl_type}'))
                logger.info(f"[TableStore] added column {name}.{col.name} {ddl_type}")
        for col in columns:
            current = existing.get(col["name"])
            if current is not None:
                want = TYPE_MAP[col["type"]]().compile(dialect=engine.dialect)
                have = current["type"].compile(dialect=engine.dialect)
                if want.split("(")[0] != have.split("(")[0]:
                    logger.warning(
                        f"[TableStore] {name}.{col['name']} is {have}, schema says {want}; "
                        "existing column type is not changed"
                    )
    _ensure_unique(engine, name, unique_key)
    return Table(name, MetaData(), autoload_with=engine)


def _ensure_unique(engine: Engine, table: str, column: str) -> None:
    try:
        with engine.begin() as conn:
            conn.execute(text(
                f'CREATE UNIQUE INDEX IF NOT EXISTS "uq_{table}_{column}" ON "{table}" ("{column}")'
            ))
    except Exception as e:
        logger.warning(f"[TableStore] unique index on {table}.{column} failed: {e}")


# -------------------------------------------------------------------- saving


def prepare_rows(
    rows: Sequence[dict], columns: Sequence[dict], unique_key: str, mode: str
) -> Tuple[List[dict], List[str]]:
    """Coerce rows to the declared schema. Returns (clean_rows, rejection_reasons)."""
    declared = {c["name"]: c for c in columns}
    passthrough = {unique_key, "source_url", *META_COLUMNS}
    clean, rejected = [], []
    for row in rows:
        out: Dict[str, object] = {}
        extra: Dict[str, object] = {}
        problem = None
        for key, value in row.items():
            if key in declared:
                try:
                    out[key] = coerce(value, declared[key]["type"])
                except CoercionError as e:
                    out[key] = None
                    extra[f"{key}__raw"] = value  # keep the original for debugging
                    if declared[key].get("required"):
                        problem = f"{key}: {e}"
            elif key in passthrough:
                out[key] = None if value in (None, "") else str(value)
            else:
                extra[key] = value
        for name, col in declared.items():
            if col.get("required") and out.get(name) is None and not problem:
                problem = f"{name}: required but empty"
        if problem:
            rejected.append(problem)
            continue
        if mode == "hybrid":
            out[EXTRA_COLUMN] = extra or None
        clean.append(out)
    return clean, rejected


def upsert_rows(engine: Engine, table: Table, rows: List[dict], unique_key: str) -> int:
    if not rows:
        return 0
    keys = sorted({k for r in rows for k in r if k in table.c})
    rows = [{k: r.get(k) for k in keys} for r in rows]
    can_upsert = unique_key in keys and all(r.get(unique_key) not in (None, "") for r in rows)

    if engine.dialect.name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert as dialect_insert
    else:
        from sqlalchemy.dialects.sqlite import insert as dialect_insert

    stmt = dialect_insert(table)
    if can_upsert:
        updates = {k: stmt.excluded[k] for k in keys if k != unique_key}
        stmt = (
            stmt.on_conflict_do_update(index_elements=[unique_key], set_=updates)
            if updates
            else stmt.on_conflict_do_nothing(index_elements=[unique_key])
        )
    with engine.begin() as conn:
        conn.execute(stmt, rows)
    return len(rows)


def save_records(
    engine: Engine, name: str, rows: Sequence[dict], columns: Sequence[dict],
    unique_key: str, mode: str,
) -> Tuple[int, List[str]]:
    table = ensure_declared_table(engine, name, columns, unique_key, mode)
    clean, rejected = prepare_rows(rows, columns, unique_key, mode)
    return upsert_rows(engine, table, clean, unique_key), rejected


# ------------------------------------------------------------ browse/export


def _filtered_query(table: Table, execution_id: Optional[str], q: Optional[str]):
    stmt = select(table)
    if execution_id and "_execution_id" in table.c:
        stmt = stmt.where(table.c["_execution_id"] == execution_id)
    if q:
        like = f"%{q.lower()}%"
        stmt = stmt.where(or_(*[func.lower(cast(c, String)).like(like) for c in table.columns]))
    return stmt


def _order(table: Table, stmt):
    pk = list(table.primary_key.columns)
    return stmt.order_by(*(pk or [list(table.columns)[0]]))


def _jsonable(value: object) -> object:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def query_rows(
    engine: Engine, name: str, limit: int, offset: int,
    execution_id: Optional[str] = None, q: Optional[str] = None,
) -> dict:
    validate_identifier(name)
    table = Table(name, MetaData(), autoload_with=engine)
    stmt = _filtered_query(table, execution_id, q)
    with engine.connect() as conn:
        total = conn.execute(select(func.count()).select_from(stmt.subquery())).scalar()
        result = conn.execute(_order(table, stmt).limit(limit).offset(offset))
        rows = [{k: _jsonable(v) for k, v in r._mapping.items()} for r in result]
    return {"columns": [c.name for c in table.columns], "rows": rows, "total": total}


def _cell(value: object) -> object:
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return value


def iter_export_rows(
    engine: Engine, name: str, execution_id: Optional[str] = None, chunk: int = 1000
) -> Tuple[List[str], Iterator[list]]:
    validate_identifier(name)
    table = Table(name, MetaData(), autoload_with=engine)
    headers = [c.name for c in table.columns]
    stmt = _order(table, _filtered_query(table, execution_id, None))

    def rows() -> Iterator[list]:
        offset = 0
        while True:
            with engine.connect() as conn:
                batch = conn.execute(stmt.limit(chunk).offset(offset)).fetchall()
            if not batch:
                return
            for r in batch:
                yield [_cell(v) for v in r]
            offset += chunk

    return headers, rows()


def export_csv(engine: Engine, name: str, execution_id: Optional[str] = None) -> Iterator[bytes]:
    headers, rows = iter_export_rows(engine, name, execution_id)
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    # BOM so Excel opens Vietnamese text as UTF-8
    yield "﻿".encode("utf-8")
    writer.writerow(headers)
    for i, row in enumerate(rows, 1):
        writer.writerow([spreadsheet_safe(v) for v in row])
        if i % 500 == 0:
            yield buffer.getvalue().encode("utf-8")
            buffer.seek(0)
            buffer.truncate(0)
    yield buffer.getvalue().encode("utf-8")


def export_xlsx(engine: Engine, name: str, execution_id: Optional[str] = None) -> bytes:
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    from openpyxl.styles import Font

    headers, rows = iter_export_rows(engine, name, execution_id)
    wb = Workbook(write_only=True)
    ws = wb.create_sheet(title=name[:31])
    bold = Font(bold=True)
    header_cells = []
    for h in headers:
        cell = WriteOnlyCell(ws, value=h)
        cell.font = bold
        header_cells.append(cell)
    ws.append(header_cells)
    for i, row in enumerate(rows):
        if i >= XLSX_MAX_ROWS:
            logger.warning(f"[Export] {name}: truncated at Excel's row limit")
            break
        ws.append([spreadsheet_safe(v) for v in row])
    out = io.BytesIO()
    wb.save(out)
    return out.getvalue()


_ILLEGAL_XLSX = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def spreadsheet_safe(value: object) -> object:
    if isinstance(value, str):
        value = _ILLEGAL_XLSX.sub("", value)
        # Formula injection: Excel executes cells starting with these characters
        if value[:1] in ("=", "+", "-", "@") and not re.fullmatch(r"-?\d+(\.\d+)?", value):
            value = "'" + value
    return value
