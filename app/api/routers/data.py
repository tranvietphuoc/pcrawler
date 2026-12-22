from typing import Annotated, Any, Dict, List

from fastapi import APIRouter, HTTPException, Path, Query
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from app.database.data_service import DataService, IDENTIFIER_PATTERN
from app.database.models import DATABASE_URL

router = APIRouter()

data_service = DataService(DATABASE_URL)

# Endpoints are sync `def` on purpose: DataService uses blocking SQLAlchemy calls,
# which FastAPI then runs in its threadpool instead of on the event loop.

TableName = Annotated[str, Path(pattern=IDENTIFIER_PATTERN)]
MAX_PAGE_SIZE = 1000


class ColumnDef(BaseModel):
    name: str = Field(pattern=IDENTIFIER_PATTERN)
    type: str = "String"


class TableCreate(BaseModel):
    name: str = Field(pattern=IDENTIFIER_PATTERN)
    schema_def: List[ColumnDef]


def _require_table(table_name: str) -> None:
    if table_name not in data_service.list_tables():
        raise HTTPException(status_code=404, detail=f"Table '{table_name}' not found")


@router.get("/tables")
def list_tables():
    return data_service.list_tables()


@router.get("/tables/{table_name}/schema")
def get_table_schema(table_name: TableName):
    _require_table(table_name)
    return data_service.get_table_schema(table_name)


@router.post("/tables")
def create_table(table_def: TableCreate):
    schema_list = [{"name": c.name, "type": c.type} for c in table_def.schema_def]
    success = data_service.create_table(table_def.name, schema_list)
    if not success:
        raise HTTPException(
            status_code=400, detail="Table already exists or creation failed"
        )
    return {"message": f"Table '{table_def.name}' created"}


@router.post("/tables/{table_name}/insert")
def insert_data(table_name: TableName, data: Dict[str, Any]):
    # Tự động tạo bảng nếu chưa có dựa trên dữ liệu gửi lên
    data_service.ensure_table_exists(table_name, sample_data=data)

    success = data_service.insert_data(table_name, data)
    if not success:
        raise HTTPException(status_code=400, detail="Insert failed")
    return {"message": "Data inserted successfully (table created/verified)"}


@router.get("/tables/{table_name}/data")
def get_table_data(
    table_name: TableName,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
):
    return data_service.get_data(table_name, limit, offset)


@router.get("/tables/{table_name}/count")
def get_table_count(table_name: TableName):
    _require_table(table_name)
    return {"count": data_service.count_rows(table_name)}


@router.get("/tables/{table_name}/export")
def export_table_csv(table_name: TableName):
    _require_table(table_name)
    return StreamingResponse(
        data_service.export_csv_generator(table_name),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{table_name}.csv"'},
    )
