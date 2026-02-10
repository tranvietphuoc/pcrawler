from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
from typing import List, Dict, Any
from app.database.data_service import DataService
from app.database.models import DATABASE_URL

router = APIRouter()

# Instantiate DataService
data_service = DataService(DATABASE_URL)


class ColumnDef(BaseModel):
    name: str
    type: str = "String"


class TableCreate(BaseModel):
    name: str
    schema_def: List[ColumnDef]


@router.get("/tables")
async def list_tables():
    return data_service.list_tables()


@router.get("/tables/{table_name}/schema")
async def get_table_schema(table_name: str):
    schema = data_service.get_table_schema(table_name)
    if not schema:
        # It might be empty or table doesn't exist.
        # Check existence check inside service returns empty if not exists.
        pass
    return schema


@router.post("/tables")
async def create_table(table_def: TableCreate):
    # Convert Pydantic model to list of dicts
    schema_list = [{"name": c.name, "type": c.type} for c in table_def.schema_def]
    success = data_service.create_table(table_def.name, schema_list)
    if not success:
        raise HTTPException(
            status_code=400, detail="Table already exists or creation failed"
        )
    return {"message": f"Table '{table_def.name}' created"}


@router.post("/tables/{table_name}/insert")
async def insert_data(table_name: str, data: Dict[str, Any]):
    # Tự động tạo bảng nếu chưa có dựa trên dữ liệu gửi lên
    data_service.ensure_table_exists(table_name, sample_data=data)

    success = data_service.insert_data(table_name, data)
    if not success:
        raise HTTPException(status_code=400, detail="Insert failed")
    return {"message": "Data inserted successfully (table created/verified)"}


@router.get("/tables/{table_name}/data")
async def get_table_data(table_name: str, limit: int = 50, offset: int = 0):
    return data_service.get_data(table_name, limit, offset)


@router.get("/tables/{table_name}/count")
async def get_table_count(table_name: str):
    count = data_service.count_rows(table_name)
    return {"count": count}


@router.get("/tables/{table_name}/export")
async def export_table_csv(table_name: str):
    from fastapi.responses import StreamingResponse

    try:
        return StreamingResponse(
            data_service.export_csv_generator(table_name),
            media_type="text/csv",
            headers={"Content-Disposition": f"attachment; filename={table_name}.csv"},
        )
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))
