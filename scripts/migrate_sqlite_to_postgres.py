"""
Copy every table from the SQLite database to Postgres.

    uv run python scripts/migrate_sqlite_to_postgres.py \
        sqlite:///./data/crawler_orchestrator.db \
        postgresql+psycopg://pcrawler:PASSWORD@localhost:5432/pcrawler

Stop api/worker/scheduler first. Tables that already contain rows in the target
are skipped (re-running is safe). Columns are created as in the source schema.
"""

import argparse
import sys

from sqlalchemy import Integer, MetaData, Text, create_engine, func, inspect, select, text

BATCH = 1000


def migrate(source_url: str, target_url: str) -> None:
    source = create_engine(source_url)
    target = create_engine(target_url)

    meta = MetaData()
    meta.reflect(bind=source)
    # SQLite type names (DATETIME, ...) aren't valid Postgres DDL: use generic types
    for table in meta.tables.values():
        # SQLite can hold a unique constraint and an index with the same name;
        # in Postgres they share a namespace, so keep only the constraint.
        constraint_names = {c.name for c in table.constraints if c.name}
        for index in list(table.indexes):
            if index.name in constraint_names:
                table.indexes.discard(index)
        for column in table.columns:
            try:
                column.type = column.type.as_generic()
            except NotImplementedError:
                column.type = Text()
            column.server_default = None  # SQLite default expressions don't port
    meta.create_all(bind=target, checkfirst=True)

    target_inspector = inspect(target)
    for table in meta.sorted_tables:
        with target.connect() as tconn:
            existing = tconn.execute(select(func.count()).select_from(table)).scalar()
        if existing:
            print(f"skip  {table.name}: target already has {existing} rows")
            continue

        copied = 0
        with source.connect() as sconn, target.begin() as tconn:
            result = sconn.execution_options(stream_results=True).execute(select(table))
            while rows := result.fetchmany(BATCH):
                tconn.execute(table.insert(), [dict(r._mapping) for r in rows])
                copied += len(rows)

            # Keep autoincrement sequences ahead of copied ids
            pk = [c for c in table.primary_key.columns if c.autoincrement is not False]
            if copied and len(pk) == 1 and isinstance(pk[0].type, Integer):
                col = pk[0].name
                tconn.execute(text(
                    f"SELECT setval(pg_get_serial_sequence('\"{table.name}\"', '{col}'), "
                    f"(SELECT COALESCE(MAX(\"{col}\"), 1) FROM \"{table.name}\"))"
                ))
        print(f"copy  {table.name}: {copied} rows")

    missing = set(meta.tables) - set(target_inspector.get_table_names())
    if missing:
        print(f"WARNING: tables not created in target: {sorted(missing)}", file=sys.stderr)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("source_url")
    parser.add_argument("target_url")
    args = parser.parse_args()
    migrate(args.source_url, args.target_url)
