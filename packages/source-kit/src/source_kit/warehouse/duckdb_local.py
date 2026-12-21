"""Local DuckDB warehouse executing transpiled Bronze/Silver SQL over JSONL landings."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import duckdb
import sqlglot

from source_kit.errors import ConfigError
from source_kit.warehouse.sql import parse_requires, parse_tracked, split_statements

_USING_JSON_RE = re.compile(
    r"CREATE\s+EXTERNAL\s+TABLE\s+IF\s+NOT\s+EXISTS\s+([A-Za-z0-9_.]+)\s*\([^;]+\)\s*"
    r"USING\s+JSON\s+LOCATION\s+'([^']+)'",
    re.IGNORECASE | re.DOTALL,
)
_CREATE_MV_RE = re.compile(
    r"CREATE\s+OR\s+REPLACE\s+MATERIALIZED\s+VIEW\s+([A-Za-z0-9_.]+)\s*"
    r"(?:COMMENT\s+'[^']*'\s*)?(?:SCHEDULE\s+CRON\s+'[^']*'\s*)?AS\s+(.+)",
    re.IGNORECASE | re.DOTALL,
)
_DROP_RE = re.compile(r"\bDROP\s+(?:TABLE|VIEW|MATERIALIZED\s+VIEW|SCHEMA)\b", re.IGNORECASE)


class DuckDbWarehouse:
    """Executes schemas, external JSON bronze tables, silver MVs, and DQ checks in DuckDB."""

    def __init__(self, db_path: str | Path, *, local_landing_dir: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.local_landing_dir = local_landing_dir.resolve()

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def _map_table_name(self, full_name: str) -> str:
        # Map 3-part Unity Catalog names (`catalog.schema.table`) -> `schema.table` in DuckDB
        parts = full_name.split(".")
        if len(parts) == 3:
            return f"{parts[1]}.{parts[2]}"
        return full_name

    def _rewrite_3part_refs(self, sql: str) -> str:
        # Replace catalog.bronze.tbl and catalog.silver.tbl -> bronze.tbl / silver.tbl
        return re.sub(r"\b[a-zA-Z0-9_]+\.(bronze|silver)\.([a-zA-Z0-9_]+)\b", r"\1.\2", sql)

    def deploy_schemas(self, sql_text: str) -> list[str]:
        created: list[str] = []
        with self._connect() as con:
            for stmt in split_statements(sql_text):
                rewritten = self._rewrite_3part_refs(stmt)
                m = re.search(
                    r"CREATE\s+SCHEMA\s+IF\s+NOT\s+EXISTS\s+(?:[a-zA-Z0-9_]+\.)?([a-zA-Z0-9_]+)",
                    rewritten,
                    re.IGNORECASE,
                )
                if m:
                    schema_name = m.group(1)
                    con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
                    created.append(schema_name)
        return created

    def deploy_bronze(self, sql_files: list[Path]) -> list[str]:
        deployed: list[str] = []
        with self._connect() as con:
            for path in sorted(sql_files):
                text = path.read_text(encoding="utf-8")
                for stmt in split_statements(text):
                    m = _USING_JSON_RE.search(stmt)
                    if not m:
                        continue
                    tbl = self._map_table_name(m.group(1))
                    loc = m.group(2).rstrip("/")
                    # Resolve relative prefix under local_landing_dir
                    rel = re.sub(r"^s3://[^/]+/", "", loc)
                    glob_path = str(self.local_landing_dir / rel / "**" / "*.json*")
                    files = list((self.local_landing_dir / rel).rglob("*.json*"))
                    if not files:
                        continue
                    # Support empty JSONL files gracefully alongside populated JSONL
                    non_empty = [f for f in files if f.stat().st_size > 0]
                    if not non_empty:
                        continue
                    file_list = [str(f) for f in non_empty]
                    con.execute(
                        f"CREATE OR REPLACE VIEW {tbl} AS "
                        f"SELECT * FROM read_json_auto({json.dumps(file_list)}, "
                        f"union_by_name=true, maximum_object_size=33554432)"
                    )
                    _ = glob_path
                    deployed.append(tbl)
        return deployed

    def deploy_silver(self, sql_files: list[Path]) -> list[str]:
        deployed: list[str] = []
        with self._connect() as con:
            for path in sorted(sql_files):
                text = path.read_text(encoding="utf-8")
                if _DROP_RE.search(text):
                    raise ConfigError(f"Forbidden DROP statement in silver SQL: {path.name}")
                for stmt in split_statements(text):
                    m = _CREATE_MV_RE.search(stmt)
                    if not m:
                        continue
                    tbl = self._map_table_name(m.group(1))
                    body_sql = self._rewrite_3part_refs(m.group(2))
                    transpiled = sqlglot.transpile(body_sql, read="databricks", write="duckdb")[0]
                    con.execute(f"CREATE OR REPLACE TABLE {tbl} AS {transpiled}")
                    deployed.append(tbl)
        return deployed

    def run_dq(self, sql_files: list[Path]) -> dict[str, Any]:
        """Run DQ checks; zero rows returned = pass, statement error = fail."""
        results: list[dict[str, Any]] = []
        failures = 0
        warnings = 0

        with self._connect() as con:
            existing = {
                f"{r[0]}.{r[1]}"
                for r in con.execute(
                    "SELECT table_schema, table_name FROM information_schema.tables"
                ).fetchall()
            }
            for path in sorted(sql_files):
                raw = path.read_text(encoding="utf-8")
                reqs = [self._map_table_name(r) for r in parse_requires(raw)]
                missing = [r for r in reqs if r not in existing]
                if missing:
                    results.append({"file": path.name, "status": "skipped", "missing": missing})
                    continue

                tracked = parse_tracked(raw)
                for stmt in split_statements(raw):
                    rewritten = self._rewrite_3part_refs(stmt)
                    transpiled = sqlglot.transpile(rewritten, read="databricks", write="duckdb")[0]
                    rows = con.execute(transpiled).fetchall()
                    if rows:
                        if tracked:
                            warnings += 1
                            results.append(
                                {
                                    "file": path.name,
                                    "status": "warning",
                                    "tracked": tracked,
                                    "violations": len(rows),
                                }
                            )
                        else:
                            failures += 1
                            results.append(
                                {
                                    "file": path.name,
                                    "status": "failed",
                                    "violations": len(rows),
                                }
                            )
                    else:
                        results.append({"file": path.name, "status": "passed", "violations": 0})

        return {
            "passed": failures == 0,
            "failures": failures,
            "warnings": warnings,
            "checks": results,
        }


def sync_s3_bucket_to_local(s3_client: Any, *, bucket: str, dest_dir: Path) -> int:
    """Download objects from an S3 bucket (real or moto) into a local directory for DuckDB."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    paginator = s3_client.get_paginator("list_objects_v2")
    count = 0
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            target = dest_dir / key
            target.parent.mkdir(parents=True, exist_ok=True)
            body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
            target.write_bytes(body)
            count += 1
    return count
