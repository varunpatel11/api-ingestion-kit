"""source-kit CLI: validate, plan, deploy, and dq."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime
from pathlib import Path

from source_kit.contracts.validate import validate_repo
from source_kit.spec.loader import load_source_config
from source_kit.units import plan_units
from source_kit.warehouse.duckdb_local import DuckDbWarehouse


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="source-kit", description="API ingestion source CLI")
    parser.add_argument("--repo", type=Path, default=Path("."))
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("validate", help="Validate registry, contracts, and silver no-DROP policy")

    p_plan = sub.add_parser("plan", help="Plan extraction units and max quota calls")
    p_plan.add_argument("run_date", nargs="?", default=datetime.now(UTC).strftime("%Y-%m-%d"))
    p_plan.add_argument("--dataset", action="append", default=None)

    p_deploy = sub.add_parser("deploy", help="Deploy schemas, bronze, or silver to local DuckDB")
    p_deploy.add_argument("layer", choices=["schemas", "bronze", "silver", "all"])
    p_deploy.add_argument("--db", type=Path, default=Path("tmp/local.duckdb"))
    p_deploy.add_argument("--landing-dir", type=Path, default=Path("tmp/landing"))

    p_dq = sub.add_parser("dq", help="Run DQ SQL checks against local DuckDB")
    p_dq.add_argument("--db", type=Path, default=Path("tmp/local.duckdb"))
    p_dq.add_argument("--landing-dir", type=Path, default=Path("tmp/landing"))

    args = parser.parse_args(argv)
    repo = args.repo.resolve()

    if args.command == "validate":
        datasets = validate_repo(repo)
        print(json.dumps({"validated": True, "datasets": datasets}, indent=2))
        return 0

    if args.command == "plan":
        cfg = load_source_config(repo / "conf" / "datasets.yaml")
        units = plan_units(cfg, run_date=date.fromisoformat(args.run_date), datasets=args.dataset)
        max_calls = sum(
            cfg.dataset_map()[u.dataset].extract.max_calls_per_run or cfg.defaults.max_calls_per_run
            for u in units
        )
        print(
            json.dumps(
                {
                    "run_date": args.run_date,
                    "units_planned": len(units),
                    "max_quota_calls": max_calls,
                    "units": [u.unit_id for u in units],
                },
                indent=2,
            )
        )
        return 0

    if args.command == "deploy":
        wh = DuckDbWarehouse(args.db, local_landing_dir=args.landing_dir)
        out: dict[str, list[str]] = {}
        if args.layer in ("schemas", "all"):
            schemas_sql = (repo / "bronze" / "sql" / "000_schemas.sql").read_text(encoding="utf-8")
            out["schemas"] = wh.deploy_schemas(schemas_sql)
        if args.layer in ("bronze", "all"):
            bronze_files = sorted(
                p for p in (repo / "bronze" / "sql").glob("*.sql") if p.name != "000_schemas.sql"
            )
            out["bronze"] = wh.deploy_bronze(bronze_files)
        if args.layer in ("silver", "all"):
            silver_files = sorted((repo / "silver" / "sql").glob("*.sql"))
            out["silver"] = wh.deploy_silver(silver_files)
        print(json.dumps(out, indent=2))
        return 0

    if args.command == "dq":
        wh = DuckDbWarehouse(args.db, local_landing_dir=args.landing_dir)
        dq_files = sorted((repo / "tests" / "bronze").glob("*.sql")) + sorted(
            (repo / "tests" / "silver").glob("*.sql")
        )
        res = wh.run_dq(dq_files)
        print(json.dumps(res, indent=2))
        return 0 if res["passed"] else 1

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
