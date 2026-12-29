"""Fetch live daily ECB FX rates from the free Frankfurter API (no API key required)
using the project's enterprise `ingest_run_id` schema contract.

Convention (matches seeds/fx_rates.csv):
  base_currency -> quote_currency ('CAD')
  fx_rate = units of CAD per 1 unit of base_currency

Writes:
  - data/api_fx_rates.csv (always)
  - `<catalog>.raw.fx_rates_api` in Databricks (when --load-databricks is passed)

Usage:
  python scripts/ingest_fx_api.py
  python scripts/ingest_fx_api.py --start 2026-12-14 --end 2026-12-18
  python scripts/ingest_fx_api.py --load-databricks
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import urllib.request
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_PATH = ROOT / ".env"
OUT_CSV = ROOT / "data" / "api_fx_rates.csv"

GROUP_CCY = "CAD"
CURRENCIES = ["USD", "EUR", "GBP", "JPY"]
SOURCE_SYSTEM = "FRANKFURTER_API"
RATE_TYPE = "ECB_DAILY"


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def fetch_rates(start_date: str, end_date: str) -> list[dict]:
    to_list = ",".join(CURRENCIES)
    url = f"https://api.frankfurter.app/{start_date}..{end_date}?from={GROUP_CCY}&to={to_list}"
    print(f"Fetching ECB FX rates: {url}")

    req = urllib.request.Request(url, headers={"User-Agent": "fin-recon-dbt/1.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    rows: list[dict] = []

    for as_of_date, rate_map in sorted(data.get("rates", {}).items()):
        ingest_run_id = f"fx_api_{as_of_date.replace('-', '')}_001"
        # Include identity rate CAD -> CAD = 1.000000
        rows.append(
            {
                "ingest_run_id": ingest_run_id,
                "as_of_date": as_of_date,
                "ingested_at": ingested_at,
                "source_system": SOURCE_SYSTEM,
                "base_currency": GROUP_CCY,
                "quote_currency": GROUP_CCY,
                "fx_rate": "1.000000",
                "rate_type": RATE_TYPE,
            }
        )
        for ccy, cad_to_ccy in sorted(rate_map.items()):
            # Frankfurter returns 1 CAD = X ccy; invert to get 1 ccy = Y CAD
            ccy_to_cad = (Decimal("1") / Decimal(str(cad_to_ccy))).quantize(
                Decimal("0.000001"), rounding=ROUND_HALF_UP
            )
            rows.append(
                {
                    "ingest_run_id": ingest_run_id,
                    "as_of_date": as_of_date,
                    "ingested_at": ingested_at,
                    "source_system": SOURCE_SYSTEM,
                    "base_currency": ccy,
                    "quote_currency": GROUP_CCY,
                    "fx_rate": f"{ccy_to_cad:.6f}",
                    "rate_type": RATE_TYPE,
                }
            )
    return rows


def write_csv(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "ingest_run_id",
        "as_of_date",
        "ingested_at",
        "source_system",
        "base_currency",
        "quote_currency",
        "fx_rate",
        "rate_type",
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows to {path}")


def load_to_databricks(rows: list[dict]) -> None:
    from databricks import sql as dbsql

    load_dotenv(ENV_PATH)
    host = os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/")
    http_path = os.environ["DATABRICKS_HTTP_PATH"]
    token = os.environ["DATABRICKS_TOKEN"]
    catalog = os.environ.get("DATABRICKS_CATALOG", "fin_recon")

    table_name = f"`{catalog}`.`raw`.`fx_rates_api`"
    print(f"Loading {len(rows)} rows into {table_name} ...")

    with dbsql.connect(server_hostname=host, http_path=http_path, access_token=token) as conn:
        with conn.cursor() as cur:
            cur.execute(f"create schema if not exists `{catalog}`.`raw`")
            cur.execute(
                f"""
                create table if not exists {table_name} (
                    ingest_run_id string,
                    as_of_date date,
                    ingested_at timestamp,
                    source_system string,
                    base_currency string,
                    quote_currency string,
                    fx_rate decimal(18, 6),
                    rate_type string
                ) using delta
                """
            )
            # Idempotent reload by ingest_run_id
            run_ids = sorted({r["ingest_run_id"] for r in rows})
            if run_ids:
                quoted = ", ".join(f"'{rid}'" for rid in run_ids)
                cur.execute(f"delete from {table_name} where ingest_run_id in ({quoted})")

            values_sql = ",\n".join(
                f"('{r['ingest_run_id']}', date '{r['as_of_date']}', timestamp '{r['ingested_at']}', "
                f"'{r['source_system']}', '{r['base_currency']}', '{r['quote_currency']}', "
                f"{r['fx_rate']}, '{r['rate_type']}')"
                for r in rows
            )
            cur.execute(f"insert into {table_name} values\n{values_sql}")

    print(f"Loaded {len(rows)} rows into {table_name} (idempotent by ingest_run_id).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch live ECB FX rates from Frankfurter API.")
    default_end = date.today()
    default_start = default_end - timedelta(days=7)
    parser.add_argument("--start", default=default_start.isoformat(), help="Start date YYYY-MM-DD")
    parser.add_argument("--end", default=default_end.isoformat(), help="End date YYYY-MM-DD")
    parser.add_argument("--load-databricks", action="store_true", help="Also load into <catalog>.raw.fx_rates_api")
    args = parser.parse_args()

    rows = fetch_rates(args.start, args.end)
    if not rows:
        raise SystemExit("No FX rates returned for the requested date range.")

    write_csv(rows, OUT_CSV)
    print("\nSample rates (1 unit -> CAD):")
    for r in rows[:5]:
        print(f"  {r['as_of_date']}  {r['base_currency']} -> {r['quote_currency']} = {r['fx_rate']}  ({r['ingest_run_id']})")

    if args.load_databricks:
        load_to_databricks(rows)


if __name__ == "__main__":
    main()
