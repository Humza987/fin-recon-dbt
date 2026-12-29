"""Generate deterministic, realistic, dirty financial data for GL (SAP) vs. Holdings recon.

Writes:
  seeds/
    - company_code_ref.csv
    - gl_account_mapping.csv
    - fx_rates.csv
    - sap_gl_journal_lines.csv
    - holdings_positions.csv
    - ingest_batch_log.csv
  data/expected_answer_key/
    - expected_recon_detail.csv
    - expected_recon_summary.csv

3-currency enterprise model:
  - local_currency:      transaction / instrument currency (e.g., USD, EUR, GBP, JPY, CAD)
  - functional_currency: legal entity / company code currency (CA01=CAD, US01=USD, EU01=EUR, UK01=GBP)
  - group_currency:      always CAD across every entry
"""

from __future__ import annotations

import csv
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SEEDS_DIR = ROOT / "seeds"
ANSWER_DIR = ROOT / "data" / "expected_answer_key"

GROUP_CCY = "CAD"
TOL_LOCAL = Decimal("0.01")
TOL_FUNC = Decimal("0.01")
TOL_GROUP = Decimal("0.05")

DATES = [
    "2026-12-14",
    "2026-12-15",
    "2026-12-16",
    "2026-12-17",
    "2026-12-18",
]

# Rate to convert 1 unit of currency -> CAD
FX_TO_CAD: dict[str, dict[str, Decimal]] = {
    "2026-12-14": {"CAD": Decimal("1.000000"), "USD": Decimal("1.380000"), "EUR": Decimal("1.495000"), "GBP": Decimal("1.745000"), "JPY": Decimal("0.009100")},
    "2026-12-15": {"CAD": Decimal("1.000000"), "USD": Decimal("1.382000"), "EUR": Decimal("1.498000"), "GBP": Decimal("1.748000"), "JPY": Decimal("0.009120")},
    "2026-12-16": {"CAD": Decimal("1.000000"), "USD": Decimal("1.379000"), "EUR": Decimal("1.492000"), "GBP": Decimal("1.742000"), "JPY": Decimal("0.009080")},
    "2026-12-17": {"CAD": Decimal("1.000000"), "USD": Decimal("1.385000"), "EUR": Decimal("1.501000"), "GBP": Decimal("1.751000"), "JPY": Decimal("0.009150")},
    "2026-12-18": {"CAD": Decimal("1.000000"), "USD": Decimal("1.388000"), "EUR": Decimal("1.504000"), "GBP": Decimal("1.755000"), "JPY": Decimal("0.009180")},
}

COMPANIES = [
    {"company_code": "CA01", "portfolio_id": "PF_CA_EQ", "entity_name": "Canadian Equity Fund", "functional_currency": "CAD", "group_currency": GROUP_CCY},
    {"company_code": "US01", "portfolio_id": "PF_US_EQ", "entity_name": "US Core Equity Fund", "functional_currency": "USD", "group_currency": GROUP_CCY},
    {"company_code": "EU01", "portfolio_id": "PF_EU_FI", "entity_name": "Euro Fixed Income Fund", "functional_currency": "EUR", "group_currency": GROUP_CCY},
    {"company_code": "UK01", "portfolio_id": "PF_UK_BAL", "entity_name": "UK Balanced Fund", "functional_currency": "GBP", "group_currency": GROUP_CCY},
]
COMPANY_BY_CODE = {c["company_code"]: c for c in COMPANIES}

GL_MAPPING = [
    {"gl_account": "120100", "gl_account_name": "Equity Investments - Book Value", "asset_class": "EQUITY", "recon_scope": "INCLUDE", "normal_balance_sign": "DEBIT", "notes": "In-scope equity position account"},
    {"gl_account": "120200", "gl_account_name": "Fixed Income Investments - Book Value", "asset_class": "FIXED_INCOME", "recon_scope": "INCLUDE", "normal_balance_sign": "DEBIT", "notes": "In-scope bond position account"},
    {"gl_account": "120300", "gl_account_name": "ADR / Cross-Border Equity - Book Value", "asset_class": "EQUITY", "recon_scope": "INCLUDE", "normal_balance_sign": "DEBIT", "notes": "In-scope cross-currency equity account"},
    {"gl_account": "610010", "gl_account_name": "Management Fee Expense", "asset_class": "EXPENSE", "recon_scope": "EXCLUDE", "normal_balance_sign": "DEBIT", "notes": "Out of scope for holdings recon"},
    # Intentionally NOT mapped here: 129999 (Suspense Asset Account) appears in SAP GL on 2026-12-18!
]


@dataclass(frozen=True)
class PositionSpec:
    company_code: str
    security_id: str
    gl_account: str
    local_currency: str
    base_qty: Decimal
    base_local: Decimal


BASE_POSITIONS = [
    PositionSpec("CA01", "SEC_RY", "120100", "CAD", Decimal("1000"), Decimal("145000.00")),
    PositionSpec("CA01", "SEC_ENB", "120100", "CAD", Decimal("2500"), Decimal("125000.00")),
    PositionSpec("CA01", "SEC_AAPL_CA", "120300", "USD", Decimal("500"), Decimal("95000.00")),
    PositionSpec("US01", "SEC_MSFT", "120100", "USD", Decimal("300"), Decimal("126000.00")),
    PositionSpec("US01", "SEC_ASML_US", "120300", "EUR", Decimal("100"), Decimal("82000.00")),
    PositionSpec("US01", "SEC_NESN_US", "120300", "EUR", Decimal("0"), Decimal("0.00")),
    PositionSpec("EU01", "SEC_BUND10Y", "120200", "EUR", Decimal("500"), Decimal("480000.00")),
    PositionSpec("EU01", "SEC_SAN", "120100", "EUR", Decimal("4000"), Decimal("19000.00")),
    PositionSpec("EU01", "SEC_AZN_EU", "120300", "GBP", Decimal("250"), Decimal("30000.00")),
    PositionSpec("UK01", "SEC_SHEL", "120100", "GBP", Decimal("1500"), Decimal("40500.00")),
    PositionSpec("UK01", "SEC_TM_UK", "120300", "JPY", Decimal("1000"), Decimal("2800000.00")),
]


def q2(val: Decimal) -> Decimal:
    return val.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def convert(amount: Decimal, from_ccy: str, to_ccy: str, as_of_date: str) -> Decimal:
    if from_ccy == to_ccy:
        return q2(amount)
    rates = FX_TO_CAD[as_of_date]
    cad_amt = amount * rates[from_ccy]
    return q2(cad_amt / rates[to_ccy])


def write_csv(path: Path, rows: list[dict], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def classify_status(
    gl_present: bool,
    h_present: bool,
    gl_l: Decimal,
    gl_f: Decimal,
    gl_g: Decimal,
    h_l: Decimal,
    h_f: Decimal,
    h_g: Decimal,
) -> str:
    if not gl_present and h_present:
        return "MISSING_IN_LEDGER"
    if gl_present and not h_present:
        return "MISSING_IN_HOLDINGS"
    if (
        gl_l == Decimal("0.00")
        and h_l == Decimal("0.00")
        and gl_f == Decimal("0.00")
        and h_f == Decimal("0.00")
        and gl_g == Decimal("0.00")
        and h_g == Decimal("0.00")
    ):
        return "MATCH_ZERO"
    diff_l = abs(gl_l - h_l)
    diff_f = abs(gl_f - h_f)
    diff_g = abs(gl_g - h_g)
    if diff_l <= TOL_LOCAL and diff_f <= TOL_FUNC and diff_g <= TOL_GROUP:
        return "MATCH"
    return "DIFF"


def make_gl_line(
    *,
    ingest_run_id: str,
    ingested_at: str,
    as_of_date: str,
    company_code: str,
    document_id: str,
    line_item: str,
    gl_account: str,
    security_id: str,
    debit_credit: str,
    amount_local_abs: Decimal,
    local_ccy: str,
    amount_func_abs: Decimal,
    func_ccy: str,
    amount_group_abs: Decimal,
    line_description: str,
) -> dict:
    return {
        "ingest_run_id": ingest_run_id,
        "as_of_date": as_of_date,
        "ingested_at": ingested_at,
        "source_system": "SAP_ECC",
        "company_code": company_code,
        "document_id": document_id,
        "line_item": line_item,
        "gl_account": gl_account,
        "security_id": security_id,
        "debit_credit_ind": debit_credit,  # S = Debit (+), H = Credit (-)
        "local_currency": local_ccy,
        "amount_local": str(q2(amount_local_abs)),
        "functional_currency": func_ccy,
        "amount_functional": str(q2(amount_func_abs)),
        "group_currency": GROUP_CCY,
        "amount_group": str(q2(amount_group_abs)),
        "line_description": line_description,
    }


def make_holding_row(
    *,
    ingest_run_id: str,
    ingested_at: str,
    as_of_date: str,
    company_code: str,
    portfolio_id: str,
    security_id: str,
    quantity: Decimal,
    local_ccy: str,
    amount_local: Decimal,
    func_ccy: str,
    amount_functional: Decimal,
    amount_group: Decimal,
) -> dict:
    return {
        "ingest_run_id": ingest_run_id,
        "as_of_date": as_of_date,
        "ingested_at": ingested_at,
        "source_system": "CUSTODY_POS",
        "company_code": company_code,
        "portfolio_id": portfolio_id,
        "security_id": security_id,
        "quantity": str(q2(quantity)),
        "local_currency": local_ccy,
        "amount_local": str(q2(amount_local)),
        "functional_currency": func_ccy,
        "amount_functional": str(q2(amount_functional)),
        "group_currency": GROUP_CCY,
        "amount_group": str(q2(amount_group)),
    }


def main() -> None:
    fx_rows: list[dict] = []
    gl_rows: list[dict] = []
    holding_rows: list[dict] = []
    expected_detail: list[dict] = []

    doc_counter = 100001

    for day_idx, as_of_date in enumerate(DATES):
        gl_run = f"sap_gl_{as_of_date.replace('-', '')}_001"
        gl_ts = f"{as_of_date} 06:15:00"
        h_run = f"holdings_{as_of_date.replace('-', '')}_001"
        h_ts = f"{as_of_date} 06:30:00"
        fx_run = f"fx_{as_of_date.replace('-', '')}_001"
        fx_ts = f"{as_of_date} 05:00:00"

        # 1) FX rates (intentionally omit JPY -> CAD on 2026-12-16 to test forward-fill)
        for ccy, rate in FX_TO_CAD[as_of_date].items():
            if as_of_date == "2026-12-16" and ccy == "JPY":
                continue
            fx_rows.append(
                {
                    "ingest_run_id": fx_run,
                    "as_of_date": as_of_date,
                    "ingested_at": fx_ts,
                    "source_system": "FX_FEED",
                    "base_currency": ccy,
                    "quote_currency": GROUP_CCY,
                    "fx_rate": f"{rate:.6f}",
                    "rate_type": "EOD_SPOT",
                }
            )

        # Clean post-dedup expected state for this day
        day_gl: dict[tuple[str, str, str, str, str], dict[str, Decimal]] = {}
        day_h: dict[tuple[str, str, str, str, str], dict[str, Decimal]] = {}

        # 2) Base positions across all 4 entities
        for pos in BASE_POSITIONS:
            comp = COMPANY_BY_CODE[pos.company_code]
            func_ccy = comp["functional_currency"]
            portfolio_id = comp["portfolio_id"]

            # Slight daily growth on active positions
            scale = Decimal("1.00") + Decimal("0.01") * day_idx
            true_local = q2(pos.base_local * scale)
            qty = q2(pos.base_qty * (Decimal("1.00") if pos.base_qty == 0 else Decimal("1.00")))
            true_func = convert(true_local, pos.local_currency, func_ccy, as_of_date)
            true_group = convert(true_local, pos.local_currency, GROUP_CCY, as_of_date)

            # Default GL & Holdings match true amounts
            gl_local, gl_func, gl_group = true_local, true_func, true_group
            h_local, h_func, h_group = true_local, true_func, true_group
            include_gl = True
            include_h = True
            scenario = "MATCH_EXACT"

            # Planted reconciliation scenarios
            if pos.security_id == "SEC_NESN_US":
                scenario = "MATCH_ZERO"
                gl_local = gl_func = gl_group = Decimal("0.00")
                h_local = h_func = h_group = Decimal("0.00")

            elif pos.security_id == "SEC_MSFT" and as_of_date == "2026-12-14":
                # Penny rounding within tolerance (0.01 local)
                scenario = "MATCH_WITHIN_TOLERANCE_LOCAL"
                h_local = q2(gl_local + Decimal("0.01"))
                h_func = h_local
                h_group = convert(h_local, pos.local_currency, GROUP_CCY, as_of_date)

            elif pos.security_id == "SEC_SAN" and as_of_date == "2026-12-15":
                # FX rounding within group tolerance (0.03 CAD <= 0.05 CAD)
                scenario = "MATCH_WITHIN_TOLERANCE_GROUP"
                h_group = q2(gl_group + Decimal("0.03"))

            elif pos.security_id == "SEC_ENB" and as_of_date in ("2026-12-14", "2026-12-15"):
                # Real break open Days 1-2, resolves on Day 3
                scenario = "DIFF_RESOLVES_DAY3"
                h_local = q2(gl_local + Decimal("250.00"))
                h_func = h_local
                h_group = h_local

            elif pos.security_id == "SEC_BUND10Y":
                # Persistent break across all 5 days (great for Break Aging!)
                scenario = "DIFF_PERSISTENT"
                h_local = q2(gl_local - Decimal("1200.00"))
                h_func = h_local
                h_group = convert(h_local, pos.local_currency, GROUP_CCY, as_of_date)

            elif pos.security_id == "SEC_ASML_US" and as_of_date in ("2026-12-17", "2026-12-18"):
                # Matches in Local (EUR) and Functional (USD), breaks ONLY in Group (CAD)!
                scenario = "DIFF_GROUP_CCY_ONLY"
                h_group = q2(gl_group + Decimal("12.50"))

            elif pos.security_id == "SEC_SHEL" and as_of_date in ("2026-12-15", "2026-12-16"):
                # Late trade booking: present in Holdings, missing in GL
                scenario = "MISSING_IN_LEDGER"
                include_gl = False

            key = (as_of_date, pos.company_code, pos.security_id, pos.local_currency, func_ccy)

            # Build GL journal lines (split active positions into 2+ lines to force aggregation!)
            if include_gl:
                day_gl[key] = {"l": gl_local, "f": gl_func, "g": gl_group}
                if scenario == "MATCH_ZERO":
                    doc_id = f"DOC{doc_counter}"
                    doc_counter += 1
                    rev_l = Decimal("50000.00")
                    rev_f = convert(rev_l, pos.local_currency, func_ccy, as_of_date)
                    rev_g = convert(rev_l, pos.local_currency, GROUP_CCY, as_of_date)
                    gl_rows.append(
                        make_gl_line(
                            ingest_run_id=gl_run, ingested_at=gl_ts, as_of_date=as_of_date,
                            company_code=pos.company_code, document_id=doc_id, line_item="001",
                            gl_account=pos.gl_account, security_id=pos.security_id,
                            debit_credit="S", amount_local_abs=rev_l, local_ccy=pos.local_currency,
                            amount_func_abs=rev_f, func_ccy=func_ccy, amount_group_abs=rev_g,
                            line_description="Position buy - later reversed",
                        )
                    )
                    gl_rows.append(
                        make_gl_line(
                            ingest_run_id=gl_run, ingested_at=gl_ts, as_of_date=as_of_date,
                            company_code=pos.company_code, document_id=doc_id, line_item="002",
                            gl_account=pos.gl_account, security_id=pos.security_id,
                            debit_credit="H", amount_local_abs=rev_l, local_ccy=pos.local_currency,
                            amount_func_abs=rev_f, func_ccy=func_ccy, amount_group_abs=rev_g,
                            line_description="Full reversal / close position",
                        )
                    )
                else:
                    # 3 lines: opening debit (+120%), partial trim credit (-20%) = net +100%
                    doc_id = f"DOC{doc_counter}"
                    doc_counter += 1
                    gross_l = q2(gl_local * Decimal("1.20"))
                    trim_l = q2(gross_l - gl_local)
                    gross_f = q2(gl_func * Decimal("1.20"))
                    trim_f = q2(gross_f - gl_func)
                    gross_g = q2(gl_group * Decimal("1.20"))
                    trim_g = q2(gross_g - gl_group)

                    row_001 = make_gl_line(
                        ingest_run_id=gl_run, ingested_at=gl_ts, as_of_date=as_of_date,
                        company_code=pos.company_code, document_id=doc_id, line_item="001",
                        gl_account=pos.gl_account, security_id=pos.security_id,
                        debit_credit="S", amount_local_abs=gross_l, local_ccy=pos.local_currency,
                        amount_func_abs=gross_f, func_ccy=func_ccy, amount_group_abs=gross_g,
                        line_description="Opening / core book position",
                    )
                    row_002 = make_gl_line(
                        ingest_run_id=gl_run, ingested_at=gl_ts, as_of_date=as_of_date,
                        company_code=pos.company_code, document_id=doc_id, line_item="002",
                        gl_account=pos.gl_account, security_id=pos.security_id,
                        debit_credit="H", amount_local_abs=trim_l, local_ccy=pos.local_currency,
                        amount_func_abs=trim_f, func_ccy=func_ccy, amount_group_abs=trim_g,
                        line_description="Partial trim / rebalance credit",
                    )
                    gl_rows.extend([row_001, row_002])

                    # Hygiene trap #1: exact duplicate row inside same batch on 2026-12-16
                    if as_of_date == "2026-12-16" and pos.security_id == "SEC_AAPL_CA":
                        gl_rows.append(dict(row_001))

                    # Hygiene trap #2: restated SAP GL batch _002 supersedes _001 on 2026-12-15
                    if as_of_date == "2026-12-15" and pos.security_id == "SEC_RY":
                        # Corrupt _001 by +5000.00 so forgetting dedup causes a glaring false DIFF
                        corrupted = dict(row_001)
                        corrupted["amount_local"] = str(q2(gross_l + Decimal("5000.00")))
                        corrupted["amount_functional"] = str(q2(gross_f + Decimal("5000.00")))
                        corrupted["amount_group"] = str(q2(gross_g + Decimal("5000.00")))
                        corrupted["line_description"] = "STALE INITIAL POSTING - SUPERSEDED BY _002"
                        gl_rows[-2] = corrupted

                        gl_run_restated = f"sap_gl_{as_of_date.replace('-', '')}_002"
                        gl_ts_restated = f"{as_of_date} 09:45:00"
                        fixed_001 = dict(row_001)
                        fixed_001["ingest_run_id"] = gl_run_restated
                        fixed_001["ingested_at"] = gl_ts_restated
                        fixed_001["line_description"] = "RESTATED POSTING (_002 supersedes _001)"
                        gl_rows.append(fixed_001)

            # Build Holdings row
            if include_h:
                day_h[key] = {"l": h_local, "f": h_func, "g": h_group}
                h_row = make_holding_row(
                    ingest_run_id=h_run, ingested_at=h_ts, as_of_date=as_of_date,
                    company_code=pos.company_code, portfolio_id=portfolio_id,
                    security_id=pos.security_id, quantity=qty,
                    local_ccy=pos.local_currency, amount_local=h_local,
                    func_ccy=func_ccy, amount_functional=h_func, amount_group=h_group,
                )
                # Hygiene trap #3: restated Holdings batch _002 supersedes _001 on 2026-12-17
                if as_of_date == "2026-12-17" and pos.security_id == "SEC_MSFT":
                    stale_h = dict(h_row)
                    stale_h["amount_local"] = str(q2(h_local - Decimal("3333.33")))
                    stale_h["amount_functional"] = str(q2(h_func - Decimal("3333.33")))
                    stale_h["amount_group"] = str(convert(h_local - Decimal("3333.33"), pos.local_currency, GROUP_CCY, as_of_date))
                    holding_rows.append(stale_h)

                    restated_h = dict(h_row)
                    restated_h["ingest_run_id"] = f"holdings_{as_of_date.replace('-', '')}_002"
                    restated_h["ingested_at"] = f"{as_of_date} 10:15:00"
                    holding_rows.append(restated_h)
                else:
                    holding_rows.append(h_row)

            # Track expected detail row (post-cleaning)
            gl_d = day_gl.get(key)
            h_d = day_h.get(key)
            gl_l = gl_d["l"] if gl_d else Decimal("0.00")
            gl_f = gl_d["f"] if gl_d else Decimal("0.00")
            gl_g = gl_d["g"] if gl_d else Decimal("0.00")
            h_l = h_d["l"] if h_d else Decimal("0.00")
            h_f = h_d["f"] if h_d else Decimal("0.00")
            h_g = h_d["g"] if h_d else Decimal("0.00")
            status = classify_status(gl_d is not None, h_d is not None, gl_l, gl_f, gl_g, h_l, h_f, h_g)
            expected_detail.append(
                {
                    "as_of_date": as_of_date,
                    "company_code": pos.company_code,
                    "security_id": pos.security_id,
                    "local_currency": pos.local_currency,
                    "functional_currency": func_ccy,
                    "group_currency": GROUP_CCY,
                    "gl_amount_local": str(gl_l),
                    "holdings_amount_local": str(h_l),
                    "diff_local": str(q2(gl_l - h_l)),
                    "gl_amount_functional": str(gl_f),
                    "holdings_amount_functional": str(h_f),
                    "diff_functional": str(q2(gl_f - h_f)),
                    "gl_amount_group": str(gl_g),
                    "holdings_amount_group": str(h_g),
                    "diff_group": str(q2(gl_g - h_g)),
                    "expected_status": status,
                    "scenario_note": scenario,
                }
            )

        # 3) MISSING_IN_HOLDINGS: stale GL balance on Days 3-5
        if as_of_date in ("2026-12-16", "2026-12-17", "2026-12-18"):
            doc_id = f"DOC{doc_counter}"
            doc_counter += 1
            stale_amt = Decimal("7500.00")
            gl_rows.append(
                make_gl_line(
                    ingest_run_id=gl_run, ingested_at=gl_ts, as_of_date=as_of_date,
                    company_code="CA01", document_id=doc_id, line_item="001",
                    gl_account="120100", security_id="SEC_STALE_GL",
                    debit_credit="S", amount_local_abs=stale_amt, local_ccy="CAD",
                    amount_func_abs=stale_amt, func_ccy="CAD", amount_group_abs=stale_amt,
                    line_description="Stale position still on ledger after corporate action",
                )
            )
            expected_detail.append(
                {
                    "as_of_date": as_of_date,
                    "company_code": "CA01",
                    "security_id": "SEC_STALE_GL",
                    "local_currency": "CAD",
                    "functional_currency": "CAD",
                    "group_currency": GROUP_CCY,
                    "gl_amount_local": str(stale_amt),
                    "holdings_amount_local": "0.00",
                    "diff_local": str(stale_amt),
                    "gl_amount_functional": str(stale_amt),
                    "holdings_amount_functional": "0.00",
                    "diff_functional": str(stale_amt),
                    "gl_amount_group": str(stale_amt),
                    "holdings_amount_group": "0.00",
                    "diff_group": str(stale_amt),
                    "expected_status": "MISSING_IN_HOLDINGS",
                    "scenario_note": "MISSING_IN_HOLDINGS",
                }
            )

        # 4) Out-of-scope GL expense entry (MUST be filtered out via gl_account_mapping)
        doc_id = f"DOC{doc_counter}"
        doc_counter += 1
        fee_usd = Decimal("4200.00")
        fee_cad = convert(fee_usd, "USD", GROUP_CCY, as_of_date)
        gl_rows.append(
            make_gl_line(
                ingest_run_id=gl_run, ingested_at=gl_ts, as_of_date=as_of_date,
                company_code="US01", document_id=doc_id, line_item="001",
                gl_account="610010", security_id="NA_EXPENSE",
                debit_credit="S", amount_local_abs=fee_usd, local_ccy="USD",
                amount_func_abs=fee_usd, func_ccy="USD", amount_group_abs=fee_cad,
                line_description="Monthly management fee accrual (out of scope)",
            )
        )

        # 5) Intentionally unmapped GL account (129999) on Day 5
        if as_of_date == "2026-12-18":
            doc_id = f"DOC{doc_counter}"
            doc_counter += 1
            susp_eur = Decimal("999.00")
            susp_cad = convert(susp_eur, "EUR", GROUP_CCY, as_of_date)
            gl_rows.append(
                make_gl_line(
                    ingest_run_id=gl_run, ingested_at=gl_ts, as_of_date=as_of_date,
                    company_code="EU01", document_id=doc_id, line_item="001",
                    gl_account="129999", security_id="SEC_UNMAPPED",
                    debit_credit="S", amount_local_abs=susp_eur, local_ccy="EUR",
                    amount_func_abs=susp_eur, func_ccy="EUR", amount_group_abs=susp_cad,
                    line_description="Unmapped suspense asset account - should be flagged!",
                )
            )
            # Treat unmapped accounts as in-scope (MISSING_IN_HOLDINGS) if left-joined cleanly
            expected_detail.append(
                {
                    "as_of_date": as_of_date,
                    "company_code": "EU01",
                    "security_id": "SEC_UNMAPPED",
                    "local_currency": "EUR",
                    "functional_currency": "EUR",
                    "group_currency": GROUP_CCY,
                    "gl_amount_local": str(susp_eur),
                    "holdings_amount_local": "0.00",
                    "diff_local": str(susp_eur),
                    "gl_amount_functional": str(susp_eur),
                    "holdings_amount_functional": "0.00",
                    "diff_functional": str(susp_eur),
                    "gl_amount_group": str(susp_cad),
                    "holdings_amount_group": "0.00",
                    "diff_group": str(susp_cad),
                    "expected_status": "MISSING_IN_HOLDINGS",
                    "scenario_note": "UNMAPPED_GL_ACCOUNT",
                }
            )

    # 6) Build NiFi-style ingest_batch_log control totals (raw counts & sums per ingest_run_id)
    batch_stats: dict[tuple[str, str, str, str], dict] = {}

    def record_batch(rows: list[dict], amount_l_key: str, amount_g_key: str) -> None:
        for r in rows:
            bkey = (r["ingest_run_id"], r["source_system"], r["as_of_date"], r["ingested_at"])
            if bkey not in batch_stats:
                batch_stats[bkey] = {"count": 0, "sum_l": Decimal("0.00"), "sum_g": Decimal("0.00")}
            batch_stats[bkey]["count"] += 1
            if amount_l_key:
                batch_stats[bkey]["sum_l"] += Decimal(r[amount_l_key])
            if amount_g_key:
                batch_stats[bkey]["sum_g"] += Decimal(r[amount_g_key])

    record_batch(gl_rows, "amount_local", "amount_group")
    record_batch(holding_rows, "amount_local", "amount_group")
    record_batch(fx_rows, "", "")

    batch_log_rows = [
        {
            "ingest_run_id": run_id,
            "source_system": src,
            "as_of_date": dt,
            "ingested_at": ts,
            "expected_row_count": stats["count"],
            "expected_sum_amount_local": str(q2(stats["sum_l"])),
            "expected_sum_amount_group": str(q2(stats["sum_g"])),
            "load_status": "SUCCEEDED",
        }
        for (run_id, src, dt, ts), stats in sorted(batch_stats.items())
    ]

    # 7) Build expected summary by (as_of_date, expected_status)
    summary_counts: dict[tuple[str, str], int] = defaultdict(int)
    for row in expected_detail:
        summary_counts[(row["as_of_date"], row["expected_status"])] += 1
    expected_summary = [
        {"as_of_date": dt, "expected_status": st, "expected_row_count": cnt}
        for (dt, st), cnt in sorted(summary_counts.items())
    ]

    # Write all CSVs
    write_csv(SEEDS_DIR / "company_code_ref.csv", COMPANIES, list(COMPANIES[0].keys()))
    write_csv(SEEDS_DIR / "gl_account_mapping.csv", GL_MAPPING, list(GL_MAPPING[0].keys()))
    write_csv(SEEDS_DIR / "fx_rates.csv", fx_rows, list(fx_rows[0].keys()))
    write_csv(SEEDS_DIR / "sap_gl_journal_lines.csv", gl_rows, list(gl_rows[0].keys()))
    write_csv(SEEDS_DIR / "holdings_positions.csv", holding_rows, list(holding_rows[0].keys()))
    write_csv(SEEDS_DIR / "ingest_batch_log.csv", batch_log_rows, list(batch_log_rows[0].keys()))

    write_csv(ANSWER_DIR / "expected_recon_detail.csv", expected_detail, list(expected_detail[0].keys()))
    write_csv(ANSWER_DIR / "expected_recon_summary.csv", expected_summary, list(expected_summary[0].keys()))

    print(f"Wrote seeds to: {SEEDS_DIR}")
    print(f"  company_code_ref.csv:     {len(COMPANIES)} rows")
    print(f"  gl_account_mapping.csv:   {len(GL_MAPPING)} rows")
    print(f"  fx_rates.csv:             {len(fx_rows)} rows (missing JPY on 2026-12-16)")
    print(f"  sap_gl_journal_lines.csv: {len(gl_rows)} rows (includes duplicates, restated _002, out-of-scope, unmapped)")
    print(f"  holdings_positions.csv:   {len(holding_rows)} rows (includes restated _002)")
    print(f"  ingest_batch_log.csv:     {len(batch_log_rows)} batches")
    print(f"Wrote answer key to: {ANSWER_DIR}")
    print("\nExpected daily status counts (don't peek too early!):")
    for row in expected_summary:
        print(f"  {row['as_of_date']}  {row['expected_status']:<20} {row['expected_row_count']}")


if __name__ == "__main__":
    main()
