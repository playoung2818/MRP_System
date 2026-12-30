from __future__ import annotations

import logging
import os
import subprocess
import sys
from pathlib import Path

import pandas as pd

from mrp_system.contracts import TABLE_CONTRACTS, validate_output_table
from mrp_system.order_staging import stage_cli_orders
from mrp_system.runtime.db_config import get_engine
from mrp_system.runtime.console_logging import configure_cli_logging
from mrp_system.runtime.cli_reports import format_cli_table
from mrp_system.ingest.io_ops import (
    write_final_sales_order_to_gsheet,
    write_to_db,
)
from mrp_system.ingest.sources import (
    default_input_files,
    extract_inputs,
    fetch_pdf_orders_df_from_DB,
    validate_input_tables,
)
from mrp_system.ledger.events import build_events
from mrp_system.ledger.ledger import build_ledger_from_events
from mrp_system.normalize.mrp_normalize import refresh_pod_site
from mrp_system.runtime.config import (
    DB_SCHEMA,
    TBL_INVENTORY,
    TBL_LEDGER,
    TBL_POD,
    TBL_SALES_ORDER,
    TBL_Shipping,
    TBL_STRUCTURED,
)
from mrp_system.runtime.policies import (
    GOOGLE_SHEET_SPREADSHEET,
    GOOGLE_SHEET_WORKSHEET,
)
from mrp_system.transform.inventory import build_wip_lookup, transform_inventory
from mrp_system.transform.pod import enrich_pod_with_shipping_audit, transform_pod
from mrp_system.transform.sales_order import transform_sales_order
from mrp_system.transform.shipping import expand_sap_preinstalled, transform_shipping
from mrp_system.transform.structured import build_structured_df

from mrp_system.ingest.mes import fetch_mes_quantities
from mrp_system.transform.shipment_reconciliation import partial_shipment_report

VIOLATION_REPORT_COLUMNS = ["Date", "Item", "Item_raw", "Projected_NAV", "Name", "QB Num"]
VIOLATION_DIFF_KEY_COLUMNS = ["Date", "Item", "Item_raw", "QB Num"]
# Fixed location, so CLI runs and the web Daily Update page share one snapshot.
REPORT_DIR = Path(__file__).resolve().parents[2] / "reports"
DEFAULT_FILE_WATCHER = r"C:\Users\Admin\Desktop\File_Watcher\file_watcher.py"
VIOLATION_SNAPSHOT_PATH = REPORT_DIR / ".last_violation_report.csv"


def _validate_outputs(
    inv: pd.DataFrame,
    structured: pd.DataFrame,
    pod: pd.DataFrame,
    ship: pd.DataFrame,
    ledger: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    return (
        validate_output_table(inv, TABLE_CONTRACTS[TBL_INVENTORY]),
        validate_output_table(structured, TABLE_CONTRACTS[TBL_STRUCTURED]),
        validate_output_table(pod, TABLE_CONTRACTS[TBL_POD]),
        validate_output_table(ship, TABLE_CONTRACTS[TBL_Shipping]),
        validate_output_table(ledger, TABLE_CONTRACTS[TBL_LEDGER]),
    )


def _prepare_violation_report(violations: pd.DataFrame) -> pd.DataFrame:
    report = violations.reindex(columns=VIOLATION_REPORT_COLUMNS).copy()
    if "Date" in report.columns:
        report["Date"] = pd.to_datetime(report["Date"], errors="coerce").dt.strftime("%Y-%m-%d")
    for col in ("Item", "Item_raw", "Name", "QB Num"):
        if col in report.columns:
            report[col] = report[col].fillna("").astype(str)
    if "Projected_NAV" in report.columns:
        report["Projected_NAV"] = pd.to_numeric(report["Projected_NAV"], errors="coerce")
    return report


def _print_violation_overview(current: pd.DataFrame) -> None:
    earliest = current["Date"].dropna().min()
    worst = current["Projected_NAV"].min()
    print('\nINVENTORY VIOLATIONS:')
    print(format_cli_table(pd.DataFrame([
        ('Violation rows', len(current)),
        ('Affected SOs', current['QB Num'].nunique()),
        ('Affected items', current['Item'].nunique()),
        ('Earliest date', earliest if pd.notna(earliest) else ''),
        ('Worst projected qty', f'{worst:g}' if pd.notna(worst) else ''),
    ], columns=['Metric', 'Value'])))


def _normalize_violation_report(df: pd.DataFrame) -> pd.DataFrame:
    out = df.reindex(columns=VIOLATION_REPORT_COLUMNS).copy()
    out["Date"] = pd.to_datetime(out["Date"], errors="coerce").dt.strftime("%Y-%m-%d")
    for col in ("Item", "Item_raw", "Name", "QB Num"):
        out[col] = out[col].fillna("").astype(str)
    out["Projected_NAV"] = pd.to_numeric(out["Projected_NAV"], errors="coerce")
    return out


def _print_violation_diff(current: pd.DataFrame) -> None:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    current = _normalize_violation_report(current)

    previous = pd.DataFrame(columns=VIOLATION_REPORT_COLUMNS)
    had_previous = VIOLATION_SNAPSHOT_PATH.exists()
    if had_previous:
        try:
            previous = _normalize_violation_report(pd.read_csv(VIOLATION_SNAPSHOT_PATH))
        except Exception:
            previous = pd.DataFrame(columns=VIOLATION_REPORT_COLUMNS)
            had_previous = False

    if not had_previous:
        print('\nVIOLATION CHANGES SINCE LAST RUN:')
        print('No previous snapshot. This run is now the baseline.')
        current.to_csv(VIOLATION_SNAPSHOT_PATH, index=False)
        return

    # Fully sort the MultiIndex before repeated tuple lookups (including duplicates).
    prev_by_key = previous.set_index(VIOLATION_DIFF_KEY_COLUMNS, drop=False).sort_index()
    curr_by_key = current.set_index(VIOLATION_DIFF_KEY_COLUMNS, drop=False).sort_index()
    prev_keys = set(prev_by_key.index)
    curr_keys = set(curr_by_key.index)

    added = curr_by_key.loc[sorted(curr_keys - prev_keys)].reset_index(drop=True) if curr_keys - prev_keys else current.iloc[0:0].copy()
    resolved = prev_by_key.loc[sorted(prev_keys - curr_keys)].reset_index(drop=True) if prev_keys - curr_keys else previous.iloc[0:0].copy()

    changed_rows = []
    for key in sorted(curr_keys & prev_keys):
        prev_row = prev_by_key.loc[key]
        curr_row = curr_by_key.loc[key]
        if isinstance(prev_row, pd.DataFrame):
            prev_row = prev_row.iloc[0]
        if isinstance(curr_row, pd.DataFrame):
            curr_row = curr_row.iloc[0]
        prev_nav = prev_row.get("Projected_NAV")
        curr_nav = curr_row.get("Projected_NAV")
        if pd.isna(prev_nav) and pd.isna(curr_nav):
            continue
        if pd.isna(prev_nav) or pd.isna(curr_nav) or float(prev_nav) != float(curr_nav):
            row = curr_row.to_dict()
            row["Previous_Projected_NAV"] = prev_nav
            row["Current_Projected_NAV"] = curr_nav
            changed_rows.append(row)
    changed = pd.DataFrame(changed_rows)

    print('\nVIOLATION CHANGES SINCE LAST RUN:')
    print(format_cli_table(pd.DataFrame([{
        'Current': len(current), 'Previous': len(previous),
        'New': len(added), 'Resolved': len(resolved), 'Changed': len(changed),
    }])))
    if not added.empty:
        print("\nNew violation rows:")
        print(format_cli_table(added, columns=VIOLATION_REPORT_COLUMNS))
    if not resolved.empty:
        print("\nResolved violation rows:")
        print(format_cli_table(resolved, columns=VIOLATION_REPORT_COLUMNS))
    if not changed.empty:
        changed_cols = VIOLATION_DIFF_KEY_COLUMNS + ["Previous_Projected_NAV", "Current_Projected_NAV", "Name"]
        print("\nChanged projected qty rows:")
        print(format_cli_table(changed.reindex(columns=changed_cols)))

    current.to_csv(VIOLATION_SNAPSHOT_PATH, index=False)


def _refresh_pdf_orders() -> None:
    watcher = Path(os.getenv("FILE_WATCHER_SCRIPT") or DEFAULT_FILE_WATCHER)
    if not watcher.is_file():
        logging.warning("PDF scan skipped: %s not found (set FILE_WATCHER_SCRIPT). "
                        "PDF item order uses the current pdf_file_log.", watcher)
        return
    logging.info("Refreshing PDF ordering data with %s --only-pdf", watcher)
    try:
        subprocess.run(
            [os.getenv("FILE_WATCHER_PYTHON") or sys.executable, str(watcher), "--only-pdf"],
            cwd=watcher.parent,
            check=True,
            capture_output=True,
            text=True,
            errors="replace",
        )
    except subprocess.CalledProcessError as exc:
        logging.error("PDF scan failed (exit %s).\n%s\n%s",
                      exc.returncode, exc.stdout or "", exc.stderr or "")
        raise
    logging.info("PDF scan completed.")


def main(files: dict | None = None) -> None:
    """Run the pipeline. ``files`` overrides input paths (see default_input_files)."""
    files = {**default_input_files(), **(files or {})}
    for label, key in (("Sales order", "sales_order"), ("Inventory", "inventory"),
                       ("POD", "pod"), ("Shipping schedule", "shipping")):
        logging.info("%s input: %s", label, files[key])
    so_raw, inv_raw, ship_raw, pod_raw = extract_inputs(files)
    validate_input_tables(ship_raw, pod_raw)

    refresh_pod_site(pod_raw)

    so_full = transform_sales_order(so_raw)
    mes_quantities = fetch_mes_quantities(so_full['QB Num'].unique())
    shipment_report = partial_shipment_report(so_full, mes_quantities)
    if shipment_report.empty:
        print('Partial shipments: all current open SOs reconciled with MES.')
    else:
        print('\nPARTIALLY SHIPPED SOs:')
        print(format_cli_table(shipment_report))
    _refresh_pdf_orders()
    pdf_orders_df = fetch_pdf_orders_df_from_DB()

    wip_lookup = build_wip_lookup(so_full, mes_quantities)
    inv = transform_inventory(inv_raw, wip_lookup)
    pod = transform_pod(pod_raw)
    ship = transform_shipping(ship_raw)
    pod = enrich_pod_with_shipping_audit(pod, ship)

    structured, final_sales_order = build_structured_df(
        so_full, mes_quantities, inv, pdf_orders_df, pod,
    )

    sap_exp = expand_sap_preinstalled(ship)
    events_all = build_events(structured, sap_exp, pod)
    ledger, violations = build_ledger_from_events(structured, events_all, inv)

    violation_report = _prepare_violation_report(violations)
    _print_violation_overview(violation_report)
    _print_violation_diff(violation_report)

    inv, structured, pod, ship, ledger = _validate_outputs(inv, structured, pod, ship, ledger)

    # Unassigned LT orders are now a read-only web report over structured data.

    # One transaction: readers keep seeing the previous data until all six tables are replaced.
    review_engine = get_engine()
    try:
        with review_engine.begin() as conn:
            for frame, table in ((inv, TBL_INVENTORY), (so_full, TBL_SALES_ORDER), (structured, TBL_STRUCTURED),
                                 (pod, TBL_POD), (ship, TBL_Shipping), (ledger, TBL_LEDGER)):
                write_to_db(frame, schema=DB_SCHEMA, table=table, conn=conn)
                logging.info("Prepared %s: %s rows.", table, len(frame))
        logging.info("Database tables replaced.")
        logging.info("Total %s SOs loaded.", stage_cli_orders(review_engine, final_sales_order))
    finally:
        review_engine.dispose()

    # Google Sheet export temporarily disabled; Planning and MES use the database.
    # Kept here so it can be re-enabled later.
    # if not final_sales_order.empty:
    #     so_for_sheet = final_sales_order.assign(
    #         Lead_Time = pd.to_datetime(final_sales_order["Lead Time"], errors="coerce").dt.date
    #     )
    #     try:
    #         write_final_sales_order_to_gsheet(
    #             so_for_sheet,
    #             spreadsheet_name=GOOGLE_SHEET_SPREADSHEET,
    #             worksheet_name=GOOGLE_SHEET_WORKSHEET,
    #         )
    #     except Exception as exc:
    #         logging.warning("Skipping Open Sales Order export: %s", exc)


if __name__ == "__main__":
    configure_cli_logging()
    logging.info("MRP pipeline online. Beginning data ingestion....")
    main()
    logging.info("Done.")
