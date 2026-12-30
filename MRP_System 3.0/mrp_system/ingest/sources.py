from __future__ import annotations

import json

import pandas as pd

from mrp_system.runtime.config import POD_FILE, SALES_ORDER_FILE, SHIPPING_SCHEDULE_FILE, WAREHOUSE_INV_FILE
from mrp_system.runtime.db_config import get_engine
from mrp_system.transform.sales_order import normalize_wo_number
from mrp_system.normalize.inventory_rows import exclude_inventory_summary_rows

from ._helpers import read_excel_safe


def default_input_files() -> dict:
    """The CLI's configured Daily Update files (runtime/paths.py)."""
    return {"sales_order": SALES_ORDER_FILE, "inventory": WAREHOUSE_INV_FILE,
            "shipping": SHIPPING_SCHEDULE_FILE, "pod": POD_FILE}


def extract_inputs(files: dict | None = None):
    """Read the four inputs. ``files`` overrides paths (keys as in default_input_files)."""
    files = {**default_input_files(), **(files or {})}
    df_sales_order = pd.read_csv(
        str(files["sales_order"]), encoding="ISO-8859-1", engine="python", dtype={"P. O. #": "string"}
    )
    inventory_df = exclude_inventory_summary_rows(
        pd.read_csv(str(files["inventory"]), encoding="cp1252")
    )
    df_shipping_schedule = read_excel_safe(files["shipping"])
    df_pod = pd.read_csv(str(files["pod"]), encoding="ISO-8859-1", engine="python")
    return df_sales_order, inventory_df, df_shipping_schedule, df_pod


def validate_input_tables(df_shipping_schedule: pd.DataFrame, df_pod: pd.DataFrame) -> None:
    missing: list[str] = []
    if "Model Name" not in df_shipping_schedule.columns:
        missing.append("shipping table missing required column: 'Model Name'")
    if "Inventory Site" not in df_pod.columns:
        missing.append("POD table missing required column: 'Inventory Site'")
    if missing:
        raise ValueError("; ".join(missing))


def fetch_pdf_orders_df_from_DB() -> pd.DataFrame:
    eng = get_engine()
    rows = pd.read_sql("SELECT order_id, extracted_data FROM public.pdf_file_log", eng)

    def rows_from_json(extracted_data, order_id=""):
        if isinstance(extracted_data, str):
            try:
                extracted_data = json.loads(extracted_data)
            except Exception:
                extracted_data = {}
        data = extracted_data or {}
        wo = normalize_wo_number(data.get("wo", order_id))
        items = data.get("items") or []
        if not items:
            return [{"WO": wo, "Product Number": ""}]
        out = []
        for it in items:
            pn = it.get("product_number") or it.get("part_number") or it.get("product") or it.get("part") or ""
            out.append({"WO": wo, "Product Number": pn})
        return out

    all_rows = []
    for _, r in rows.iterrows():
        all_rows.extend(rows_from_json(r.get("extracted_data"), r.get("order_id")))
    return pd.DataFrame(all_rows, columns=["WO", "Product Number"])


__all__ = [
    "default_input_files",
    "extract_inputs",
    "fetch_pdf_orders_df_from_DB",
    "read_excel_safe",
    "validate_input_tables",
]
