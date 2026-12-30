import os
from pathlib import Path


# Linux: no OneDrive env var; fall back so the website can start without the files.
ONEDRIVE = Path(os.getenv("OneDrive") or (Path.home() / "OneDrive - neousys-tech"))
BASE = ONEDRIVE / "Share NTA Warehouse" / "Daily Update"


# Update Date in here
DAILY_DATE = "12_17_2026"

SALES_ORDER_FILE = BASE / f"Open Sales Order_{DAILY_DATE}.CSV"
WAREHOUSE_INV_FILE = BASE / f"WH01S_{DAILY_DATE}.CSV"
POD_FILE = BASE / f"POD_{DAILY_DATE}.CSV"

SHIPPING_SCHEDULE_FILE = max(
    BASE.glob("NTA_Shipping schedule_*.xlsx"), default=None
)

GOOGLE_SHEETS_CRED_PATH = os.getenv("GOOGLE_SHEETS_CRED_PATH")
