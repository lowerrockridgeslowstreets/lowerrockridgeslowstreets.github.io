"""Shared Telraam tooling for this repo.

Sections:
  • ``get_telraam_data_dir`` — resolve ``telram_data`` without hard-coded paths
    (``TELRAAM_DATA_DIR`` env or gitignored ``local_config.json``).
  • Hourly API helpers — Telraam POST (per-hour), CSV row dicts, local naive timestamps.

Pull scripts import from here only (single dependency module).
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import requests
from zoneinfo import ZoneInfo

# --- Data directory -----------------------------------------------------------

_CONFIG_FILENAME = "local_config.json"
_EXAMPLE_FILENAME = "local_config.example.json"


def get_telraam_data_dir() -> Path:
    """Absolute path to folder containing ``API_Data/`` and ADT ``*.xlsx`` files."""
    env = os.environ.get("TELRAAM_DATA_DIR", "").strip()
    if env:
        return Path(env).expanduser().resolve()

    base = Path(__file__).resolve().parent
    cfg = base / _CONFIG_FILENAME
    if cfg.is_file():
        try:
            data = json.loads(cfg.read_text(encoding="utf-8"))
        except json.JSONDecodeError as e:
            raise SystemExit(f"Invalid JSON in {cfg}: {e}") from e
        p = (data.get("data_dir") or data.get("telraam_data_dir") or "").strip()
        if p:
            return Path(p).expanduser().resolve()

    ex = base / _EXAMPLE_FILENAME
    hint = f"Copy {ex.name} to {_CONFIG_FILENAME}" if ex.is_file() else f"Create {_CONFIG_FILENAME}"
    raise SystemExit(
        "Telraam data directory is not configured.\n"
        "  Set environment variable TELRAAM_DATA_DIR to the absolute path of your "
        "telram_data folder, or\n"
        f"  {hint} with a JSON object: {{\"data_dir\": \"/absolute/path/to/telram_data\"}}\n"
        f"  (see {_EXAMPLE_FILENAME} in telraam_code/)."
    )


# --- Hourly API → CSV row -------------------------------------------------------

def api_hour_local_naive(row: dict) -> datetime:
    """Segment-local wall time as naive datetime (matches Excel exports)."""
    tzname = row.get("timezone") or "UTC"
    raw = row.get("date") or ""
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    local = dt.astimezone(ZoneInfo(tzname))
    return local.replace(tzinfo=None)


def _f(row: dict, key: str) -> float:
    try:
        v = row.get(key)
        if v is None or v == "":
            return 0.0
        return float(v)
    except (TypeError, ValueError):
        return 0.0


HOURLY_FIELDNAMES = [
    "installation_id",
    "street",
    "city",
    "datetime_local",
    "pedestrian",
    "bike",
    "car",
    "heavy",
    "night",
    "uptime",
    "v85",
    "car_speed_hist_0to70plus",
    "car_speed_hist_0to120plus",
]


def csv_dict_from_api_hour(
    row: dict,
    installation_id: int | str,
    street: str,
    city: str,
) -> dict[str, Any]:
    dt = api_hour_local_naive(row)
    h70 = row.get("car_speed_hist_0to70plus")
    h120 = row.get("car_speed_hist_0to120plus")
    return {
        "installation_id": installation_id,
        "street": street,
        "city": city,
        "datetime_local": dt.strftime("%Y-%m-%d %H:%M:%S"),
        "pedestrian": _f(row, "pedestrian"),
        "bike": _f(row, "bike"),
        "car": _f(row, "car"),
        "heavy": _f(row, "heavy"),
        "night": _f(row, "night"),
        "uptime": _f(row, "uptime"),
        "v85": row.get("v85") if row.get("v85") not in (None, "") else "",
        "car_speed_hist_0to70plus": json.dumps(h70) if isinstance(h70, list) else "",
        "car_speed_hist_0to120plus": json.dumps(h120) if isinstance(h120, list) else "",
    }


def fetch_hourly_report(
    api_url: str,
    sensor_id: str,
    range_start: datetime,
    range_end_excl: datetime,
    api_key: str,
    timeout: int = 120,
) -> list:
    """POST Telraam traffic report (per-hour) with simple 429 backoff."""
    headers = {"X-Api-Key": api_key, "Content-Type": "application/json"}
    payload = {
        "id": sensor_id,
        "level": "segments",
        "format": "per-hour",
        "time_start": range_start.strftime("%Y-%m-%d %H:%M:%SZ"),
        "time_end": range_end_excl.strftime("%Y-%m-%d %H:%M:%SZ"),
    }
    last_err: Exception | None = None
    for attempt in range(6):
        resp = requests.post(api_url, json=payload, headers=headers, timeout=timeout)
        if resp.status_code == 429:
            time.sleep(2.0 + attempt * 2.5)
            continue
        try:
            resp.raise_for_status()
            return resp.json().get("report", [])
        except Exception as e:
            last_err = e
            time.sleep(1.5 + attempt)
    if last_err:
        raise last_err
    raise RuntimeError("fetch_hourly_report failed")
