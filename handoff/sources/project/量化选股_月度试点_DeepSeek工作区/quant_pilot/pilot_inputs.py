"""Local input adapters for the six-factor Nasdaq monthly pilot.

Reads only the COMPLETE local snapshot through ``real_pilot.DAILY`` and the
pinned fiscal reader. Produces in-memory price/fiscal panels consumed by
``pipeline.rank_month``. No network access, no values are persisted here.

Clock policy
------------
The archive gives each daily bar an availability of the *next exchange
session close* (``handoff/现有归档行情时钟独立复核.json``: late for all 60
months against the original month-end-close-plus-4h deadline). The primary
route therefore stays unresolved for this source. ``delayed=True`` builds the
documented diagnostic: every bar is treated as known at its own session close
(no session-close-plus-4h delivery model), run under a separate run ID.
"""

from datetime import date, datetime, time
import math
from pathlib import Path

from . import pilot_core as core
from . import real_pilot

# Same field-issue bits real_pilot.get_prices treats as unusable.
PRICE_MASK = sum(1 << bit for bit in (1, 2, 3, 5, 7, 8, 9))
CENSUS_CATEGORIES = ("Domestic Common Stock", "Domestic Common Stock Primary Class")
FIELDS = {"assets": "assets", "gp": "gross_profit", "revenue": "revenue", "cor": "cost", "ncfo": "ocf"}


def store_manifest():
    import json
    manifest = json.loads((real_pilot.DAILY / "store" / "manifest.json").read_text())
    if (manifest.get("status"), manifest.get("scope"), manifest.get("data_complete"), manifest.get("bucket_count")) \
            != ("COMPLETE", "ALL_SOURCE_ROWS", True, 64):
        raise ValueError("bound daily store is not the COMPLETE all-source snapshot")
    return manifest


_CALENDAR = None


def calendar(proxy_export: bool = True):
    global _CALENDAR
    if _CALENDAR is not None:
        return _CALENDAR
    _CALENDAR = _calendar(proxy_export)
    return _CALENDAR


def _calendar(proxy_export: bool = False):
    """Trading calendar; returns {session: (open, close)} in UTC.

    ``proxy_export=True`` optionally uses the local research proxy export for
    alternative delivery timestamps. It is never required for the diagnostic.
    """
    import csv
    import gzip
    import json
    config = json.loads((real_pilot.DATA / "Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/"
                         "batch_interface_v2_1.json").read_text())
    with gzip.open(config["calendar"]["path"], "rt", encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    out = {}
    for row in rows:
        d = date.fromisoformat(row["session_date"])
        out[d] = (_iso_clock(row["open"]), _iso_clock(row["close"]))
    return out


def _iso_clock(text):
    text = text.strip()
    if not text:
        raise ValueError("calendar row lacks a session time")
    parsed = datetime.fromisoformat(text.replace(" ", "T"))
    if parsed.tzinfo is None:
        raise ValueError("calendar time lacks UTC offset")
    return parsed


def census(months, include_current_common=True):
    """Eligible Nasdaq domestic-common seats per score month (native IDs)."""
    import pyarrow.parquet as pq
    source = real_pilot.DATA / "Sharadar研究适用性审查_2026-12-01/review_batch_v2/derived/monthly_eligibility_native.parquet"
    cols = ["score_month", "security_id", "permaticker", "ticker_canonical", "exchange_reconstructed",
            "category_snapshot", "eligible", "eligibility_unknown", "life_start_date",
            "month_end_date", "last_month_session", "eligibility_asof_utc", "has_exact_month_end_price"]
    table = pq.read_table(source, columns=cols, filters=[("score_month", "in", list(months))]).to_pandas()
    good = ((table.exchange_reconstructed == "NASDAQ")
            & table.category_snapshot.isin(CENSUS_CATEGORIES)
            & (table.eligible == True) & (~table.eligibility_unknown.fillna(False)))
    table = table[good]
    out = {}
    for month, block in table.groupby("score_month"):
        members = {}
        for row in block.itertuples():
            members[row.permaticker] = (row.security_id, row.ticker_canonical,
                                        date.fromisoformat(row.life_start_date))
        out[int(month)] = members
    return out


def fiscal_reader():
    """The pinned native fiscal reader from the owning project."""
    import importlib.util
    folder = (real_pilot.STAGE / "阶段5顺序数据验收/D_财报持仓/reader_increment_v1")
    spec = importlib.util.spec_from_file_location("_pilot_native_financial_reader", folder / "reader.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.NativeFinancialReader()


_STORE = None


def daily_store():
    """The COMPLETE local store directory (verified manifest), resolved via real_pilot."""
    global _STORE
    if _STORE is None:
        store_manifest()
        _STORE = real_pilot.DAILY / "store"
    return _STORE


def projection(security_index_path=None):
    """permaticker -> current ticker from the store's own security index."""
    import csv
    path = Path(security_index_path) if security_index_path else daily_store() / "security_index.csv"
    with path.open(newline="", encoding="utf-8") as stream:
        return {int(row["permaticker"]): row["ticker"] for row in csv.DictReader(stream)}


def read_projection_rows(tickers, start, end):
    """All rows for the given tickers in one filtered parquet pass.

    This is the same evidence used to build the store (exact same-source ticker,
    no aliasing). Each requested ticker is validated to map back to exactly one
    permaticker, so native identity is preserved per security.
    """
    import pandas as pd
    import json
    source = Path(store_manifest()["source"]["path"])
    columns = ["ticker", "date", "open", "high", "low", "close", "volume", "closeadj", "closeunadj", "lastupdated"]
    frame = pd.read_parquet(source, columns=columns,
                            filters=[("ticker", "in", list(tickers)),
                                     ("date", ">=", start.isoformat()),
                                     ("date", "<=", end.isoformat())])
    if frame.empty:
        return frame
    inv = {}
    for pid, ticker in projection().items():
        inv.setdefault(ticker, []).append(pid)
    if any(len(inv.get(t, [])) != 1 for t in set(frame["ticker"])):
        raise ValueError("a requested ticker does not map to exactly one native ID")
    frame = frame.copy()
    frame["permaticker"] = frame["ticker"].map({t: v[0] for t, v in inv.items()})
    frame["date"] = pd.to_datetime(frame["date"]).dt.date
    return frame


def read_prices(securities, start, end, signal_at):
    """Per-security price rows from the COMPLETE store via the owning adapter.

    ``signal_at`` is passed to the owning reader exactly as ``real_pilot.py``
    does, so each row's ``available_by_signal`` is the archive-timing flag.
    """
    import importlib.util
    import pandas as pd
    spec = importlib.util.spec_from_file_location("_pilot_daily_store", real_pilot.DAILY / "daily_store.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    store = real_pilot.DAILY / "store"
    frames = []
    for pid in securities:
        try:
            frame = module.read_security(store, str(pid), start=start, end=end, signal_at=signal_at,
                                         columns=["high", "low", "close", "closeadj", "volume"])
        except (FileNotFoundError, ValueError):
            continue
        frames.append(frame)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def price_state(row):
    """Normalized market row; strictly positive finite split prices required.

    ``available_at`` is left exactly as the archive states it (next exchange
    session close). Nothing here rewrites timestamps.
    """
    vals = (row.close, row.high, row.low, row.closeadj)
    if any(v is None or not math.isfinite(float(v)) or float(v) <= 0 for v in vals):
        return None, "NONPOSITIVE_OR_NONFINITE"
    volume = getattr(row, "volume", None)
    usable_volume = volume is not None and math.isfinite(float(volume)) and float(volume) > 0
    available = getattr(row, "available_at", None)
    return {
        "status": "VALID",
        "available_at": available,
        "split_close": float(row.close),
        "split_high": float(row.high),
        "split_low": float(row.low),
        "return_index": float(row.closeadj),
        "dollar_volume": float(row.close) * float(volume) if usable_volume else None,
    }, None


def market_panel(frame, delivery_index=None):
    """{permaticker: {date: row}} with archive ``available_at`` preserved.

    ``delivery_index`` maps a session date to the close of the first exchange
    session strictly after it. It only *derives* the archive availability for
    rows read from the projection; the rule is the archive's own model.
    """
    panel = {}
    for row in frame.itertuples():
        item, _reason = price_state(row)
        if item is None:
            continue
        if delivery_index is not None and item["available_at"] is None:
            item["available_at"] = delivery_index.get(row.date)
        panel.setdefault(int(row.permaticker), {})[row.date] = item
    return panel


def delivery_index(sessions, calendar):
    """date -> close of the FIRST exchange session strictly after it."""
    out = {}
    for current, following in zip(sessions, sessions[1:]):
        out[current] = calendar[following][1]
    return out


def reports_for(reader, members, cutoff):
    """Fiscal report lists per native ID, queried at the EXACT monthly run cutoff.

    ``members`` maps native permaticker -> (security_id, ticker, listed_from).
    ``cutoff`` must be the run's decision clock: the reader selects the newest
    vintage and the top ``history_count`` fiscal periods *before* returning, so
    a later clock would silently surface vintages the cutoff could not see.
    """
    decision = cutoff.isoformat()
    requests = []
    for pid, (sid, ticker, _listed) in members.items():
        requests.append({"request_id": f"{sid}:ARY", "security_id": sid, "dimension": "ARY",
                         "decision_at": decision, "fields": list(FIELDS), "history_count": 3,
                         "expected_ticker": ticker, "expected_currency": "USD"})
        requests.append({"request_id": f"{sid}:ARQ", "security_id": sid, "dimension": "ARQ",
                         "decision_at": decision, "fields": list(FIELDS), "history_count": 9,
                         "expected_ticker": ticker, "expected_currency": "USD"})
    result = reader.read(requests)
    out = {sid: [] for sid in members.values() and [v[0] for v in members.values()]}
    status = {}
    for block in result["results"]:
        sid, dim = block["security_id"], block["dimension"]
        status[block["request_id"]] = {"status": block["status"], "history": block.get("history_status")}
        periods = {}
        for fact in block["records"]:
            key = (fact["reportperiod"], fact["fiscalperiod"])
            periods.setdefault(key, {})[fact["field"]] = fact
        for (end, period), facts in periods.items():
            if set(facts) != FIELDS.keys():
                continue
            available = max(_clock(f["available_at"]) for f in facts.values())
            if available > cutoff:
                continue  # cannot be visible at this clock
            year, quarter = period.split("-")
            state = "VALID" if all(f["status"] in ("valid_native_fact", "missing_source") for f in facts.values()) else "UNKNOWN"
            entry = {"dimension": dim, "period_end": date.fromisoformat(end), "fiscal_year": int(year),
                     "fiscal_quarter": 0 if dim == "ARY" else int(quarter[-1]), "status": state,
                     "available_at": available}
            for source_field, name in FIELDS.items():
                fact = facts[source_field]
                if fact["status"] != "valid_native_fact":
                    entry[name] = None
                    continue
                try:
                    entry[name] = float(fact["value"])
                except (TypeError, ValueError):
                    entry[name] = None
                    entry["status"] = "UNKNOWN"
            out[sid].append(entry)
    return out, status


def _clock(value):
    if isinstance(value, datetime):
        return value
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00").replace(" ", "T"))
    if parsed.tzinfo is None:
        raise ValueError("fiscal availability lacks a clock")
    return parsed
