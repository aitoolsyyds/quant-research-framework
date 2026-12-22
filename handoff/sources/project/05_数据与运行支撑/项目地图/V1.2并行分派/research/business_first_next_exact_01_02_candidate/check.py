"""Join NVDA's original research card to exact local market receipts and 02 admission."""
import csv
from contextlib import closing
from datetime import date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory


HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
LANES = RESEARCH.parent
PROJECT = LANES.parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
OPP = PORTAL / "local/opportunities.sqlite3"
QUOTES = PORTAL / "local/data_support/quote_batches.sqlite3"
SCORE = LANES / "selection/selection.py"
WAVE8 = RESEARCH / "wave8"
ORIGINAL = WAVE8 / "temporary_intake.json"
CASE = "nvda-short_term"
PERMANENT = "SHARADAR:196754"
CUT = "2026-11-17T21:21:00Z"
SESSION = date(2026, 11, 18)
KIBOT = PROJECT / "因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30"
MANIFEST = KIBOT / "price_manifest.jsonl"
LAB = PROJECT / "因子研究与量化选股/研究推进_2026-12-01/C_程序规则/score_handoff_v1/export/manifest.json"
sys.path[:0] = [str(PORTAL), str(SCORE.parent)]

from domains.data_support import close_batches
from domains.opportunities import nvda_intake, store
from judgment_target import HISTORICAL_ADMISSIONS
from selection import PRODUCER_SHA


def need(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": digest(path)}


def run(args, cwd, scratch, reason=None):
    proc = subprocess.run([sys.executable, "-B", *map(str, args)], cwd=cwd, text=True, capture_output=True, timeout=30)
    need(proc.returncode == (2 if reason else 0) and not proc.stderr, (proc.returncode, proc.stdout, proc.stderr))
    body = json.loads(proc.stdout)
    need(reason is None or body.get("reason") == reason, body)
    return {"exit": proc.returncode, "body": body, "argv": [
        str(arg).replace(str(scratch), "<private>").replace(str(PROJECT), "<project>") for arg in args]}


def raw_bars():
    modes = ("raw", "split", "full")
    with MANIFEST.open() as handle:
        sources = [json.loads(line) for line in handle if '"symbol": "NVDA"' in line]
    needs = {SESSION, SESSION - timedelta(days=1)}
    fields = ["date", "open", "high", "low", "close", "volume"]
    results = {}
    for mode in modes:
        path = KIBOT / "raw/kibot" / mode / "NVDA.csv"
        row, = [r for r in sources if r["adjustment_mode"] == mode]
        raw = path.read_bytes()
        need(Path(row["path"]) == path and row["status"] == "downloaded" and row["http_status"] == 200
             and row["columns"] == fields and row["bytes"] == len(raw) and row["sha256"] == sha256(raw).hexdigest()
             and row["license_status"] == "vendor_license_internal_use_archive_no_redistribution"
             and row["timestamp_semantics"] == "session_date_America/New_York_not_publication_time"
             and row["research_status"] == "QUARANTINED_PENDING_IDENTITY_ELIGIBILITY_AND_CROSS_MODE_QA",
             "Kibot source boundary or pin changed")
        bars = {}
        for day, *numbers in csv.reader(StringIO(raw.decode("ascii"))):
            session = datetime.strptime(day, "%m/%d/%Y").date()
            if session in needs:
                need(session.isoformat() not in bars, "Duplicate market day")
                bars[session.isoformat()] = dict(zip(fields[1:], numbers, strict=True))
        need(set(bars) == {day.isoformat() for day in needs}, "Missing source sequence")
        results[mode] = {"source": pin(path), "source_archive_received": row["downloaded_at_utc"],
                         "archive_license": row["license_status"], "qualification": row["research_status"],
                         "schema": fields, "daily_values_local_diagnostic": bars}
    need(all(results[mode]["daily_values_local_diagnostic"] == results["raw"]["daily_values_local_diagnostic"]
             for mode in modes), "Mode conflict changes research comparison")
    return results


def portal_and_native02(scratch, original):
    for path in (OPP, QUOTES):
        need(not any(path.with_name(path.name + suffix).exists() for suffix in ("-wal", "-journal")), path)
    o = Path(shutil.copyfile(OPP, scratch / OPP.name))
    quotes = Path(shutil.copyfile(QUOTES, scratch / QUOTES.name))
    previous = digest(o), digest(quotes)
    with closing(store.connect(o, "ro")) as db:
        rows = db.execute("SELECT decision_time, imported_at FROM opportunity_version WHERE key=? ORDER BY decision_time",
                          (CASE,)).fetchall()
    historical, archived = [tuple(row) for row in rows]
    imported = historical[1]
    need(historical[0] == store.iso(CUT) and historical[1] == archived[1] == archived[0], "Original Portal clock moved")
    before = (datetime.fromisoformat(imported) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
    groups = {}
    for name, evidence_at, known_at in (("decision_time", CUT, CUT), ("before_import", CUT, before),
                                        ("first_import_historical", CUT, imported), ("first_import_archive", imported, imported)):
        body = store.read_opportunities(o, scope="historical", as_of=evidence_at, known_as_of=known_at, key=CASE)
        groups[name] = {"evidence_as_of": evidence_at, "known_as_of": known_at, "items": body["items"]}
    need(groups["decision_time"]["items"] == groups["before_import"]["items"] == [], "Leaked historical receipt")
    history, = groups["first_import_historical"]["items"]
    archive, = groups["first_import_archive"]["items"]
    need(history["source_card_id"] == archive["source_card_id"] == original["card"]["card_id"]
         and "NVDA-PRICE_REVIEW" not in history["card"]["evidence_ids"]
         and "NVDA-PRICE_REVIEW" in archive["card"]["evidence_ids"]
         and history["source_capture_at"] == archive["source_capture_at"] == original["snapshot"]["captured_at_utc"],
         ("Portal provenance or archived-only price cutoff changed", history["source_card_id"], archive["source_card_id"],
          original["card"]["card_id"], history["source_capture_at"], archive["source_capture_at"],
          original["snapshot"]["captured_at_utc"], history["card"]["evidence_ids"], archive["card"]["evidence_ids"]))
    cards = {"original_01": original["card"], "portal_historical": history["card"], "portal_archived": archive["card"]}
    refuses = {}
    for name, card in cards.items():
        need(card["decision"] == "insufficient_evidence" and card["execution_eligible"] is False
             and card["order_target"] is None and card["executable_quote_usd"] is None, card["card_id"])
        path = scratch / (name + ".json")
        path.write_text(json.dumps({"card": card}, ensure_ascii=False))
        refuses[name] = run((SCORE, "--judgment-card", path, "--admission-id", "nvda-source-diagnostic-only"),
                            PROJECT, scratch, "ANNOTATION_OR_UNQUALIFIED_CARD")
    reopening = nvda_intake.append(o)
    need(reopening["inserted"] == 0 and reopening["portal_imported_at"] == imported, "Original reimport changed custody")
    close_args = ("-m", "domains.data_support.close_batches", "read-session", "--state", scratch,
                  "--session", SESSION.isoformat(), "--as-of")
    quote_hold = {label: run((*close_args, cut), PORTAL, scratch, "CLOSE_BATCH_NOT_VISIBLE")
                  for label, cut in (("at_historical_close", original["card"]["research_valid_until"]),
                                     ("at_reopened_portal_archive", imported))}
    need((digest(o), digest(quotes)) == previous, "Readback changed either database")
    summary = {label: {"evidence_as_of": entry["evidence_as_of"], "known_as_of": entry["known_as_of"],
                       "card_ids": [i["card"]["card_id"] for i in entry["items"]],
                       "includes_archived_price": any("NVDA-PRICE_REVIEW" in i["card"]["evidence_ids"]
                                                      for i in entry["items"])}
               for label, entry in groups.items()}
    return {"dual_clocks": summary, "same_exact_portal_import": reopening["portal_imported_at"],
            "repeat_inserted": reopening["inserted"], "05_registered_marks": quote_hold, "02_original_denials": refuses}


def main():
    input_files = [MANIFEST, LAB, ORIGINAL, OPP, QUOTES, SCORE, Path(nvda_intake.__file__), close_batches.AUTHORITY]
    initial = [pin(path) for path in input_files]
    original = read(ORIGINAL)
    archived, _, _, _ = nvda_intake.verified_intake()
    need(archived == original and original["card"]["decision_at"] == CUT
         and original["card"]["instrument_id"] == "SEC-CIK:0001045810:COMMON", "Original 01 input moved")
    daily = raw_bars()
    today = daily["raw"]["daily_values_local_diagnostic"][SESSION.isoformat()]
    price = original["price_review"]
    baseline, vendor, reported = map(Decimal, (today["open"], price["yahoo_first_minute_open_usd"],
                                               price["reported_cross"]["reported_opening_price_usd"]))
    need(Decimal(0) < baseline < vendor < reported and Decimal(today["close"]) != Decimal(price["session_close_usd"])
         and all(price["reported_cross"][name] is None for name in ("historical_event_timestamp_utc",
                    "historical_feed_receive_time_utc", "native_exchange_match_number", "historical_display_size")),
         "A source has changed, or now contains a native market witness")
    need(digest(LAB) == PRODUCER_SHA, "Original 02 producer release changed")
    periods = {row["period_id"] for row in read(LAB)["batches"]}
    need(max(periods) == "202512" and "202610" not in periods and not HISTORICAL_ADMISSIONS,
         "Original approved producer/admission scope changed")
    with TemporaryDirectory(prefix="nvda-readback-", dir=HERE) as tmp:
        valves = portal_and_native02(Path(tmp), original)
    need(initial == [pin(path) for path in input_files], "Original sources changed")
    reply = {"status": "HELD_NVDA_ACTUAL_DAILY_COMPARISON_NO_EXECUTABLE_OFFER_OR_02_TARGET",
             "source_pins": initial, "permanent_id": PERMANENT, "source_card_id": original["card"]["card_id"],
             "as_of_01": CUT, "01_research_intake_at": original["snapshot"]["captured_at_utc"],
             "01_native_verified": {"decision": original["card"]["decision"], "as_of": CUT,
                                    "order_target": original["card"]["order_target"]},
             "daily_comparison_only": {"kibot": daily, "yahoo_first_minute_open": str(vendor),
                 "yahoo_first_minute_total_volume": price["yahoo_first_minute_total_volume"],
                 "yahoo_session_close": price["session_close_usd"], "third_party_opening_cross_index_price": str(reported),
                 "yahoo_minus_unadjusted_kibot_usd": str(vendor - baseline),
                 "third_party_minus_unadjusted_kibot_usd": str(reported - baseline),
                 "unadjusted_kibot_day_volume_is_not_order_size": True, "actual_project_quote_receipt_at_decision": None},
             "02_frozen_producer": {"last_frozen_month": max(periods), "prior_month_202610_present": False,
                                    "historical_judgment_admissions": len(HISTORICAL_ADMISSIONS)},
             "native_readback": valves, "new_qualified_cards": 0, "new_02_targets": 0}
    print(json.dumps(reply, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
