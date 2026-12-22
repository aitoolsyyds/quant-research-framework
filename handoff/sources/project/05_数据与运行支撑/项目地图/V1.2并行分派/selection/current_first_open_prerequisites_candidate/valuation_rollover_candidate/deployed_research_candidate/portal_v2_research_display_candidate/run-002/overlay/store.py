"""Import verified 01 cards and read them on two independent time axes."""
from contextlib import closing
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import sqlite3
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[3]
RESEARCH = PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派/research"
P1_01 = PROJECT / "01_投资目标与研究/V1.2判断卡制作"
REAL_RESULT_SHA = "0364fe9c0658080e4408abcf54075a41ce5576ef6c9aec61859034f3a6ef5f80"
P1_RECEIPT_SHA = "29156b78e5cb485371eb247c3721a5d343a4ddd2fa5be42e0ad1302883405621"
sys.path.insert(0, str(RESEARCH))
from real_handoff import digest, p1, judge as judge_real, publish as publish_real

REPLAY_SCOPE = "research_replay"
STOCK_RESEARCH_SCOPES = {"current", REPLAY_SCOPE}
SCOPES = {"historical", "synthetic"} | STOCK_RESEARCH_SCOPES
CURRENT_PREFIX = "xnas-current-"
REPLAY_PREFIX = "xnas-replay-v2-"
NEW_YORK = ZoneInfo("America/New_York")
SCHEMA = """
CREATE TABLE IF NOT EXISTS opportunity_version (
    card_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL CHECK(scope IN ('historical','synthetic')),
    key TEXT NOT NULL,
    decision_time TEXT NOT NULL,
    imported_at TEXT NOT NULL,
    model_fingerprint TEXT NOT NULL,
    body TEXT NOT NULL,
    UNIQUE(scope, key, decision_time)
);
CREATE INDEX IF NOT EXISTS idx_opportunity_scope_recorded
ON opportunity_version(scope, imported_at, key, decision_time);
"""


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path, expected=None):
    raw = path.read_bytes()
    require(expected is None or sha256(raw).hexdigest() == expected, "SOURCE_FILE_HASH_MISMATCH")
    return json.loads(raw)


def iso(value):
    require(isinstance(value, str) and re.fullmatch(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?Z", value),
        "UTC_TIMESTAMP_REQUIRED")
    return datetime.fromisoformat(value).isoformat(timespec="microseconds").replace("+00:00", "Z")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def connect(path, mode):
    db = sqlite3.connect(path.resolve().as_uri() + f"?mode={mode}", uri=True, timeout=10)
    db.row_factory = sqlite3.Row
    return db


def manifest_real():
    result = read(RESEARCH / "RESULT.json", REAL_RESULT_SHA)
    return {item["path"]: item["sha256"] for item in result["deliverables"]}


def intake_real():
    available = manifest_real()

    def pinned(name):
        path = RESEARCH / "run" / name
        return read(path, available[str(path.relative_to(PROJECT))])

    samples = (
        ("value_initial", "initial", None),
        ("value_withdraw", "preliminary", "value_initial"),
        ("value_revised", "number_revision", "value_withdraw"),
        ("short_preliminary", "preliminary", None),
        ("short_final", "final", "short_preliminary"),
    )
    packet = pinned("input.json")
    previous = {}
    for name, designation, prior in samples:
        source_name = "01_" + name + ".json"
        snapshot_name = "05_" + designation + ".json"
        envelope, snapshot = pinned(source_name), pinned(snapshot_name)
        card = envelope["card"]
        expected = publish_real(packet, packet["input_sha256"], snapshot["as_of"], snapshot["usage"])
        require(snapshot == expected, "05_REAL_SNAPSHOT_REPRODUCTION_MISMATCH")
        older = previous.get(prior)
        rebuilt = judge_real(snapshot, card["snapshot_sha256"], card["path"],
                             older, older["card_id"] if older else None)
        require(envelope == rebuilt, "01_REAL_CARD_REPRODUCTION_MISMATCH")
        require(card["execution_eligible"] is False and card["buy_price_cap"] is None,
                "01_HISTORICAL_OUTPUT_IS_NOT_TRADE_INPUT")
        previous[name] = card
        yield {
            "scope": "historical", "key": "macys-" + card["path"], "title": "Macy’s",
            "symbol": card["symbol"], "card": card, "change": envelope["change"],
            "evidence": list(snapshot["evidence"].values()), "evidence_mode": snapshot["usage"],
            "source_capture_at": packet["captured_at"], "source_capture_kind": "local_source_bundle_capture",
            "source_artifact": str((RESEARCH / "run" / source_name).relative_to(PROJECT)),
            "snapshot_artifact": str((RESEARCH / "run" / snapshot_name).relative_to(PROJECT)),
        }


def intake_synthetic():
    path = P1_01 / "local_receipt.json"
    package = read(path, P1_RECEIPT_SHA)
    spec = spec_from_file_location("synthetic_judgment", P1_01 / "research_handoff.py")
    adapter = module_from_spec(spec)
    spec.loader.exec_module(adapter)
    for key in ("initial_card", "revised_card", "short_term_card"):
        envelope = package[key]
        card = envelope["card"]
        snapshot = adapter.publish(card["decision_at"], package["manifest_sha256"])
        previous = package["initial_card"]["card"] if key == "revised_card" else None
        rebuilt = adapter.judge(snapshot, card["snapshot_sha256"], instrument=card["instrument_id"],
                                path=card["path"], previous=previous)
        require(envelope == rebuilt, "01_SYNTHETIC_CARD_REPRODUCTION_MISMATCH")
        yield {
            "scope": "synthetic", "key": "p1-" + card["path"], "title": "P1 合成样例",
            "symbol": card["instrument_id"], "card": card, "change": envelope["change"],
            "evidence": snapshot["evidence"], "evidence_mode": "fixture_clock",
            "source_capture_at": None, "source_capture_kind": "synthetic_fixture",
            "source_artifact": str(path.relative_to(PROJECT)), "snapshot_artifact": None,
        }


def load_demo(path):
    records = [*intake_real(), *intake_synthetic()]
    inserted = 0
    with closing(connect(path, "rwc")) as db, db:
        db.executescript(SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        imported = now()
        for record in records:
            card = record["card"]
            signature = digest(record)
            raw = json.dumps(record, ensure_ascii=False, sort_keys=True)
            previous = db.execute(
                "SELECT body,model_fingerprint FROM opportunity_version WHERE card_id=?",
                (card["card_id"],),
            ).fetchone()
            if previous:
                require(previous["body"] == raw and previous["model_fingerprint"] == signature,
                        "EXISTING_OPPORTUNITY_INTEGRITY_MISMATCH")
                continue
            change = record["change"]
            if change:
                prior = db.execute(
                    """SELECT scope,key,decision_time FROM opportunity_version WHERE card_id=?""",
                    (change["supersedes"],),
                ).fetchone()
                require(prior and prior["scope"] == record["scope"] and prior["key"] == record["key"]
                        and prior["decision_time"] < iso(card["decision_at"])
                        and iso(change["effective_at"]) == iso(card["decision_at"])
                        and change["replacement"] == card["card_id"], "BROKEN_REVISION_LINK")
            db.execute("INSERT INTO opportunity_version VALUES(?,?,?,?,?,?,?)",
                       (card["card_id"], record["scope"], record["key"], iso(card["decision_at"]),
                        imported, signature, raw))
            inserted += 1
        count = db.execute("SELECT COUNT(*) FROM opportunity_version").fetchone()[0]
        active_capture = db.execute("SELECT MIN(imported_at) FROM opportunity_version").fetchone()[0]
    return {"inserted": inserted, "verified_records": len(records), "total_versions": count,
            "first_portal_imported_at": active_capture}


def verified_row(row):
    packet = json.loads(row["body"])
    card = packet["card"]
    require(digest(packet) == row["model_fingerprint"] and card["card_id"] == row["card_id"]
            and row["scope"] == packet["scope"] and row["key"] == packet["key"]
            and row["decision_time"] == iso(card["decision_at"]), "OPPORTUNITY_INTEGRITY_MISMATCH")
    return {**packet, "portal_imported_at": row["imported_at"]}


def read_opportunities(path, *, scope, as_of=None, known_as_of=None, key=None):
    require(scope in SCOPES, "INVALID_SCOPE")
    clock = now()
    known = iso(known_as_of or clock)
    storage_scope = "historical" if scope in STOCK_RESEARCH_SCOPES else scope
    with closing(connect(path, "ro")) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if as_of is None and scope == "synthetic":
            fixture_now = db.execute(
                "SELECT MAX(decision_time) FROM opportunity_version WHERE scope='synthetic'"
            ).fetchone()[0]
            as_of = fixture_now
        historical_clock = iso(as_of or clock)
        if scope in STOCK_RESEARCH_SCOPES:
            require(known <= clock and historical_clock <= clock, "CURRENT_OPPORTUNITY_CUTOFF_IN_FUTURE")
        rows = db.execute(
            """SELECT * FROM opportunity_version
               WHERE scope=? AND decision_time<=? AND imported_at<=?
               ORDER BY key,decision_time""",
            (storage_scope, historical_clock, known),
        ).fetchall()
    grouped = {}
    for row in rows:
        if row["key"].startswith(CURRENT_PREFIX):
            visible_scope = "current"
        elif row["key"].startswith(REPLAY_PREFIX):
            visible_scope = REPLAY_SCOPE
        else:
            visible_scope = storage_scope
        if visible_scope != scope:
            continue
        if scope == REPLAY_SCOPE or key is None or key == row["key"]:
            group = grouped.setdefault(row["key"], [])
            group.append(verified_row(row))
    if scope == "current":
        from .current_intake import verify_visible

        verify_visible([row for timeline in grouped.values() for row in timeline], complete=key is None)
    if scope == REPLAY_SCOPE:
        from .replay_intake import verify_visible

        verify_visible([row for timeline in grouped.values() for row in timeline])
    items = []
    for item_key, timeline in grouped.items():
        if key is not None and item_key != key:
            continue
        if scope == "historical" and item_key == "macys-short_term" and len(timeline) > 3:
            from .macys_evidence_supplement import verify_visible_supplement
            verify_visible_supplement(timeline)
        latest = timeline[-1]
        card = latest["card"]
        status = card["decision"]
        if status == "candidate" and card["valid_until"] is not None and iso(card["valid_until"]) <= historical_clock:
            status = "expired"
        withdrawal = next((r["change"] for r in reversed(timeline) if r["change"]
                           and r["change"]["action"] == "withdraw"), None)
        current = {}
        if scope in STOCK_RESEARCH_SCOPES:
            day = datetime.fromisoformat(historical_clock).astimezone(NEW_YORK).date().isoformat()
            window = card["listing_case_window"]
            current["case_listing_status"] = ("within_recorded_window" if window["from"] <= day <= window["through"]
                                              else "outside_recorded_window")
        items.append({
            **latest, **current, "scope": scope, "display_status": status, "last_withdrawal": withdrawal,
            "timeline": [{"card_id": r["card"]["card_id"], "decision_at": r["card"]["decision_at"],
                          "decision": r["card"]["decision"], "change": r["change"],
                          "portal_imported_at": r["portal_imported_at"]} for r in timeline],
            "can_create_execution_target": False,
        })
    modes = {"current": "current_research_versions", REPLAY_SCOPE: "reviewed_research_replay_versions", "historical": "recorded_research_versions",
             "synthetic": "fixture_versions"}
    return {"scope": scope, "evidence_as_of": historical_clock, "portal_known_as_of": known,
            "display_mode": modes[scope],
            "items": items}
