"""Replay the native close producer and the untouched Wave24 reader using an isolated control."""
from contextlib import closing
from datetime import datetime, timezone
from difflib import unified_diff
from hashlib import sha256
import json
from pathlib import Path
import shlex
import shutil
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave18"))
from verify_risk_flow import CONFIG, CONTROL, LANES, PORTAL, PROJECT, SETTINGS, body_hash, file_hash, read, dump, source_files

FILES = ("managed_close.py", "managed_close_registry.json")
EXEC = LANES / "execution"
W24 = LANES / "portal/wave24/portal_mirror"
READ_PATH = PORTAL / "domains/historical_performance"
OLD_PATH = CONTROL / "portal_canonical_acceptance/admitted_history_readback_v2/state/policies.sqlite3"
CONTROL_CALENDAR = EXEC / "wave11/moderator_recheck/input/calendar.json"
CONTROL_AUTHORITY = EXEC / "wave11/calendar_authority.json"
DAYS = ("2021-11-23", "2021-11-24", "2021-11-26", "2021-11-29")
CLOSES = {day: day + "T" + ("18:00:00Z" if day == DAYS[2] else "21:00:00Z") for day in DAYS}
SYNTHETIC_ASSET = "SHARADAR:999990001"
SEED = """
import json,sys
from pathlib import Path
from datetime import datetime
from domains.user_config import replay
from domains.user_config.store import SimulationPolicies, ACCOUNT, MODE
from performance import document

root = Path(sys.argv[1])
settings = json.loads(sys.argv[2])
clock = [datetime.fromisoformat("2021-11-22T13:00:00+00:00")]
store = SimulationPolicies(root, clock=lambda: clock[0])
store.initialize()
draft = store.mutate("draft","value","","isolated_wave22_control",settings=settings)
clock[0] = datetime.fromisoformat("2021-11-22T13:01:00+00:00")
policy = store.mutate("activate","value",draft["config_id"],"isolated_wave22_control",draft_id=draft["config_id"],
                      draft_hash=document(draft)[1],confirmed=True)
config = {"account_id":ACCOUNT,"mode":MODE,"scope":"isolated_managed_close_control","asset_class":"common_stock",
          "strategy_id":"wave22-isolated-stock-control","currency":"USD","starting_cash":"1000.00","fee_bps":10,
          "portal_policy":{"config_id":policy["config_id"],"sha256":document(policy)[1],"configuration":policy}}
run_id = document(["wave22-isolated",config])[1]
asset = "SHARADAR:999990001"
events = []
for kind, stamp, cash, positions, fees in (
    ("initial_cash","2021-11-22T14:30:00Z","1000.00",{},"0.00"),
    ("rebalance","2021-11-23T14:30:00Z","799.00",{asset:"2.000000"},"1.00"),
    ("settle","2021-11-23T21:00:00Z","799.00",{asset:"2.000000"},"1.00"),
    ("rebalance","2021-11-24T14:30:00Z","698.50",{asset:"3.000000"},"1.50"),
):
    body = {"event_upper_seq":len(events),"kind":kind,"as_of":stamp,"previous_ledger_id":
            events[-1]["ledger_id"] if events else None,"cash":cash,"positions":positions,"fees_to_date":fees}
    events.append({**body,"ledger_id":replay.engine.hash_body(body)})
with replay.transaction(store) as db:
    for ddl in replay.TRANSACTION_SCHEMA:
        db.execute(ddl)
    replay.stage_native(db, replay.Prepared("value",policy,{},{"config":config},events,None,None),run_id)
print(json.dumps({"run_id":run_id,"policy":policy,"config":config,"events":events}))
"""

READ_TEST = """
from pathlib import Path
import json, sys
from domains.historical_performance import managed_close as wave24
entry = json.loads(Path(sys.argv[2]).read_text())
database = Path(sys.argv[1])
config, rows, available, exact = wave24.current_events(database, entry["run_id"], entry)
value = wave24.build_close(entry, database, historical=False)
print(json.dumps({"config":config,"events":rows,"available_at":available,"receipt":exact,"projection":value}))
"""

HISTORICAL_READ = """
import json,sys
from pathlib import Path
from domains.user_config import replay
s = replay.shared_store(Path(sys.argv[1]))
with s.transaction() as db:
    row = db.execute("SELECT run_id FROM replay_admissions ORDER BY run_id LIMIT 1").fetchone()
    run = row[0]
r = replay.read_book(s, run)
print(json.dumps({"run_id":run,"policy_id":r["admission"]["policy_id"],"snapshot":r["book"]["events"][-1],
                  "events":len(r["book"]["events"])}))
"""


def patch():
    result = []
    for filename in FILES:
        lines = (HERE / "candidate" / filename).read_text().splitlines(keepends=True)
        result.extend(unified_diff([], lines, "/dev/null", f"b/{CONFIG / filename}"))
    (HERE / "03_managed_daily_close.patch").write_text("".join(result))


def counts(db):
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        return {"events": conn.execute("SELECT count(*) FROM portfolio_events").fetchone()[0],
                "receipts": conn.execute("SELECT count(*) FROM portal_records WHERE kind='03_managed_daily_close'").fetchone()[0]}


def test(out):
    out.mkdir()
    mirror = out / "mirror"
    portal = mirror / PORTAL
    commands, checks = [], []
    source_registry = read(HERE / "candidate/managed_close_registry.json")
    fixed = [Path(source_registry["calendar"][name]["path"]) for name in ("schedule", "authority")]
    relatives = dict.fromkeys([*source_files(), CONTROL_CALENDAR, CONTROL_AUTHORITY, OLD_PATH, *fixed,
                               W24 / READ_PATH / "managed_close.py", W24 / READ_PATH / "managed_close_sources.json"])
    seals = {str(path): file_hash(PROJECT / path) for path in relatives}
    for path in relatives:
        rel = path
        if path.is_relative_to(W24):
            rel = path.relative_to(W24)
        target = mirror / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / path, target)

    def check(label, ok):
        assert ok, label
        checks.append(label)

    def show(name, args, proc, status=0, is_json=True):
        log = out / (name + ".log")
        log.write_text(proc.stdout + proc.stderr)
        commands.append({"name": name, "command": shlex.join(args), "cwd": str(portal),
                         "exit_code": proc.returncode, "log": str(log)})
        check(name + " exit code", proc.returncode == status)
        return json.loads(proc.stdout) if is_json else proc.stdout

    def command(name, args, *, status=0, is_json=True):
        argv = list(map(str,args))
        proc = subprocess.run(argv, cwd=portal, text=True, capture_output=True, timeout=30)
        return show(name, argv, proc, status, is_json)

    def python(name, code, *args, **kw):
        return command(name, [sys.executable, "-B", "-c", code, *args], **kw)

    patchfile = HERE / "03_managed_daily_close.patch"
    for mode in ("dry", "apply"):
        args = ["patch", "-d", mirror, "-p1", "-f", "-i", patchfile]
        command("patch_" + mode, [*args, *(["--dry-run"] if mode == "dry" else [])], is_json=False)
    check("patch adds the 03 producer and empty live authorities only",
          all(file_hash(mirror / CONFIG / fname) == file_hash(HERE / "candidate" / fname) for fname in FILES)
          and not source_registry["runs"])
    historical = mirror / OLD_PATH
    historic_before = file_hash(historical)
    sealed_book = python("old_admitted_03_read_before", HISTORICAL_READ, historical)

    def cli(db, operation, run_id, day, close, policy, snapshot):
        return list(map(str, [sys.executable, "-B", "-m", "domains.user_config.managed_close", "--policy-db", db, operation,
                              "--run-id", run_id, "--session", day, "--closed-at", close,
                              "--expected-policy-id", policy, "--expected-ledger-id", snapshot]))

    historic = cli(historical,"close",sealed_book["run_id"],"2026-12-07","2026-12-07T21:00:00Z",
                   sealed_book["policy_id"],sealed_book["snapshot"]["ledger_id"])
    refusal = command("actual_old_history_has_no_close_authority", historic, status=2)
    check("real closed archived book rejected without touching original 03 state",
          refusal["reason"] == "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN" and file_hash(historical) == historic_before)

    state = out / "state"
    state.mkdir()
    db_path = state / "policies.sqlite3"
    fixture = python("seed_native_events_via_actual_03_transaction", SEED, db_path, json.dumps(SETTINGS))
    dump(out / "isolated_native_seed.json", fixture)
    run_id, policy_id = fixture["run_id"], fixture["policy"]["config_id"]
    native = fixture["events"]
    snapshots = {str(event["event_upper_seq"]):event["ledger_id"] for event in native}
    current = cli(db_path,"close",run_id,DAYS[1],CLOSES[DAYS[1]],policy_id,native[-1]["ledger_id"])
    denial = command("isolated_run_cannot_self_approve_under_unchanged_default", current, status=2)
    check("no test run admitted in the delivered production registry",
          denial["reason"] == "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN" and counts(db_path) == {"events":4,"receipts":0})
    default_registry_sha = file_hash(mirror / CONFIG / FILES[1])
    writer_path = mirror / CONFIG / FILES[0]
    original_writer = writer_path.read_text()

    def pin_for_test(calendar):
        # No user-installable override. This pin exists only in the verification mirror.
        table = {"schema":source_registry["schema"],"calendar":calendar,
                 "runs":{run_id: {"source_scope":"isolated_managed_close_control",
                                  "config_sha256":body_hash(fixture["config"]),"policy_scope":"value",
                                  "policy_id":policy_id,"policy_sha256":body_hash(fixture["policy"]),
                                  "native_snapshot_ids":snapshots,"opening_baseline":{
                                  "session_date":DAYS[0],"event_upper_seq":2,"ledger_snapshot_id":native[2]["ledger_id"]}}}}
        path = mirror / CONFIG / FILES[1]
        dump(path, table)
        writer_path.write_text(original_writer.replace(default_registry_sha, file_hash(path)))
        return table

    short_calendar = {"schedule": {"path":str(CONTROL_CALENDAR),"sha256":seals[str(CONTROL_CALENDAR)]},
                      "authority":{"path":str(CONTROL_AUTHORITY),"sha256":seals[str(CONTROL_AUTHORITY)]},
                      "calendar_rows":"trading_with_anchors"}
    pin_for_test(source_registry["calendar"])
    future = cli(db_path,"close",run_id,"2026-12-24","2026-12-24T18:00:00Z",policy_id,native[-1]["ledger_id"])
    check("sealed December early close refuses future wall time",
          command("future_early_close_rejected",future,status=2)["reason"] == "MANAGED_CLOSE_BEFORE_SCHEDULED_CLOSE")
    fixture_registry = pin_for_test(short_calendar)
    dump(out / "isolated_registry_only.json", fixture_registry)
    pristine = file_hash(db_path)

    def close(label, day, *, expected=native[-1]["ledger_id"], policy=policy_id, at=None, status=0, operation="close"):
        return command(label,cli(db_path,operation,run_id,day,at or CLOSES[day],policy,expected),status=status)

    for label, day, kwargs, error in (
        ("holiday_is_not_a_trading_day","2021-11-25",{"at":"2021-11-25T21:00:00Z"},"MANAGED_CLOSE_NOT_TRADING_SESSION"),
        ("half_day_at_full_close_rejected",DAYS[2],{"at":"2021-11-26T21:00:00Z"},"MANAGED_CLOSE_NOT_SCHEDULED_CLOSE"),
        ("wrong_policy_expected",DAYS[1],{"policy":"policy-wrong"},"MANAGED_CLOSE_PINNED_RUN_OR_POLICY_MISMATCH"),
        ("forged_expected_snapshot_id",DAYS[1],{"expected":"a"*64},"MANAGED_CLOSE_EXPECTED_SNAPSHOT_MISMATCH"),
        ("half_day_without_preceding_regular_close",DAYS[2],{},"MANAGED_CLOSE_PREVIOUS_TRADING_DAY_REQUIRED"),
        ("read_cannot_create_receipt",DAYS[1],{"operation":"read"},"MANAGED_CLOSE_RECEIPT_NOT_FOUND"),
    ):
        check(label + " reason and no write", close(label,day,status=2,**kwargs)["reason"] == error and file_hash(db_path) == pristine)

    altered = out / "isolated_forge"
    altered.mkdir()
    forged = altered / "policies.sqlite3"
    shutil.copyfile(db_path,forged)
    mutation = {**native[-1],"cash":"999.99"}
    mutation.pop("ledger_id")
    mutation["ledger_id"] = body_hash(mutation)
    with closing(sqlite3.connect(forged)) as db, db:
        db.execute("UPDATE portfolio_events SET snapshot=? WHERE run_id=? AND seq=3",(json.dumps(mutation),run_id))
    forged_before = file_hash(forged)
    forged_result = command("self_rehashed_original_book_rejected",
        cli(forged,"close",run_id,DAYS[1],CLOSES[DAYS[1]],policy_id,mutation["ledger_id"]),status=2)
    check("self-consistent fabricated original event cannot supply the 03 source",
          forged_result["reason"] == "MANAGED_CLOSE_NATIVE_SNAPSHOT_NOT_APPROVED"
          and file_hash(forged) == forged_before and counts(forged) == {"events":4,"receipts":0})

    with closing(sqlite3.connect(db_path)) as db, db:
        db.execute("""CREATE TRIGGER test_half_write BEFORE INSERT ON portal_records
            WHEN NEW.kind='03_managed_daily_close' BEGIN SELECT RAISE(ABORT, 'ISOLATED_RECEIPT_INSERT_FAILURE'); END""")
    failure = close("interrupt_after_event_before_receipt",DAYS[1],status=2)
    check("native event rolls back when the receipt insert fails",
          failure["reason"] == "ISOLATED_RECEIPT_INSERT_FAILURE" and counts(db_path) == {"events":4,"receipts":0})
    with closing(sqlite3.connect(db_path)) as db, db:
        db.execute("DROP TRIGGER test_half_write")

    before_recording = datetime.now(timezone.utc)
    regular = close("regular_close_writes_event_and_receipt",DAYS[1])["receipt"]
    after_recording = datetime.now(timezone.utc)
    check("regular close uses settled prior day and copies actual top native account values",
          regular["session_date"] == DAYS[1] and regular["closed_at"] == CLOSES[DAYS[1]]
          and regular["previous_session_date"] == DAYS[0] and regular["previous_close_ledger_id"] == native[2]["ledger_id"]
          and regular["event_upper_seq"] == 4 and regular["cash"] == "698.50"
          and regular["positions"] == {SYNTHETIC_ASSET:"3.000000"} and regular["fees_to_date"] == "1.50"
          and before_recording <= datetime.fromisoformat(regular["recorded_at"]) <= after_recording
          and counts(db_path) == {"events":5,"receipts":1})

    argv = cli(db_path,"close",run_id,DAYS[2],CLOSES[DAYS[2]],policy_id,regular["ledger_snapshot_id"])
    children = [subprocess.Popen(argv,cwd=portal,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE) for _ in range(2)]
    received = []
    try:
        for i, proc in enumerate(children,1):
            stdout, stderr = proc.communicate(timeout=15)
            res = subprocess.CompletedProcess(argv,proc.returncode,stdout,stderr)
            received.append(show(f"parallel_early_close_{i}",argv,res))
    finally:
        for proc in children:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
    early = received[0]["receipt"]
    check("parallel early-close process accepts one row and replays the other",
          sorted(value["status"] for value in received) == ["closed","replayed"]
          and received[1]["receipt"] == early and counts(db_path) == {"events":6,"receipts":2})
    check("holiday skipped and first time persists for the half session",
          early["closed_at"] == CLOSES[DAYS[2]] and early["previous_session_date"] == DAYS[1]
          and early["previous_close_ledger_id"] == regular["ledger_snapshot_id"] and early["event_upper_seq"] == 5)

    saved_hash = file_hash(db_path)
    check("two read-only reopens return byte-identical file and same receipt",
          close("early_read_after_reopen",DAYS[2],expected=regular["ledger_snapshot_id"],operation="read") ==
          close("early_retry_after_reopen",DAYS[2],expected=regular["ledger_snapshot_id"]) ==
          {"status":"replayed","receipt":early} and file_hash(db_path) == saved_hash)
    keys_sql = ("SELECT id,owner FROM portal_records WHERE kind='03_managed_daily_close' ORDER BY id")
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as database:
        check("Portal unique record keys are exact run/date and use the run as owner",
              database.execute(keys_sql).fetchall() == [(f"{run_id}/{day}",run_id) for day in DAYS[1:3]])
    wrong_receipt_dir = out / "isolated_wrong_close_pair"
    wrong_receipt_dir.mkdir()
    wrong_receipt = wrong_receipt_dir / "policies.sqlite3"
    shutil.copyfile(db_path,wrong_receipt)
    edited = {**early,"cash":"698.51"}
    with closing(sqlite3.connect(wrong_receipt)) as db, db:
        db.execute("UPDATE portal_records SET body=?,digest=? WHERE kind='03_managed_daily_close' AND id=?",
                   (json.dumps(edited,sort_keys=True,separators=(",",":")),body_hash(edited),f"{run_id}/{DAYS[2]}"))
    edited_sha = file_hash(wrong_receipt)
    bad_pair = command("resealed_receipt_cannot_replace_actual_native_close",
        cli(wrong_receipt,"read",run_id,DAYS[2],CLOSES[DAYS[2]],policy_id,regular["ledger_snapshot_id"]),status=2)
    check("checksum-valid wrong receipt refused by event/receipt binding with no write",
          bad_pair["reason"] == "MANAGED_CLOSE_ATOMIC_RECEIPT_MISMATCH" and file_hash(wrong_receipt) == edited_sha)
    entry = {"scope":"isolated_managed_close_control","policy_scope":"value","policy_sha256":body_hash(fixture["policy"]),
             "run_id":run_id,"portal_strategy":"wave22_control","session_date":DAYS[2],
             "points":[{"session_date":day,"observed_at":CLOSES[day],"marks":{SYNTHETIC_ASSET:price}}
                       for day,price in ((DAYS[1],"100.80"),(DAYS[2],"102.20"))],
             "received_at":early["recorded_at"],"observed_at":CLOSES[DAYS[2]],"receipt_ref":{},"provider":"isolated synthetic marks",
             "revision":1,"supersedes":None}
    evidence_path = out / "wave24_control_prices.json"
    dump(evidence_path,entry)
    reader_view = python("wave24_unmodified_current_events_and_04_control", READ_TEST, db_path,evidence_path)
    projection = reader_view["projection"]
    check("Wave24 real reader consumes both native events and exact fee cash and policy",
          reader_view["receipt"] == early == projection["native_close_receipt"]
          and reader_view["events"][0]["ledger_id"] == regular["ledger_snapshot_id"]
          and reader_view["available_at"] == early["recorded_at"] and projection["event_upper_seq"] == 5
          and projection["report"]["opening_nav"] == "1000.90" and projection["report"]["closing_nav"] == "1005.10"
          and projection["report"]["fees"] == "0.00" and projection["fees_to_date"] == "1.50"
          and all(row["valuation_status"] == "awaiting_licensed_05_close_marks" for row in reader_view["events"])
          and file_hash(db_path) == saved_hash)
    no_live = command("wave24_still_has_no_approved_current_marks",
                       [sys.executable,"-B","-m","domains.historical_performance.managed_close","--state-dir",state,
                        "--source","unapproved","--run-id",run_id,"--session",DAYS[2],"--export-03"],status=2)
    check("control native close does not establish any live provider registration",
          no_live["reason"] == "MANAGED_CLOSE_SOURCE_NOT_REGISTERED")
    monday = close("next_regular_session_uses_previous_actual_half_day",DAYS[3],expected=early["ledger_snapshot_id"])["receipt"]
    check("weekend skipped and half close is Monday opening reference",
          monday["previous_session_date"] == DAYS[2] and monday["previous_close_ledger_id"] == early["ledger_snapshot_id"])
    revoke = """
from pathlib import Path
from domains.user_config import replay
import json,sys
store = replay.shared_store(Path(sys.argv[1]))
state = store.state("value")
result = store.mutate("withdraw","value",state["revision"],"isolated_wave22_control",
                      active_id=state["effective"]["config_id"],confirmed=True)
print(json.dumps(result))
"""
    withdrawn = python("real_policy_store_withdraws_isolated_active_version",revoke,db_path)
    after_withdrawal = file_hash(db_path)
    check("historical close remains read-only after withdrawal, a new one fails current policy recheck",
          withdrawn["status"] == "withdrawn"
          and close("read_already_closed_after_withdrawal",DAYS[3],expected=early["ledger_snapshot_id"],operation="read")
          == {"status":"replayed","receipt":monday}
          and close("new_close_after_withdrawal","2021-11-30",at="2021-11-30T21:00:00Z",
                    expected=monday["ledger_snapshot_id"],status=2)["reason"] == "POLICY_NOT_AVAILABLE"
          and file_hash(db_path) == after_withdrawal)
    check("real archive exact after running candidate and old original reader again",
          python("old_admitted_03_read_after",HISTORICAL_READ,historical) == sealed_book and file_hash(historical)==historic_before)
    check("original sources and official stores unchanged",
          all(file_hash(PROJECT / rel) == seal for rel,seal in seals.items()))
    check("SQLite integrity passes", command("database_integrity",["sqlite3","-readonly",db_path,
                 "PRAGMA quick_check; PRAGMA foreign_key_check;"],is_json=False).strip()=="ok")
    dump(out / "verification.json", {"status":"PASS","checks":checks,"commands":commands,"input_seals":seals,
                                     "baseline_historical":sealed_book,"regular":regular,"early":early,"monday":monday,
                                     "wave24":reader_view,"live_source_refusal":no_live,"sqlite_counts":counts(db_path)})
    print(f"PASS {len(checks)} checks; {len(commands)} native subcommands")


if __name__=="__main__":
    if sys.argv[1]=="--build-patch":
        patch()
    else:
        output=(HERE/sys.argv[1]).resolve()
        assert output.parent==HERE
        test(output)
