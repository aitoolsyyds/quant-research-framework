"""Read current 03 opening registration and reproduce fail-closed CLI paths."""
from contextlib import closing, contextmanager, redirect_stdout
from datetime import datetime, timezone
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import mkdtemp
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))
from domains.data_support import calendar_release
from domains.historical_performance import close_observation
from domains.user_config import managed_opening as opening, managed_close as close
from performance import instant

SOURCE_DB = opening.LOCAL_STATE / "policies.sqlite3"
CANONICAL = opening.CANONICAL_REGISTRY


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def fail_closed(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        dest = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_RDWR | os.O_APPEND):
            assert dest.is_relative_to(HERE), "CANDIDATE_PRIVATE_WRITE_ONLY"
    if event in {"os.mkdir", "os.remove", "os.rmdir", "os.rename", "os.link", "os.symlink"}:
        paths = args[:2] if event in {"os.rename", "os.link", "os.symlink"} else args[:1]
        assert all(Path(os.fsdecode(item)).resolve().is_relative_to(HERE) for item in paths)
    if event == "sqlite3.connect":
        connection = args[0]
        assert isinstance(connection, str) and connection.startswith(HERE.as_uri() + "/"), "NO_LIVE_SQLITE_HANDLE"
    assert not event.startswith(("socket.", "fcntl.", "subprocess."))


def cli(module, argv, expected):
    original = sys.argv
    output = StringIO()
    try:
        sys.argv = [str(Path(module.__file__).resolve()), *[str(arg) for arg in argv]]
        with redirect_stdout(output):
            try:
                code = module.main()
            except SystemExit as error:
                code = error.code
    finally:
        sys.argv = original
    result = json.loads(output.getvalue())
    assert code == 2 and result["reason"] == expected
    return {"command": [sys.executable, "-B", "-m", module.__name__, *[str(arg) for arg in argv]],
            "workdir": str(ENGINE), "exit": code, "response": result}


@contextmanager
def private_workspace():
    root = Path(mkdtemp(prefix="private-rejection-", dir=HERE))
    try:
        yield root
    finally:
        for path in root.iterdir():
            path.unlink()
        root.rmdir()


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    sys.addaudithook(fail_closed)
    files = [SOURCE_DB, CANONICAL, Path(opening.__file__).resolve(), Path(close.__file__).resolve(),
             calendar_release.RELEASE]
    before = [pin(path) for path in files]
    sidecars = [SOURCE_DB.with_name(SOURCE_DB.name + suffix) for suffix in ("-wal", "-shm", "-journal")]
    assert not any(item.exists() for item in sidecars), "LIVE_STORE_SIDECAR_PRESENT_REFRESH_SNAPSHOT"
    registry = close.registry()
    assert registry["runs"] == {} and before[1]["sha256"] == close.REGISTRY_SHA
    now = datetime.now(timezone.utc)
    origin = registry["calendar"]
    calendar = close.sessions(origin, include_previous=True)
    captured = list(calendar)
    eligible = next(index for index, day in enumerate(captured)
                    if index < len(captured) - 1 and instant(calendar[day]) > now)
    baseline, first = captured[eligible:eligible + 2]
    first_row, = (row for row in close.reference(origin["schedule"])["cash_core_sessions"] if row["date"] == first)
    zone = ZoneInfo("Australia/Melbourne")
    schedule = {"checked_at": now.isoformat(), "calendar_release": before[-1],
                "registry_calendar": origin, "earliest_possible_opening_baseline": baseline,
                "baseline_close": calendar[baseline], "baseline_close_melbourne": instant(calendar[baseline]).astimezone(zone).isoformat(),
                "first_session": first, "first_open": first_row["open_at"], "first_close": calendar[first],
                "first_open_melbourne": instant(first_row["open_at"]).astimezone(zone).isoformat(),
                "first_close_melbourne": instant(calendar[first]).astimezone(zone).isoformat(),
                "status": "SCHEDULE_ONLY_SUBJECT_TO_REAL_POLICY_AND_APPROVAL_BEFORE_CUTOFF"}
    with private_workspace() as private:
        snapshot = private / SOURCE_DB.name
        snapshot.write_bytes(SOURCE_DB.read_bytes())
        assert pin(snapshot)["sha256"] == before[0]["sha256"]
        setup = close_observation.pending_run_setup(private, now.isoformat())
        with closing(sqlite3.connect(snapshot.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            inventory = dict(db.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind"))
            has_run_table = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='portfolio_runs'").fetchone()
            native_runs = db.execute("SELECT count(*) FROM portfolio_runs").fetchone()[0] if has_run_table else 0
        # Minimal, unapproved test input. It has no events, settlement, policy, account or authority.
        shape = {"config": {"scope": close.CURRENT}, "events": []}
        unapproved = close.engine.hash_body(shape)
        plan = private / "unapproved-shape-only.json"
        plan.write_text(json.dumps({"schema": opening.PLAN_SCHEMA, "run_id": unapproved, "first_session": first,
                                   "candidate": shape, "settlement_source": None}))
        copy = private / "byte-identical-empty-registry.json"
        copy.write_bytes(CANONICAL.read_bytes())
        parameters = ["--native-plan", plan, "--plan-sha256", pin(plan)["sha256"]]
        real = ["--approved-registry", CANONICAL, "--registry-sha256", close.REGISTRY_SHA]
        default_state = ["--state-dir", opening.LOCAL_STATE]
        trials = {
            "canonical_prepare_needs_actual_run": cli(
                opening, ["prepare", *default_state, *parameters, *real], "OPENING_NO_APPROVED_NATIVE_RUN"),
            "same_bytes_wrong_registry_path": cli(
                opening, ["prepare", *default_state, *parameters, "--approved-registry", copy,
                          "--registry-sha256", close.REGISTRY_SHA], "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY"),
            "canonical_registry_wrong_sha": cli(
                opening, ["prepare", *default_state, *parameters, "--approved-registry", CANONICAL,
                          "--registry-sha256", "0" * 64], "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY"),
            "admit_rejects_private_state_for_current": cli(
                opening, ["admit", "--state-dir", private, *parameters, *real], "OPENING_CURRENT_CANONICAL_STATE_REQUIRED"),
            "close_read_requires_preapproved_run": cli(
                close, ["--policy-db", snapshot, "read", "--run-id", unapproved, "--session", baseline,
                        "--closed-at", calendar[baseline], "--expected-policy-id", "unapproved-probe",
                        "--expected-ledger-id", "0" * 64], "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN"),
        }
    after = [pin(path) for path in files]
    assert before == after and not any(item.exists() for item in sidecars)
    return {"status": "CURRENT_COLD_START_NO_APPROVED_RUN",
            "canonical_registry_runs": len(registry["runs"]), "default_policy_snapshot": setup,
            "default_policy_storage_counts": inventory, "default_native_run_records": native_runs,
            "native_opening_admissions": inventory.get(opening.KIND, 0),
            "current_time_and_earliest_conditional_dates": schedule, "native_cli_rejections": trials,
            "canonical_refs_before_and_after": after, "canonical_refs_unchanged": True,
            "production_sqlite_connections": 0, "production_writes": 0, "network_calls": 0,
            "new_approvals_trade_or_account": 0}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
