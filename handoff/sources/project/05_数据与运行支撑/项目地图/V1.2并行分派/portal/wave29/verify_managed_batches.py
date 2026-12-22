"""Exercise the original 03 and 05 CLIs and the candidate 04 publication in separated stores."""
import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener


WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
OFFICIAL_QUOTES = PORTAL / "local/data_support/quote_batches.sqlite3"
INTAKE = WAVE.parents[1] / "research/wave29/moderator_canonical_intake/CANONICAL_05_PERSISTED.json"
UPSTREAM_REGISTRY = PORTAL / "domains/user_config/managed_close_registry.json"
REPORT_CATALOG = PORTAL / "domains/historical_performance/managed_close_sources.json"
HISTORICAL = WAVE.parent / "wave24/moderator_canonical_1517/state"
ENTRY = WAVE / "isolated_entry.py"
THREE = "domains.user_config.managed_close"
FOUR = "domains.historical_performance.managed_close"
FIVE = "domains.data_support.close_batches"
SOURCE = "sharadar-local-subscribed-stocks"
BATCH_ID = "sharadar-20261208-052350-original"
CORRECTION = "p1-synthetic-20261208-052400-correction"
DAYS = ("2026-12-04", "2026-12-07")
OLD_RUN = "b0dad79ee339a98560889c0b75e78ed5d2a7680e519cd79146a3fc9f78e998b0"


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def before(value):
    return (datetime.fromisoformat(value) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def archive_rows(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute("SELECT kind,body FROM portal_records WHERE kind LIKE 'managed_day_close_%' ORDER BY kind,id").fetchall()


def verify(out):
    out.mkdir(mode=0o700)
    protected = (OFFICIAL_QUOTES, INTAKE, UPSTREAM_REGISTRY, REPORT_CATALOG, HISTORICAL / "admitted_history.sqlite3",
                 PORTAL / "domains/data_support/close_batches.py", PORTAL / "domains/user_config/managed_close.py",
                 PORTAL / "domains/historical_performance/managed_close.py",
                 PORTAL / "domains/data_support/close_batch_authority.json")
    frozen = {path: digest(path) for path in protected}
    intake = read(INTAKE)
    assert digest(OFFICIAL_QUOTES) == intake["sqlite_sha256"]
    assert read(UPSTREAM_REGISTRY)["runs"] == read(REPORT_CATALOG)["current_sources"] == {}
    commands, denials = [], {}

    def command(tag, *args, expected=0):
        argv = [sys.executable, "-B", str(ENTRY), *map(str, args)]
        proc = subprocess.run(argv, cwd=PROJECT, capture_output=True, timeout=35)
        target = out / (tag + ".json")
        target.write_bytes(proc.stdout)
        if proc.stderr:
            (out / (tag + ".stderr")).write_bytes(proc.stderr)
        commands.append({"name": tag, "argv": argv, "exit": proc.returncode,
                         "stdout_sha256": digest(target), "cwd": str(PROJECT)})
        assert proc.returncode == expected, (tag, proc.stdout, proc.stderr)
        return json.loads(proc.stdout)

    def deny(tag, reason, *argv):
        result = command(tag, *argv, expected=2)
        assert result["reason"] == reason, (tag, result)
        denials[tag] = reason

    def seed(name, missing=False):
        state = out / name
        extra = ("--missing",) if missing else ()
        fixture = command(name + "_native_fixture_only", "--seed", state, *extra)
        return state, fixture

    def config(fixture):
        return ("--registry", fixture["registry"])

    def close(state, fixture, day, prior, *, op="close"):
        opts = ("--policy-db", state / "policies.sqlite3", op, "--run-id", fixture["run"],
                "--session", day, "--closed-at", fixture["closes"][day], "--expected-policy-id", fixture["policy"],
                "--expected-ledger-id", prior)
        return command(state.name + "_" + day + "_" + op, *config(fixture), THREE, *opts)["receipt"]

    def args4(state, fixture, cutoff, source=SOURCE, *, isolated=True):
        extra = ("--isolated-batch-control",) if isolated else ()
        return (FOUR, "--state-dir", state, "--source", source, "--run-id", fixture["run"],
                "--session", DAYS[1], "--batch-as-of", cutoff, *extra)

    def publish(tag, state, fixture, cutoff, *, correction=None):
        extra = ("--correction", correction) if correction else ()
        return command(tag, *config(fixture), *extra, *args4(state, fixture, cutoff))

    def fetch_report(tag, state, fixture, cutoff, *, correction=None):
        extra = ("--correction", correction) if correction else ()
        return command(tag, *config(fixture), *extra, "read-bound", state, fixture["run"],
                       fixture["strategy"], DAYS[1], cutoff)

    def register(tag, state, cutoff, batch_id=BATCH_ID, fixture=None):
        registry = (*config(fixture), "--correction", "register") if fixture else ()
        extra = ("--control",) if fixture else ()
        return command(tag, *registry, FIVE, "register", "--state", state / "data_support", "--batch-id",
                       batch_id, "--as-of", cutoff, *extra)

    state, fixture = seed("actual02")
    actual_db = state / "data_support/quote_batches.sqlite3"
    copyfile(OFFICIAL_QUOTES, actual_db)
    deny("canonical_empty_registry", "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN",
         *args4(state, fixture, now(), isolated=False))
    deny("official_mode_cannot_admit_control", "MANAGED_CLOSE_BATCH_RUN_SCOPE_MISMATCH", *config(fixture),
         *args4(state, fixture, now(), isolated=False))
    first = close(state, fixture, DAYS[0], fixture["last"])
    deny("missing_second_original_receipt", "MANAGED_CLOSE_BATCH_TWO_NATIVE_RECEIPTS_REQUIRED", *config(fixture),
         *args4(state, fixture, now()))
    last = close(state, fixture, DAYS[1], first["ledger_snapshot_id"])
    assert last["previous_close_ledger_id"] == first["ledger_snapshot_id"]
    assert close(state, fixture, DAYS[1], first["ledger_snapshot_id"], op="read") == last
    deny("earlier_than_native_receipt", "MANAGED_CLOSE_BATCH_NATIVE_RECEIPT_NOT_YET_VISIBLE", *config(fixture),
         *args4(state, fixture, before(last["recorded_at"])))
    deny("wrong_approved_source", "MANAGED_CLOSE_BATCH_SOURCE_MISMATCH", *config(fixture),
         *args4(state, fixture, now(), source="different-project-data"))
    planned = now()
    actual = publish("actual_two_native_closes_04_publish", state, fixture, planned)
    assert actual["scope"] == "isolated_05_managed_close_control" and actual["quote_cutoff"] == planned
    assert actual["receipt_at"] == intake["session_proofs"][DAYS[1]]["source_received_at"]
    assert actual["report"]["first_input_complete_at"] == max(last["recorded_at"], intake["durable_registered_at"])
    assert actual["native_close_snapshot_ids"] == [first["ledger_snapshot_id"], last["ledger_snapshot_id"]]
    assert actual["report"]["source_ledger_id"] == last["ledger_snapshot_id"]
    assert actual["report"]["event_upper_seq"] == last["event_upper_seq"] and actual["revision"] == 1
    independent = command("independent_NAV_redacted", "arithmetic-check", state,
                          out / "actual_two_native_closes_04_publish.json", out / ("actual02_" + DAYS[0] + "_close.json"),
                          out / ("actual02_" + DAYS[1] + "_close.json"))
    assert "report" not in fetch_report("before_04_release", state, fixture, before(actual["registered_at"]))
    assert fetch_report("04_release_first_in_second_process", state, fixture, actual["registered_at"]) == actual
    assert publish("same_fixed_cutoff", state, fixture, planned) == actual
    assert publish("different_cutoff_same_quote_versions", state, fixture, now()) == actual
    cache = state / "admitted_history.sqlite3"
    records = [json.loads(body) for _, body in archive_rows(cache)]
    proof = next(row for row in records if row.get("kind") == "05_valuation_marks")
    assert len(proof["quote_provenance"]) == 4
    assert set(proof) == {"kind", "scope", "source_id", "run_id", "session_date", "native_receipts",
                          "quote_provenance", "quote_cutoff"}
    assert all({"mark_sha256", "registered_at", "revision_source_received_at"} <= row.keys()
               for row in proof["quote_provenance"].values())
    assert all('"price"' not in body and '"marks"' not in body for _, body in archive_rows(cache))
    report_db_before = digest(cache)
    removed = actual_db.with_name("temporarily_unavailable.sqlite3")
    actual_db.rename(removed)
    try:
        deny("no_05_cache_bypass", "CLOSE_BATCH_NOT_VISIBLE", *config(fixture), *args4(state, fixture, planned))
    finally:
        removed.rename(actual_db)
    assert fetch_report("reopen_after_restored_05", state, fixture, now()) == actual
    assert digest(cache) == report_db_before and digest(actual_db) == intake["sqlite_sha256"]

    missing, short = seed("uncovered_position", missing=True)
    copyfile(OFFICIAL_QUOTES, missing / "data_support/quote_batches.sqlite3")
    one = close(missing, short, DAYS[0], short["last"])
    close(missing, short, DAYS[1], one["ledger_snapshot_id"])
    deny("actual_05_uncovered_held_security", "MANAGED_CLOSE_HELD_MARK_COVERAGE_MISMATCH", *config(short),
         *args4(missing, short, now()))
    assert not (missing / "admitted_history.sqlite3").exists()

    scenario, controlled = seed("synthetic_correction")
    anchor = close(scenario, controlled, DAYS[0], controlled["last"])
    close(scenario, controlled, DAYS[1], anchor["ledger_snapshot_id"])
    receipt1 = register("control_store_v1_with_licensed_base", scenario, now(), fixture=controlled)
    prior_cut = receipt1["registered_at"]
    deny("before_05_registration", "CLOSE_BATCH_NOT_VISIBLE", *config(controlled),
         "--correction", "exercise", *args4(scenario, controlled, before(prior_cut)))
    v1 = publish("correction_control_04_v1", scenario, controlled, prior_cut, correction="exercise")
    second = register("control_store_synthetic_v2", scenario, now(), CORRECTION, fixture=controlled)
    second_cut = second["registered_at"]
    assert second_cut > prior_cut
    assert publish("before_synthetic_correction_first_microsecond", scenario, controlled,
                   before(second_cut), correction="exercise") == v1
    deny("synthetic_revision_denied_by_production_scope", "MANAGED_CLOSE_BATCH_QUOTE_BINDING_MISMATCH",
         *config(controlled), "--correction", "deny", *args4(scenario, controlled, second_cut))
    v2 = publish("correction_control_04_v2", scenario, controlled, second_cut, correction="exercise")
    assert v2["revision"] == 2 and v2["supersedes"] == v1["receipt_id"]
    assert v2["scope"] == v1["scope"] == actual["scope"]
    assert v2["report"]["closing_nav"] != v1["report"]["closing_nav"]
    assert fetch_report("v1_visible_before_v2_first_microsecond", scenario, controlled,
                        before(v2["registered_at"]), correction="exercise") == v1
    assert fetch_report("v2_visible_at_first_microsecond", scenario, controlled,
                        v2["registered_at"], correction="exercise") == v2
    assert fetch_report("v1_visible_after_reopen_as_of_original", scenario, controlled,
                        v1["registered_at"], correction="exercise") == v1
    assert publish("v2_exact_retry", scenario, controlled, second_cut, correction="exercise") == v2
    assert publish("old_cutoff_retry_keeps_old_version", scenario, controlled, prior_cut, correction="exercise") == v1
    assert len(archive_rows(scenario / "admitted_history.sqlite3")) == 4

    old = out / "historical_state"
    old.mkdir()
    copyfile(HISTORICAL / "admitted_history.sqlite3", old / "admitted_history.sqlite3")
    historical = command("sealed_june_previous_path", "read-bound", old, OLD_RUN, "mom12m", "2021-06-11",
                         "2026-12-08T04:17:09.301279Z")
    assert historical["report"]["closing_nav"] == "889.40" and historical["scope"] == "isolated_historical_control"
    http = verify_http(out, state, fixture, actual)
    assert all(digest(path) == expected for path, expected in frozen.items())
    return {"status": "PASS", "production_run_count": 0, "production_reports_published": 0,
            "historical_report_id_preserved": historical["report"]["report_id"], "real_05_control": actual,
            "synthetic_revision_control": {"v1": v1, "v2": v2, "production_scope_rejects_synthetic": True},
            "original_03_receipts": [first, last], "frozen_source_sha256": {str(p): d for p, d in frozen.items()},
            "commands": commands, "denials": denials, "independent_arithmetic": independent,
            "http": http, "redacted_bound_quote_proofs": len(proof["quote_provenance"])}


def verify_http(out, state, fixture, actual):
    opener = build_opener(ProxyHandler({}))
    services, results = [], []
    for label, directory, overlay in (
        ("isolated_04_first", state, ("--registry", fixture["registry"])),
        ("isolated_04_reopen", state, ("--registry", fixture["registry"])),
        ("separate_default_scope_control", out / "empty_portal_state", ()),
    ):
        log = out / (label + ".log")
        argv = [sys.executable, "-B", str(ENTRY), *overlay, "serve", "--port", "0", "--state-dir", str(directory)]
        with log.open("wb") as stream:
            proc = subprocess.Popen(argv, cwd=WAVE / "mirror/05_数据与运行支撑/Investment_OS_2.0",
                                    stdout=stream, stderr=stream, stdin=subprocess.DEVNULL)
            try:
                deadline = time.monotonic() + 12
                while time.monotonic() < deadline:
                    lines = log.read_text().splitlines()
                    banner = next((row for row in lines if row.startswith("Investment OS: http://127.0.0.1:")), None)
                    if banner:
                        base = banner.split(" ", 2)[-1].removesuffix("/apps/web/")
                        break
                    assert proc.poll() is None, lines
                    time.sleep(0.025)
                else:
                    raise RuntimeError("Portal startup timed out")
                queries = (("before", before(actual["registered_at"]), 200), ("at", actual["registered_at"], 200))
                if not overlay:
                    queries = (("at", actual["registered_at"], 404),)
                for name, as_of, expected in queries:
                    query = {"strategy": fixture["strategy"], "period": "day", "date": DAYS[1],
                             "managed_run": fixture["run"], "reported_at": as_of}
                    address = base + "/api/research-close?" + urlencode(query)
                    try:
                        handle = opener.open(address, timeout=15)
                    except HTTPError as error:
                        handle = error
                    with handle:
                        status, raw = handle.code, handle.read()
                    capture = out / f"{label}_{name}.json"
                    capture.write_bytes(raw)
                    results.append({"status": status, "url": address, "sha256": digest(capture), "file": capture.name})
                    view = json.loads(raw)
                    assert status == expected
                    if expected == 404:
                        assert view == {"error": "MANAGED_CLOSE_NOT_REGISTERED"}
                    elif name == "before":
                        assert view["status"] == "not_yet_reported" and view["metrics"] is None
                    else:
                        assert view["managed_close"] == actual and '"price"' not in raw.decode()
            finally:
                if proc.poll() is None:
                    proc.terminate()
                code = proc.wait(timeout=6)
                services.append({"name": label, "argv": argv, "pid": proc.pid, "exit": code,
                                 "log_sha256": digest(log)})
    assert all(row["exit"] == -15 for row in services)
    return {"responses": results, "services": services}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    out = parser.parse_args().out.resolve()
    assert out.is_relative_to(WAVE)
    result = verify(out)
    (out / "verification.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(result["status"], len(result["commands"]), len(result["denials"]))
