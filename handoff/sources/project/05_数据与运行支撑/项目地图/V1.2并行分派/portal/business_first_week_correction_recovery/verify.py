"""Resume an interrupted late-price correction with the original due worker and Portal."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import json
import os
import re
import select
import shutil
import signal
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
WAVE = HERE.parent / "wave32"
ORIGINAL = WAVE / "moderator_canonical_rerun/state_rebalance"
DAY = "2021-11-22"
FOLLOWING = "2021-11-23"
END = "2021-11-28"


def read(p):
    return json.loads(p.read_bytes())


def write(p, value):
    p.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def digest(p):
    return sha256(p.read_bytes()).hexdigest()


def databases(folder):
    return {item.name: digest(item) for item in sorted(folder.glob("*.sqlite3"))}


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def previous(at):
    return (datetime.fromisoformat(at) - timedelta(microseconds=1)).isoformat().replace("+00:00","Z")


def worker(action, state, *args):
    entry = WAVE / "moderator_canonical_week_entry.py"
    spec = spec_from_file_location("_original_sealed_week_fixture", entry)
    controls = module_from_spec(spec)
    spec.loader.exec_module(controls)
    controls.WAVE = HERE
    native = controls.native
    registry = state / "isolated_registry.json"
    native.REGISTRY, native.REGISTRY_SHA = registry, digest(registry)
    controls.synthetic_feed(state / "synthetic_quotes.json", registry)
    if action == "serve":
        from serve import main
        sys.argv = ["serve.py", "--port", "0", "--state-dir", str(state)]
        return main()

    from domains.historical_performance import managed_batch_close, managed_close_due
    if action == "interrupt":
        actual = managed_batch_close.publish

        def published(*values, **kwargs):
            row = actual(*values, **kwargs)
            if row["session_date"] == DAY:
                print(json.dumps({"at": now(), "pid": os.getpid(), "daily": row}, ensure_ascii=False), flush=True)
                os.kill(os.getpid(), signal.SIGKILL)
            return row

        managed_batch_close.publish = published
    sys.argv = ["managed_close_due", "--state-dir", str(state), "--as-of", args[0], "--isolated-batch-control"]
    return managed_close_due.main()


@contextmanager
def server(out, state, label):
    args = [sys.executable, "-B", "-u", str(__file__), "serve", str(state)]
    with (out/(label+".stderr")).open("x") as err:
        proc = subprocess.Popen(args, cwd=PORTAL, stdout=subprocess.PIPE, stderr=err, text=True)
        try:
            assert select.select([proc.stdout], [], [], 15)[0]
            match = re.fullmatch(r"Investment OS: (http://127\.0\.0\.1:[0-9]+)/apps/web/\n", proc.stdout.readline())
            assert match
            yield match[1], proc.pid
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=8)


def query(url, run, cut, week=True, day=DAY):
    route = "/api/research-close?" + urlencode({"strategy": "mom12m", "period": "week" if week else "day",
                                                "date": day, "managed_run": run, "reported_at": cut})
    http = build_opener(ProxyHandler({}))
    try:
        with http.open(url+route, timeout=12) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)


def invoke(out, state, mode, cut, label, expected):
    argv = [sys.executable, "-B", "-u", str(__file__), mode, str(state), cut]
    proc = subprocess.Popen(argv, cwd=PORTAL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = proc.communicate(timeout=40)
    record = {"argv": argv, "pid": proc.pid, "exit": proc.returncode, "stderr": stderr.decode()}
    write(out/(label+".wait.json"), record)
    (out/(label+".stdout")).write_bytes(stdout)
    assert proc.returncode == expected and not stderr, (record, stdout.decode())
    return json.loads(stdout), record


def run(out):
    out.mkdir()
    state = out / "state"
    before = databases(ORIGINAL)
    shutil.copytree(ORIGINAL, state)
    registry = state / "isolated_registry.json"
    approval = read(registry)
    run_id, = approval["runs"]
    # Freeze the original historical sessions through the test week's last close.
    base = approval["calendar"]
    authority = read(PROJECT / base["authority"]["path"])
    schedule = read(PROJECT / base["schedule"]["path"])
    assert schedule["authority"] == authority and schedule["source_sha256"] == base["authority"]["sha256"]
    authority["end"] = END
    authority["holidays"] = {k:v for k,v in authority["holidays"].items() if k <= END}
    authority["early_closes"] = {k:v for k,v in authority["early_closes"].items() if k <= END}
    authority_path, schedule_path = out/"bounded_authority.json", out/"bounded_schedule.json"
    write(authority_path, authority)
    schedule.update(authority=authority, source_sha256=digest(authority_path), trading_with_anchors={
        key:value for key,value in schedule["trading_with_anchors"].items() if key <= END})
    write(schedule_path, schedule)
    approval["calendar"] = base | {
        "authority": {"path": str(authority_path.relative_to(PROJECT)), "sha256": digest(authority_path)},
        "schedule": {"path": str(schedule_path.relative_to(PROJECT)), "sha256": digest(schedule_path)}}
    write(registry, approval)

    def week_version(body):
        return body["period_version"]["sha256"]

    with server(out, state, "initial") as (url, initial_pid):
        old_at = now()
        status, old = query(url, run_id, old_at)
        assert status == 200 and old["status"] == "ready", old
        old_daily = {day: query(url, run_id, old_at, week=False, day=day)[1]["managed_close"]
                     for day in (DAY, FOLLOWING)}
        source = state/"synthetic_quotes.json"
        quotes = read(source)
        received = now()
        quotes[DAY].append({"registered_at": received, "price": "11.901337"})
        write(source, quotes)
        assert week_version(query(url,run_id,received)[1]) == week_version(old)
        cut = now()
        interrupted, wait = invoke(out, state, "interrupt", cut, "interrupt", -signal.SIGKILL)
        assert wait["pid"] == interrupted["pid"]
        first = interrupted["daily"]
        crash_at = first["registered_at"]
        assert first["supersedes"] == old_daily[DAY]["receipt_id"] and first["revision"] == old_daily[DAY]["revision"]+1
        code, split = query(url, run_id, crash_at)
        assert code == 409 and split["error"] == "MANAGED_WEEK_OPENING_NAV_CONTRACT_MISMATCH", split
        assert query(url,run_id,crash_at,week=False,day=FOLLOWING)[1]["managed_close"] == old_daily[FOLLOWING]
        assert week_version(query(url,run_id,previous(crash_at))[1]) == week_version(old)
        assert query(url,run_id,old_at)[1] == old

    restored, _ = invoke(out, state, "resume", cut, "resume", 3)
    assert restored["status"] == "calendar_not_covered" and restored["errors"] == [], restored
    selected = {row["session_date"]: row for row in restored["sessions"]}
    assert selected[DAY]["daily_report"]["receipt_id"] == first["receipt_id"]
    second = selected[FOLLOWING]["daily_report"]
    assert (second["supersedes"], second["revision"]) == (
        old_daily[FOLLOWING]["receipt_id"], old_daily[FOLLOWING]["revision"]+1)
    assert second["registered_at"] > crash_at
    # The direct as-of read above still retains the mixed cutoff. The due
    # summary should now expose the ready week after Tuesday's repair.
    assert selected[DAY]["status"] == "completed" and "reason" not in selected[DAY]
    assert selected[DAY]["week"] == selected[FOLLOWING]["week"]
    assert selected[FOLLOWING]["week"]["status"] == "ready"
    assert all(selected[day]["status"] == "completed" for day in (FOLLOWING, "2021-11-24", "2021-11-26"))
    assert databases(state)["policies.sqlite3"] == before["policies.sqlite3"]
    repaired = second["registered_at"]
    frozen = databases(state)
    repeat, _ = invoke(out, state, "resume", cut, "repeat", 3)
    assert repeat == restored and databases(state) == frozen
    with server(out,state,"reopen") as (url, reopened_pid):
        assert reopened_pid != initial_pid
        assert query(url,run_id,old_at)[1] == old
        assert query(url,run_id,crash_at) == (409,split)
        code, new = query(url,run_id,repaired)
        assert code == 200 and new["status"] == "ready", new
        assert week_version(new) != week_version(old) and new["metrics"] == old["metrics"]
        assert new["ledger_snapshot_id"] == old["ledger_snapshot_id"]
        assert new["source_ready_at_utc"] == repaired
        assert query(url,run_id,repaired)[1] == new
    assert databases(state) == frozen and databases(ORIGINAL)==before
    result = {"status":"ORIGINAL_DUE_WORKER_RECOVERED_ADJACENT_CORRECTION_AFTER_KILL",
              "scope":"private XNYS 2021 Thanksgiving week; synthetic quotation correction",
              "original_phase":"ready","changed_quote_day":DAY, "repair_day": FOLLOWING,
              "quote_received_at":received,"mixed_cutoff":crash_at,"new_version_first_visible":repaired,
              "mixed_response":split,"old_week":old,"new_week":new,
              "real_wait":wait,"no_03_writes": True,"retry_no_writes":True,
              "original_state_unchanged":True,"isolated_report_databases_reopened":[initial_pid,reopened_pid]}
    write(out/"RESULT.json",result)
    print(result["status"])


if __name__ == "__main__":
    if sys.argv[1] in {"serve", "interrupt", "resume"}:
        worker(sys.argv[1],Path(sys.argv[2]).resolve(),*sys.argv[3:])
    else:
        assert re.fullmatch(r"run-[a-z0-9-]+",sys.argv[1])
        run(HERE/sys.argv[1])
