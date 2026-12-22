"""Verify the original due worker and original inbox HTTP around private delivery failures."""
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import ProxyHandler, build_opener

HERE = Path(__file__).resolve().parent
PORTAL = HERE.parent
LANES = PORTAL.parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
WEEK = PORTAL / "business_first_week_correction_recovery/run-003/state"
CURRENT = PORTAL / "current_close_03_exact_approval_dec08_candidate/run-moderator-001/control"
OLD = LANES / "execution/wave15/moderator_recheck/host_state"
DB = "managed_close_inbox.sqlite3"
PATH = "/apps/web/research-close-local-inbox"
REPORT = "/api/research-close"
OPENER = build_opener(ProxyHandler({}))
MERGED = False


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    return sha256(path.read_bytes()).hexdigest()


def now():
    return datetime.now(timezone.utc).isoformat()


def write(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)


def bootstrap(state, flavor, scenario, action):
    sys.path.insert(0, str(ENGINE))
    from domains.user_config import managed_close
    from domains.historical_performance import close_inbox, managed_close_due
    if scenario == "week":
        source = PORTAL / "wave32/moderator_canonical_week_entry.py"
        spec = spec_from_file_location("_local_inbox_prior_week_controls", source)
        fixture = module_from_spec(spec)
        spec.loader.exec_module(fixture)
        fixture.WAVE = HERE
        registry = state / "isolated_registry.json"
        fixture.synthetic_feed(state / "synthetic_quotes.json", registry)
    else:
        registry = state / "registry-main.json"
    managed_close.REGISTRY, managed_close.REGISTRY_SHA = registry, pin(registry)
    if flavor in {"new", "native"}:
        if flavor == "native":
            from domains.historical_performance import managed_local_notice as notice
        else:
            def load(name, path, module=None):
                spec = spec_from_file_location(name, path)
                if module is None:
                    module = module_from_spec(spec)
                    sys.modules[name] = module
                exec(compile(path.read_bytes(), str(path), "exec"), module.__dict__)
                return module

            domain = "domains.historical_performance"
            name = "managed_local_notice"
            # Use the native module pathname for the canonical state guard.
            from domains import historical_performance
            candidate_path = HERE / f"{name}.py"
            spec = spec_from_file_location(f"{domain}.{name}", candidate_path)
            notice = module_from_spec(spec)
            notice.__file__ = str(ENGINE / "domains/historical_performance" / candidate_path.name)
            sys.modules[spec.name] = notice
            setattr(historical_performance, name, notice)
            load(spec.name, candidate_path, notice)
            for module in (close_inbox, managed_close_due):
                name = module.__name__.split(".")[-1]
                load(module.__name__, HERE / f"{name}.py", module)
        if action == "interrupt":
            register = notice.register

            def killed_after_commit(*args, **kwargs):
                result = register(*args, **kwargs)
                if result["status"] == "received":
                    print(json.dumps(result, ensure_ascii=False), flush=True)
                    os.kill(os.getpid(), signal.SIGKILL)
                return result
            notice.register = killed_after_commit
        if action == "prepare_mixed_week":
            from datetime import date
            from domains.data_support import close_batches
            from domains.historical_performance import managed_batch_close, managed_week
            run, = read(registry)["runs"]
            before = managed_week.read(state, run, "mom12m", date.fromisoformat("2021-11-22"), now())
            assert before["status"] == "ready"
            path = state / "synthetic_quotes.json"
            quotes = read(path)
            quotes["2021-11-22"].append({"registered_at": now(), "price": "11.923337"})
            path.write_text(json.dumps(quotes))
            source = close_batches.authority()["source_id"]
            report = managed_batch_close.publish(state, source, run, "2021-11-22", now(), isolated=True, native_as_of=now())
            deliveries = notice.deliver(state, [{"source_run_id": run, "strategy": "mom12m",
                                                 "session_date": "2021-11-22", "daily_report": report,
                                                 "week": before}], isolated=True)
            print(json.dumps(deliveries, ensure_ascii=False), flush=True)
            return
        if action == "stale_version":
            run, = read(registry)["runs"]
            outcome = notice.register(state, (run, "wave22-isolated-stock-control", "day", "2026-12-08"),
                                      "0" * 64, True)
            print(json.dumps(outcome, ensure_ascii=False), flush=True)
            return
    if action == "serve":
        from serve import main
        sys.argv = ["serve.py", "--port", "0", "--state-dir", str(state),
                    "--research-close-worker-db", str(OLD / "worker_state/worker.sqlite3"),
                    "--research-close-inbox-db", str(OLD / "inbox.sqlite3")]
        return main()
    as_of = sys.argv[-1]
    sys.argv = ["managed_close_due", "--state-dir", str(state), "--as-of", as_of, "--isolated-batch-control"]
    return managed_close_due.main()


def command(state, flavor, scenario, action, at=None):
    return [sys.executable, "-I", "-B", "-u", str(Path(__file__).resolve()), "child",
            str(state), flavor, scenario, action, *(("as-unused",) if at is None else (at,))]


def run_due(out, state, scenario, label, *, flavor=None, action="run", at=None, exit_code=0):
    argv = command(state, flavor or ("native" if MERGED else "new"), scenario, action, at or now())
    child = subprocess.Popen(argv, cwd=ENGINE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = child.communicate(timeout=65)
    (out / f"{label}.stdout").write_bytes(stdout)
    (out / f"{label}.stderr").write_bytes(stderr)
    log = {"argv": argv, "pid": child.pid, "exit": child.returncode}
    write(out / f"{label}.wait.json", log)
    assert child.returncode == exit_code and not stderr, (label, log, stderr.decode(), stdout[:800])
    return json.loads(stdout), log


@contextmanager
def portal(out, state, label, scenario, flavor=None):
    argv = command(state, flavor or ("native" if MERGED else "new"), scenario, "serve")
    with (out / f"{label}.stderr").open("x") as stream:
        child = subprocess.Popen(argv, cwd=ENGINE, stdout=subprocess.PIPE, stderr=stream, text=True)
        try:
            assert select.select([child.stdout], [], [], 15)[0]
            url = child.stdout.readline()
            result = re.fullmatch(r"Investment OS: (http://127\.0\.0\.1:[0-9]+)/apps/web/\n", url)
            assert result, url
            yield result[1], child.pid
        finally:
            if child.poll() is None:
                child.terminate()
            child.wait(timeout=10)


def http(base, path, **params):
    with OPENER.open(base + path + ("?" + urlencode(params) if params else ""), timeout=30) as response:
        assert response.status == 200
        return response.read()


def inbox(out, origin, label):
    data = http(origin, PATH)
    (out / f"{label}.html").write_bytes(data)
    html = data.decode()
    assert "<dd>33</dd>" in html, label
    links = [item.replace("&amp;", "&") for item in re.findall(r'href="([^"]+)">查看同源报表</a>', html)]
    return html, links


def linked_reports(origin, urls):
    result = {}
    for url in urls:
        query = dict((k, values[0]) for k, values in parse_qs(urlsplit(url).fragment.partition("?")[2]).items())
        query["strategy"] = query.pop("managed_strategy")
        body = json.loads(http(origin, REPORT, **query))
        assert body["date"] == query["date"] and body["period"] == query["period"] and body["status"] == "ready"
        result[(body["period"], body["date"])] = {
            "report": body["original_report"]["report_id"], "ledger": body["ledger_snapshot_id"],
            "upper": body["ledger_event_upper_seq"], "published_as_of": query["reported_at"],
        }
    assert len(result) == len(urls)
    return {"/".join(key): value for key, value in result.items()}


def prepare(out, name, source, authority=None):
    state = out / name
    shutil.copytree(source, state)
    if authority:
        shutil.copyfile(authority, state / "registry-main.json")
    return state


def store_rows(state):
    path = state / DB
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
        return [json.loads(body) for body, in db.execute("SELECT body FROM portal_records ORDER BY id")]


def main(out):
    protected = [OLD / "inbox.sqlite3", OLD / "worker_state/worker.sqlite3",
                 ENGINE / "local/data_support/quote_batches.sqlite3", ENGINE / "local/policies.sqlite3",
                 WEEK / "admitted_history.sqlite3", CURRENT / "state/admitted_history.sqlite3"]
    seals = {str(path): pin(path) for path in protected}
    real = prepare(out, "real_marks", CURRENT / "state", CURRENT / "registry-main.json")
    if MERGED:
        prior = HERE / "run-moderator-premerge"
        genuine = read(prior / "real_marks_original.stdout")
        pid = read(prior / "RESULT.json")["actual_05_dec08_isolated_03"]["portal_pids"][0]
    else:
        genuine, _ = run_due(out, real, "current", "real_marks_original", flavor="old", exit_code=0)
        assert len(genuine["sessions"]) == 1 and genuine["sessions"][0]["daily_report"]
        assert genuine["sessions"][0]["week"]["status"] == "not_yet_reported" and not (real / DB).exists()
        with portal(out, real, "real_original", "current", "old") as (origin, pid):
            assert inbox(out, origin, "real_marks_original")[1] == []

    unavailable = real / DB
    with sqlite3.connect(unavailable) as lock:
        lock.execute("BEGIN EXCLUSIVE")
        failed, _ = run_due(out, real, "current", "real_marks_delivery_busy", exit_code=3)
        assert failed["local_inbox_delivery"][0]["status"] == "pending", failed
    restored, _ = run_due(out, real, "current", "real_marks_recovered")
    assert len(restored["local_inbox_delivery"]) == 1
    daily = restored["local_inbox_delivery"][0]
    assert daily["status"] == "received" and daily["receipt"]["notice"]["period"] == "day"
    assert daily["receipt"]["notice"]["report_id"] == genuine["sessions"][0]["daily_report"]["report_id"]
    with portal(out, real, "real_restored", "current") as (origin, real_pid):
        _, routes = inbox(out, origin, "real_marks_recovered")
        linked = linked_reports(origin, routes)
        assert len(linked) == 1 and "day/2026-12-08" in linked

    stale = None
    if MERGED:
        saved = store_rows(real)
        stale, _ = run_due(out, real, "current", "stale_source_version", action="stale_version", exit_code=0)
        assert stale["status"] == "pending" and stale["reason"] == "MANAGED_NOTICE_SOURCE_VERSION_CHANGED"
        assert saved == store_rows(real)

    week = prepare(out, "ready_week", WEEK)
    cutoff = now()
    finished, pending = run_due(out, week, "week", "week_interrupted", action="interrupt", at=cutoff,
                               exit_code=-signal.SIGKILL)
    assert finished["status"] == "received" and store_rows(week) == [finished["receipt"]]
    with portal(out, week, "interrupted", "week") as (origin, killed_view_pid):
        _, partial = inbox(out, origin, "week_after_kill")
        assert len(partial) == 1
    recovered, _ = run_due(out, week, "week", "week_restart", at=cutoff, exit_code=3)
    statuses = [row["status"] for row in recovered["local_inbox_delivery"]]
    assert statuses.count("already_received") == 1 and statuses.count("received") == 5, statuses
    rows = store_rows(week)
    assert len(rows) == 6 and sum(row["notice"]["period"] == "week" for row in rows) == 1
    stable = pin(week / DB)
    repeat, _ = run_due(out, week, "week", "week_repeat", at=cutoff, exit_code=3)
    assert len(repeat["local_inbox_delivery"]) == 6 and all(r["status"] == "already_received" for r in repeat["local_inbox_delivery"])
    assert store_rows(week) == rows and pin(week / DB) == stable
    with portal(out, week, "week_before_reopen", "week") as (origin, first_pid):
        _, links_before = inbox(out, origin, "week_recovered")
        before = linked_reports(origin, links_before)
    with portal(out, week, "week_reopened", "week") as (origin, next_pid):
        _, links_after = inbox(out, origin, "week_reopened")
        assert first_pid != next_pid and links_after == links_before
        assert linked_reports(origin, links_after) == before
        assert len(before) == 6
        for item in rows:
            original_04 = item["notice"]
            key = original_04["period"] + "/" + original_04["date"]
            assert before[key] == {"report": original_04["report_id"], "ledger": original_04["ledger_snapshot_id"],
                                  "upper": original_04["ledger_event_upper_seq"],
                                  "published_as_of": original_04["report_available_at"]}
        # A locally rehashed invented source ledger still fails against the original 04 input.
        filename = week / DB
        pre_fault = filename.read_bytes()
        with sqlite3.connect(filename) as db:
            row = next(row for row in rows if row["notice"]["period"] == "week")
            old_id = row["event_id"]
            row = json.loads(json.dumps(row))
            row["notice"]["ledger_snapshot_id"] = "0" * 64
            def stable_json(value):
                return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
            row["event_id"] = sha256(stable_json(row["notice"]).encode()).hexdigest()
            payload = stable_json(row)
            db.execute("UPDATE portal_records SET id=?,body=?,digest=? WHERE id=?",
                       (row["event_id"], payload, sha256(payload.encode()).hexdigest(), old_id))
        try:
            invalid, invalid_links = inbox(out, origin, "week_rehashed_wrong_ledger")
            assert not invalid_links and "受管运行收件暂不可核验" in invalid
        finally:
            restored_path = filename.with_suffix(".restore")
            restored_path.write_bytes(pre_fault)
            restored_path.replace(filename)
        assert inbox(out, origin, "week_authority_restored")[1] == links_before
    mixed = prepare(out, "mixed_week", WEEK)
    correction, _ = run_due(out, mixed, "week", "concurrent_correction", action="prepare_mixed_week")
    assert len(correction) == 2 and correction[0]["status"] == "received"
    assert correction[1]["status"] == "pending" and correction[1]["period"] == "week"
    assert correction[1]["reason"] == "MANAGED_WEEK_OPENING_NAV_CONTRACT_MISMATCH"
    assert len(store_rows(mixed)) == 1
    repaired, _ = run_due(out, mixed, "week", "concurrent_correction_retry", exit_code=3)
    next_week, = [r for r in repaired["local_inbox_delivery"]
                  if r.get("receipt", {}).get("notice", {}).get("period") == "week"]
    assert next_week["status"] == "received" and len(store_rows(mixed)) == 6
    assert next_week["receipt"]["notice"]["version"] != correction[1]["version"]
    assert {str(path): pin(path) for path in protected} == seals
    return {"status": "NATIVE_DUE_MANAGED_DAILY_AND_WEEKLY_LOCAL_INBOX_RECOVERED",
            "at": now(), "canonical_modules_used": MERGED, "stale_source_version": stale,
            "original_historical_wmt_count_preserved": 33,
            "actual_05_dec08_isolated_03": {"old_due_without_notice": genuine["sessions"][0]["daily_report"],
                "locked_receiver": failed["local_inbox_delivery"], "recovered": daily, "http_native_same_report": linked,
                "weekly_report_unavailable_sessions": genuine["sessions"][0]["week"]["missing_sessions"],
                "portal_pids": [pid, real_pid]},
            "complete_synthetic_historical_week": {"process_exit_after_first_receipt": pending,
                "durable_initial_count": len(partial), "recovered_and_repeat": [statuses, ["already_received"] * 6],
                "real_daily_five_week_one": before, "rehashed_wrong_ledger_rejected_and_same_http_recovered": True, "same_latest_receipts_after_reopen": len(rows),
                "verified_portal_pids": [killed_view_pid, first_pid, next_pid]},
            "already_selected_week_became_mixed": {"initial": correction, "recovered_new_week": next_week},
            "original_libraries_protected_sqlite": seals, "external_deliveries": 0, "canonical_writes": 0}


if __name__ == "__main__":
    if sys.argv[1] == "child":
        bootstrap(Path(sys.argv[2]), *sys.argv[3:6])
    else:
        label = sys.argv[1]
        MERGED = sys.argv[2:] == ["--canonical"]
        assert MERGED or len(sys.argv) == 2
        out = HERE / label
        assert out.parent == HERE and out.name.startswith("run-")
        out.mkdir()
        write(out / "RESULT.json", main(out))
        print(out / "RESULT.json")
