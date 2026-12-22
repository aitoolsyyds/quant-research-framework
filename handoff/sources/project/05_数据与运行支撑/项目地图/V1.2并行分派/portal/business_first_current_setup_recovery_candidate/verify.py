"""Exercise the native Portal using genuine read-only inputs and a private fault/recovery mirror."""
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import select
import shutil
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
REGISTRY = ENGINE / "domains/user_config/managed_close_registry.json"
STATE = ENGINE / "local"
OBS = "/api/research-close-observation"
PAGE = "/apps/web/research-history"
JS = "/apps/web/research-close.js"
REPORT = "/api/research-close"
CLOSED = "2026-12-08"
APPROVED_MARK = "2026-12-08T22:46:43.344531Z"
OPENER = build_opener(ProxyHandler({}))


def checksum(path):
    return sha256(path.read_bytes()).hexdigest()


def now():
    return datetime.now(timezone.utc).isoformat()


def private_server(state, authority_path, flavor):
    sys.path.insert(0, str(ENGINE))
    from domains.user_config import managed_close
    from domains.historical_performance import close_observation
    import serve

    managed_close.REGISTRY = authority_path
    if flavor == "candidate-pre-first-session":
        managed_close.REGISTRY_SHA = checksum(authority_path)
    if flavor.startswith("candidate"):
        # Preserve the native module path used to verify canonical calendar and archives.
        source = HERE / "close_observation.py"
        exec(compile(source.read_bytes(), str(source), "exec"), close_observation.__dict__)
        original_get = serve.PortalHandler.do_GET
        def get(handler):
            if handler.path == JS:
                return handler.send_body(200, "application/javascript", (HERE / "research-close.js").read_bytes())
            return original_get(handler)
        serve.PortalHandler.do_GET = get
    sys.argv = ["serve.py", "--port", "0", "--state-dir", str(state)]
    serve.main()


@contextmanager
def launch(out, state, mirror, label, flavor):
    argv = [sys.executable, "-I", "-B", "-u", str(Path(__file__).resolve()), "serve", str(state), str(mirror), flavor]
    with (out / (label + ".stderr")).open("x") as log:
        child = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=log, text=True, cwd=ENGINE)
        try:
            assert select.select([child.stdout], [], [], 15)[0]
            line = child.stdout.readline()
            match = re.fullmatch(r"Investment OS: (http://127\.0\.0\.1:[0-9]+)/apps/web/\n", line)
            assert match, line
            yield match[1], child.pid
        finally:
            if child.poll() is None:
                child.terminate()
            child.wait(timeout=10)


def request(origin, route, **kwargs):
    uri = origin + route + ("?" + urlencode(kwargs) if kwargs else "")
    try:
        with OPENER.open(uri, timeout=6) as result:
            return result.status, bytes(result.read())
    except HTTPError as error:
        with error:
            return error.code, bytes(error.read())


def body(origin, route, **kwargs):
    status, data = request(origin, route, **kwargs)
    return status, json.loads(data)


def dashboard(out, origin, label, **params):
    page, js = out / (label + ".html"), out / (label + ".js")
    http, data = request(origin, PAGE, **params)
    assert http == 200
    page.write_bytes(data)
    http, data = request(origin, JS)
    assert http == 200
    js.write_bytes(data)
    proc = subprocess.run(["node", str(HERE / "verify_js.mjs"), str(js), str(page), origin], cwd=ENGINE,
                          capture_output=True, text=True, timeout=15, check=True)
    return json.loads(proc.stdout)


def flip(path, value):
    replacement = path.with_suffix(".new")
    replacement.write_bytes(value)
    replacement.replace(path)


def result(out):
    canonical = [REGISTRY, STATE / "policies.sqlite3", STATE / "data_support/quote_batches.sqlite3"]
    initial = {str(path): checksum(path) for path in canonical}
    registry_bytes = REGISTRY.read_bytes()
    assert not json.loads(registry_bytes)["runs"]
    policy_file = canonical[1]
    with sqlite3.connect(policy_file.as_uri() + "?mode=ro", uri=True) as db:
        counts = dict(db.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind"))
    assert counts.get("config", 0) == counts.get("run", 0) == 0
    source_state = out / "state"
    (source_state / "data_support").mkdir(parents=True)
    local_policy = source_state / "policies.sqlite3"
    shutil.copyfile(policy_file, local_policy)
    shutil.copyfile(canonical[2], source_state / "data_support" / canonical[2].name)
    authority = out / "private-authority-copy.json"
    authority.write_bytes(registry_bytes)
    actual = {}
    for flavor in ("original", "candidate"):
        with launch(out, source_state, authority, flavor, flavor) as (origin, pid):
            code, status = body(origin, OBS, view="current")
            assert code == 200 and status["status"] == "no_approved_run" and status["runs"] == []
            first_read = dashboard(out, origin, flavor + "_live")
            assert first_read["requests"] == [OBS + "?view=current"]
            good_code, good = body(origin, OBS, date=CLOSED, reported_at=APPROVED_MARK)
            assert good_code == 200 and good["quotes"]["row_count"] == 2 and good["quotes"]["status"] == "received"
            if flavor == "candidate":
                assert status["run_setup"]["configuration_status"] == "missing_effective_usd"
                assert "资金及风控" in first_read["market"] and "期末结算截面" in first_read["market"]
                assert first_read["links"] == ["/apps/web/user-config"]
                assert request(origin, "/apps/web/user-config")[0] == 200
                archived = dashboard(out, origin, "fixed_as_of", decision_at=APPROVED_MARK)
                assert archived["requests"] == [] and archived["hidden"]
                old_db = source_state / "interrupted-policy.sqlite3"
                local_policy.rename(old_db)
                try:
                    config_fault = body(origin, OBS, view="current")
                    assert config_fault[0] == 200 and config_fault[1]["run_setup"]["configuration_status"] == "unavailable"
                    assert config_fault[1]["last_closed_quotes"] == status["last_closed_quotes"]
                finally:
                    old_db.rename(local_policy)
                current_config = body(origin, OBS, view="current")
                assert current_config[0] == 200 and current_config[1]["run_setup"] == status["run_setup"]
                actual["local_policy_read_recovered"] = {"initial_status": status["run_setup"],
                                                          "temporarily_unavailable": config_fault[1]["run_setup"],
                                                          "restored_status": current_config[1]["run_setup"]}
            else:
                assert "run_setup" not in status and "资金及风控" not in first_read["market"]
            # Keep the canonical registry pin while temporarily damaging only its private mirror.
            flip(authority, registry_bytes + b"\n")
            try:
                live_error = body(origin, OBS, view="current")
                input_error = body(origin, OBS, date="not-a-date", reported_at="bad")
                invalid_clock = body(origin, OBS, date=CLOSED, reported_at="missing-timezone")
            finally:
                flip(authority, registry_bytes)
            restored = body(origin, OBS, view="current")
            expected_error = (400, {"error": "INVALID_CURRENT_CLOSE_OBSERVATION_QUERY"})
            assert input_error == invalid_clock == expected_error
            assert live_error == (expected_error if flavor == "original" else
                                  (503, {"error": "CURRENT_CLOSE_OBSERVATION_UNAVAILABLE"}))
            assert restored[0] == 200 and restored[1]["status"] == "no_approved_run"
            assert restored[1]["last_closed_quotes"] == status["last_closed_quotes"]
            assert body(origin, OBS, date=CLOSED, reported_at=APPROVED_MARK) == (good_code, good)
            manual = {period: body(origin, REPORT, period=period, date=day, reported_at=now(), strategy="combined",
                                   managed_run="0" * 64)
                      for period, day in (("day", CLOSED), ("week", "2026-12-07"))}
            assert manual["day"] == (404, {"error": "MANAGED_CLOSE_NOT_REGISTERED"})
            assert manual["week"] == (404, {"error": "MANAGED_WEEK_RUN_NOT_APPROVED"})
            actual[flavor] = {"original_portal_pid": pid, "live_response": status, "rendered_live_status": first_read,
                              "manual_no_approved_run": manual, "valid_query_read_with_damaged_authority": live_error,
                              "invalid_query": invalid_clock, "same_process_after_restore": restored[1],
                              "actual_dec08_registered_05": good}
    # A synthetic approval marker exercises only the pre-first-session display. No ledger is opened.
    private_fixture = out / "isolated-pre-first-session-registry.json"
    fixture = json.loads(registry_bytes)
    fixture["runs"] = {"1" * 64: {"source_scope": "managed_current_close",
                                     "opening_baseline": {"session_date": CLOSED}}}
    private_fixture.write_text(json.dumps(fixture))
    with launch(out, source_state, private_fixture, "pre_first_session", "candidate-pre-first-session") as (origin, pid):
        future_code, future = body(origin, OBS, view="current")
        display = dashboard(out, origin, "pre_first_session_live")
        assert future_code == 200 and future["status"] == "approved_awaiting_first_close"
        assert future["date"] == CLOSED and future["runs"] == [] and "run_setup" not in future
        assert "等待其首个交易日收盘" in display["market"] and not display["links"]
        actual["isolated_pre_first_session_output"] = {"pid": pid, "status": future["status"], "rendered": display}
    assert actual["original"]["actual_dec08_registered_05"] == actual["candidate"]["actual_dec08_registered_05"]
    assert {str(path): checksum(path) for path in canonical} == initial
    assert checksum(local_policy) == initial[str(policy_file)]
    assert not (source_state / "historical_performance.sqlite3").exists()
    return {"status": "ACTUAL_CURRENT_NO_APPROVAL_CLEAR_AND_READ_RECOVERY_TESTED_IN_PRIVATE_PORTAL",
            "completed_at": now(), "canonical_records_read_only": counts, "canonical_digests_preserved": initial,
            "results": actual, "formal_run_approvals": 0, "external_deliveries": 0, "production_writes": 0}


if __name__ == "__main__":
    if sys.argv[1] == "serve":
        private_server(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4])
    else:
        label, = sys.argv[1:]
        out = HERE / label
        assert out.parent == HERE and out.name.startswith("run-")
        out.mkdir()
        with (out / "RESULT.json").open("x") as handle:
            print(json.dumps(result(out), ensure_ascii=False, indent=2), file=handle)
        print(out / "RESULT.json")
