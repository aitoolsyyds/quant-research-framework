"""Compare original and candidate Portal GETs over the same actual local 05 receipt."""
from argparse import ArgumentParser
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from difflib import unified_diff
from hashlib import sha256
import json
from pathlib import Path
import re
import selectors
import shutil
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
OS = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
MODULE = "domains/historical_performance/close_observation.py"
SCRIPT = "apps/web/research-close.js"
LIVE = OS / "local"
RECEIVED = "2026-12-08T05:23:50.067668Z"
REGISTERED = "2026-12-08T05:57:34.992972Z"
OPEN_DAY = "2026-12-08"
PREVIOUS_DAY = "2026-12-07"
OBS = "/api/research-close-observation"
LAUNCH = """
import runpy
import sys
from pathlib import Path
candidate = Path(sys.argv.pop(1))
from domains.historical_performance import close_observation
exec(compile(candidate.read_bytes(), str(candidate), "exec"), close_observation.__dict__)
runpy.run_path("serve.py", run_name="__main__")
"""


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def earlier(at):
    return (datetime.fromisoformat(at) - timedelta(microseconds=1)).isoformat()


@contextmanager
def app(directory, candidate=False, bad_db=False):
    directory.mkdir(parents=True)
    quotes = directory / "data_support"
    quotes.mkdir()
    state = quotes / "quote_batches.sqlite3"
    if bad_db:
        state.write_bytes(b"damaged private file")
    else:
        shutil.copyfile(LIVE / "data_support/quote_batches.sqlite3", state)
    boot = (["-c", LAUNCH, str(HERE / "close_observation.py")] if candidate else [str(OS / "serve.py")])
    argv = [sys.executable, "-B", "-u", *boot, "--port", "0", "--state-dir", str(directory)]
    with subprocess.Popen(argv, cwd=OS, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        try:
            with selectors.DefaultSelector() as ready:
                ready.register(child.stdout, selectors.EVENT_READ)
                require(bool(ready.select(timeout=10)), "ORIGINAL_PORTAL_START_TIMEOUT")
                banner = child.stdout.readline()
            address = re.search(r"http://127\.0\.0\.1:\d+", banner)
            require(address is not None, "ORIGINAL_PORTAL_START_FAILED")
            yield address[0]
        finally:
            child.terminate()
            child.communicate(timeout=10)


def get(address, route, **fields):
    query = "?" + urlencode(fields) if fields else ""
    try:
        with build_opener(ProxyHandler({})).open(address + route + query, timeout=12) as response:
            return response.status, response.read().decode()
    except HTTPError as error:
        return error.code, error.read().decode()


def observation(address, **fields):
    status, raw = get(address, OBS, **fields)
    return status, json.loads(raw)


def emit_patch():
    parts = []
    for relative in (MODULE, SCRIPT):
        canonical, candidate = OS / relative, HERE / Path(relative).name
        parts.extend(unified_diff(canonical.read_text().splitlines(keepends=True),
                                  candidate.read_text().splitlines(keepends=True),
                                  fromfile="a/" + relative, tofile="b/" + relative))
    (HERE / "portal-05-receipts.patch").write_text("".join(parts))


def audit(out):
    pins = [OS / MODULE, OS / SCRIPT, LIVE / "policies.sqlite3", LIVE / "data_support/quote_batches.sqlite3"]
    before = {str(path): sha(path) for path in pins}
    now = datetime.now(timezone.utc).isoformat()
    pre_market = datetime.fromisoformat(now) < datetime.fromisoformat("2026-12-08T21:00:00Z")
    want = "awaiting_market_close" if pre_market else "awaiting_registered_05_receipt"
    with app(out / "original") as original:
        archived = observation(original, date=PREVIOUS_DAY, reported_at=now)
        missing = observation(original, date=OPEN_DAY, reported_at=now)
        baseline_live = observation(original, view="current")
        require(archived[0] == 200 and archived[1]["quotes"]["received_at"] == RECEIVED
                and archived[1]["quotes"]["session_row_count"] == 2, "ORIGINAL_12_07_ARCHIVE_CHANGED")
        require(missing == (404, {"error": "CURRENT_CLOSE_OBSERVATION_NOT_FOUND"})
                and baseline_live[0] == 200 and "market_session" not in baseline_live[1],
                "ORIGINAL_ROUTE_ALREADY_EXPOSES_DYNAMIC_RECEIPTS")
    with app(out / "candidate", candidate=True) as candidate:
        old = observation(candidate, date=PREVIOUS_DAY, reported_at=now)
        today = observation(candidate, date=OPEN_DAY, reported_at=now)
        fresh = observation(candidate, view="current")
        original_anchor_before = observation(candidate, date="2026-12-04", reported_at=earlier(REGISTERED))
        original_anchor_at = observation(candidate, date="2026-12-04", reported_at=REGISTERED)
        earliest = observation(candidate, date="2026-12-04", reported_at="2026-12-04T20:59:59Z")
        future_cutoff = observation(candidate, date=OPEN_DAY, reported_at="2099-12-01T00:00:00Z")
        out_of_scope = observation(candidate, date="2026-11-05", reported_at=now)
        legacy_week_status, _ = get(candidate, "/api/research-close", strategy="mom12m", period="week",
                                    date="2026-12-07", reported_at=now)
        require(old == archived, "CANDIDATE_CHANGED_ARCHIVED_12_07_BYTES")
        require(today[0] == fresh[0] == 200 and today[1]["quotes"]["status"] == want
                and fresh[1]["market_session"]["status"] == want and today[1]["verified_close"] is None,
                "CANDIDATE_TODAY_STATUS_CHANGED")
        if pre_market:
            require(fresh[1]["last_closed_quotes"]["date"] == PREVIOUS_DAY
                    and fresh[1]["last_closed_quotes"]["status"] == "received"
                    and fresh[1]["last_closed_quotes"]["received_at"] == RECEIVED
                    and fresh[1]["last_closed_quotes"]["registered_at"] == REGISTERED
                    and fresh[1]["last_closed_quotes"]["session_row_count"] == 2, "CANONICAL_12_07_NATIVE_05_VISIBILITY_MISSING")
        require(earliest[1]["quotes"]["status"] == "awaiting_market_close"
                and original_anchor_before[1]["quotes"]["status"] == "awaiting_registered_05_receipt"
                and original_anchor_at[1]["quotes"]["status"] == "received"
                and original_anchor_at[1]["quotes"]["registered_at"] == REGISTERED
                and original_anchor_at[1]["quotes"]["session_row_count"] == 2, "CANONICAL_RECEIPT_REGISTRATION_CLOCK_CHANGED")
        require(future_cutoff == (400, {"error": "CURRENT_CLOSE_OBSERVATION_FUTURE_CUTOFF"})
                and out_of_scope == (404, {"error": "CURRENT_CLOSE_OBSERVATION_NOT_FOUND"})
                and legacy_week_status == 404, "UNSUPPORTED_QUERY_CONTRACT_CHANGED")
        display = subprocess.run(
            ["node", str(HERE / "display-test.cjs"), str(HERE / "research-close.js"), candidate, now, want],
            text=True, capture_output=True, cwd=HERE, timeout=15)
        require(display.returncode == 0, f"CLIENT_DOM_PRESENTATION_NOT_REPLAYED {display.stderr}")
        view = json.loads(display.stdout)
    with app(out / "damaged_canonical_05_copy", candidate=True, bad_db=True) as damaged:
        damaged_day = observation(damaged, date="2026-12-04", reported_at=now)
        damaged_current = observation(damaged, view="current")
        require(damaged_day == (503, {"error": "CURRENT_CLOSE_OBSERVATION_UNAVAILABLE"})
                and damaged_current[0] == 200 and damaged_current[1]["status"] == baseline_live[1]["status"]
                and damaged_current[1]["last_closed_quotes"]["status"] == "unavailable", "DAMAGED_05_CONCEALED_OR_BLOCKED_03")
    require(before == {str(path): sha(path) for path in pins}, "CANONICAL_FILES_CHANGED_DURING_TEST")
    results = {
        "status": "CANDIDATE_NATIVE_PORTAL_GETS_READ_REAL_05_AND_WAIT_ACTUAL_CURRENT",
        "actual_checked_at": now, "original": {"actual_archive_12_07": archived, "today_404": missing, "live": baseline_live},
        "candidate": {"actual_archive_12_07": old, "scheduled_today": today, "current_with_05": fresh,
                      "original_12_04_before_close": earliest, "actual_05_before_registration": original_anchor_before,
                      "actual_05_exact_registration": original_anchor_at, "future_cutoff": future_cutoff,
                      "past_outside_calendar": out_of_scope, "legacy_week_http": legacy_week_status,
                      "damaged_private_05_dated": damaged_day, "damaged_private_05_current": damaged_current},
        "actual_client_js_on_loopback_fetch_dom_fixture": view,
        "protected_canonical_sources": before, "production_service_touched": False, "formal_writes": 0,
        "outbound_network_calls": 0, "notifications": 0,
    }
    out_file = out / "RESULT.json"
    out_file.write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"path": str(out_file), "sha256": sha(out_file)}, ensure_ascii=False))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    out = args.output.resolve()
    require(out.is_relative_to(HERE) and out != HERE and not out.exists(), "ISOLATED_NEW_OUTPUT_REQUIRED")
    out.mkdir()
    audit(out)
    emit_patch()


if __name__ == "__main__":
    main()
