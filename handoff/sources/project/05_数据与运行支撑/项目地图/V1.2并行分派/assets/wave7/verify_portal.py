"""Apply the ETF observation candidate to a mirror and verify real CLI and HTTP behavior."""
from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import file_digest, sha256
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import select
import shutil
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
MAP = Path("05_数据与运行支撑/项目地图")
LANES = MAP / "V1.2并行分派"
CONTROL = MAP / "V1.2中控联调"
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
DOMAIN = PORTAL / "domains/historical_performance"
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
OBSERVATION = LANES / "assets/wave6/wave6_verified_01/02_research_observation_candidate.json"
MARA = LANES / "research/wave14/mara_case.json"
AMTX = LANES / "research/wave17/amtx_managed_case.json"
PAGE = "/apps/web/admitted-research-history"
API = "/api/admitted-research-history"
ETF = API + "/etf-observations"
STOCK = API + "/research-annotations"
OLD_HISTORY = "/api/research-history/mom12m"


def require(value, label):
    if not value:
        raise AssertionError(label)


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def sha(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def references(obj):
    if isinstance(obj, dict):
        path = obj.get("path")
        if isinstance(path, str) and "sha256" in obj and (PROJECT / path).is_file():
            yield Path(path)
        for value in obj.values():
            yield from references(value)
    elif isinstance(obj, list):
        for value in obj:
            yield from references(value)


def stage(root):
    root.mkdir()
    bindings = {}

    def copy(path):
        source, target = PROJECT / path, root / path
        if target.exists():
            require(sha(target) == sha(source), f"MIRROR_COPY_CONFLICT {path}")
            return
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        bindings[str(path)] = sha(source)
        require(sha(target) == bindings[str(path)], f"MIRROR_COPY_MISMATCH {path}")

    for group in (PORTAL / "domains", PORTAL / "apps"):
        for path in (PROJECT / group).rglob("*"):
            if path.is_file() and "__pycache__" not in path.parts:
                copy(path.relative_to(PROJECT))
    for path in (PORTAL / "serve.py", *(NATIVE / name for name in
                 ("historical_portfolio.py", "historical_risk.py", "paper_ledger.py")),
                 LANES / "portal/history.py", LANES / "portal/performance.py", LANES / "research/real_handoff.py",
                 OBSERVATION, MARA, AMTX):
        copy(path)
    for retained in (OBSERVATION, MARA, AMTX):
        for path in set(references(read(PROJECT / retained))):
            copy(path)
    for row in read(PROJECT / DOMAIN / "sources.json"):
        base = CONTROL / row["directory"]
        copy(base / "history.sqlite3")
        copy(base / "portal_receipt.json")
    for path in (
        LANES / "research/RESULT.json", LANES / "research/run", LANES / "research/wave6",
        LANES / "research/wave8", LANES / "research/wave10", MAP / "V1.2_P1共用测试包_1.0.0",
        Path("01_投资目标与研究/V1.2判断卡制作"),
    ):
        destination = root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.symlink_to(PROJECT / path)
    for name in ("feedback.py", "admitted_routes.py"):
        require(sha(root / DOMAIN / name) == sha(HERE / "base" / name), f"CANONICAL_BASE_CHANGED:{name}")
    apply = subprocess.run(["git", "apply", str(HERE / "etf-observation.patch")], cwd=root,
                           capture_output=True, text=True, timeout=15)
    require(apply.returncode == 0, apply.stderr)
    for name in ("feedback.py", "admitted_routes.py", "etf_observation.py"):
        require(sha(root / DOMAIN / name) == sha(HERE / "candidate" / name), f"PATCH_READBACK_DIFFERS:{name}")
    return bindings


@contextmanager
def start_server(root, state, log):
    argv = [sys.executable, "-B", str(root / PORTAL / "serve.py"), "--state-dir", str(state), "--port", "0"]
    with log.open("w") as output:
        with subprocess.Popen(argv, cwd=root / PORTAL, stdout=subprocess.PIPE, stderr=output, text=True) as process:
            try:
                require(select.select([process.stdout], [], [], 15)[0], "PORTAL_START_TIMEOUT")
                listening = process.stdout.readline().strip()
                match = re.fullmatch("Investment OS: http://127.0.0.1:([0-9]+)/apps/web/", listening)
                require(match, f"PORTAL_START_FAILED:{listening}:{log.read_text()}")
                yield int(match[1])
            finally:
                process.terminate()
                process.wait(timeout=10)


def row_counts(database):
    if not database.exists():
        return {}
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        return dict(db.execute("SELECT kind, COUNT(*) FROM portal_records GROUP BY kind"))


def verify(root, out):
    results = {}
    state = out / "state"
    state.mkdir()
    receipt_db = state / "feedback_receipts.sqlite3"
    candidate = read(root / OBSERVATION)
    before_file = root / candidate["source_receipt"]["path"]
    approval_before = sha(root / PORTAL / "domains/user_config/research_packets.json")
    reference_mom = read(root / CONTROL / "historical_portal_run_001/portal_receipt.json")
    original_history_cutoff = reference_mom["feedback"]["feedback"]["available_at"]

    def call(label, module, tail, exit_code=0, reason=None):
        command = [sys.executable, "-B", "-m", module, *map(str, tail)]
        child = subprocess.run(command, cwd=root / PORTAL, capture_output=True, text=True, timeout=20)
        require(child.returncode == exit_code, (label, child.stdout, child.stderr))
        reply = json.loads(child.stdout)
        require(not reason or reply["reason"] == reason, (label, reply))
        results[label] = {"command": command, "exit_code": child.returncode, "body": reply}
        return reply

    def receive_args(state_dir, command, **flags):
        args = ["--state-dir", state_dir, command]
        for name, value in flags.items():
            args.extend(("--" + name.replace("_", "-"), value))
        return args

    def annotation(label, case_file, default_id):
        case = read(root / case_file)
        return call(label, "domains.historical_performance.feedback",
                    receive_args(state, "receive-research", case_id=case.get("case_id", default_id),
                                 card_id=case["card"]["card_id"],
                                 target_id=case["originating_02_research_target"]["target_id"]))

    def http(label, port, path, expected, *, method="GET", query=None):
        url = path + ("?" + urlencode(query) if query else "")
        with closing(HTTPConnection("127.0.0.1", port, timeout=8)) as client:
            client.request(method, url)
            with client.getresponse() as response:
                raw = response.read()
                kind = response.getheader("Content-Type", "")
                result = json.loads(raw) if raw and "application/json" in kind else raw.decode()
                require(response.status == expected, (label, response.status, result))
                if isinstance(result, str) and raw:
                    (out / f"{label}.html").write_text(result)
                results[label] = {"path": url, "method": method, "status": expected,
                                  "response": result if not isinstance(result, str) else {"file": f"{label}.html" if raw else None}}
                return result

    mara = annotation("stock_mara_register", MARA, "mara-mom12m-202105")
    amtx = annotation("stock_amtx_register", AMTX, "amtx-russell-reconstitution-short-term-202106")
    require(mara["status"] == amtx["status"] == "RESEARCH_EVIDENCE_ACCEPTED", "STOCK_CONTROL_RECEIPTS_FAILED")
    stock_before = sha(receipt_db)
    valid = {
        "case_id": candidate["case_id"], "candidate_sha256": sha(root / OBSERVATION),
        "source_receipt_sha256": sha(before_file), "security_id": "SHARADAR:118691",
        "listing_mic": "ARCX", "currency": "USD", "as_of": candidate["candidate_created_at_utc"],
    }

    def native(label, *, code=0, reason=None, **override):
        args = receive_args(state, "receive-etf-observation", **{**valid, **override})
        return call(label, "domains.historical_performance.feedback", args, code, reason)

    cutoff_candidate = datetime.fromisoformat(valid["as_of"])
    for label, field, value, error in (
        ("market_not_bound", "listing_mic", "XNAS", "ETF_OBSERVATION_MARKET_MISMATCH"),
        ("currency_not_bound", "currency", "AUD", "ETF_OBSERVATION_CURRENCY_MISMATCH"),
        ("security_not_bound", "security_id", "SHARADAR:1", "ETF_OBSERVATION_SECURITY_MISMATCH"),
        ("wrong_case", "case_id", "new-unlisted-case", "ETF_OBSERVATION_UNKNOWN"),
        ("candidate_hash_not_bound", "candidate_sha256", "0" * 64, "ETF_OBSERVATION_CANDIDATE_MISMATCH"),
        ("source_receipt_hash_not_bound", "source_receipt_sha256", "0" * 64, "ETF_OBSERVATION_RECEIPT_MISMATCH"),
        ("before_candidate_available", "as_of", (cutoff_candidate - timedelta(microseconds=1)).isoformat(),
         "ETF_OBSERVATION_NOT_YET_AVAILABLE"),
        ("future_reception_cutoff", "as_of", (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
         "ETF_OBSERVATION_CUTOFF_IN_FUTURE"),
    ):
        native(label, code=2, reason=error, **{field: value})
    require(sha(receipt_db) == stock_before, "REJECTED_INPUT_CHANGED_STOCK_RECEIPTS")

    with start_server(root, state, out / "before_portal.log") as port:
        require(http("no_etf_before_receive", port, ETF, 200)["items"] == [], "ETF_WAS_PUBLISHED_BEFORE_RECEIPT")
        before_history = http("baseline_stock_historical_report", port, OLD_HISTORY, 200,
                              query={"decision_at": original_history_cutoff})
        require(before_history["report"]["closing_nav"] == "769.62", "STOCK_NAV_BASELINE_FAILED")
        old_cutoff = max((mara["received_at"], amtx["received_at"]), key=datetime.fromisoformat)
        baseline = http("baseline_stock_annotations", port, STOCK, 200, query={"as_of": old_cutoff})
        require({row["symbol"] for row in baseline["items"]} == {"MARA", "AMTX"}, "STOCK_ANNOTATIONS_MISSING")
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(native, "02_receive_native_etf")
            second = pool.submit(native, "02_receive_native_etf_concurrent")
            row = first.result()
            require(second.result() == row, "CONCURRENT_RECEIPT_DOES_NOT_CONVERGE")
        require(row["status"] == "ETF_RESEARCH_OBSERVATION_ACCEPTED" and row["analysis_target"] is None
                and row["order_target"] is None and row["cohort_percentile"] is None
                and row["order_authorization"] is False, "ETF_RESEARCH_SCOPE_CHANGED")
        require(native("02_receive_idempotent") == row, "RETRY_RECORDED_NEW_RECEIPT")
        actual = row["received_at"]
        earlier = (datetime.fromisoformat(actual) - timedelta(microseconds=1)).isoformat()
        args = receive_args(state, "read-etf-observation", receipt_id=row["receipt_id"], as_of=earlier)
        call("02_cutoff_before_receipt", "domains.historical_performance.feedback", args, 2, "RESEARCH_RECEIPT_NOT_VISIBLE")
        args = receive_args(state, "read-etf-observation", receipt_id=row["receipt_id"], as_of=actual)
        require(call("02_at_receipt_read", "domains.historical_performance.feedback", args) == row, "02_READ_MISMATCH")
        query = {"as_of": actual, "receipt_id": row["receipt_id"]}
        require(http("http_available_current_etf", port, ETF, 200, query=query)["items"] == [row], "HTTP_READ_MISMATCH")
        http("http_historical_etf_hidden", port, ETF, 404, query={**query, "as_of": earlier})
        require(http("http_historical_list_no_etf", port, ETF, 200, query={"as_of": earlier})["items"] == [],
                "HISTORICAL_LIST_EXPOSED_ETF")
        old_page = http("http_historical_parent_page", port, PAGE, 200, query={"decision_at": earlier})
        require("ETF 研究观察" not in old_page and "AMTX" in old_page and "MARA" in old_page, "OLD_PAGE_SNAPSHOT_CHANGED")
        new_page = http("http_page_with_research_observation", port, PAGE, 200, query={"decision_at": actual})
        require(all(value in new_page for value in ("ETF 研究观察", "SPY", "ARCX", "USD", "13.02%",
                                                    "ETF 策略资格", "有效模拟风险版本", "可执行报价",
                                                    "源研究可用", "02 实际接收", "AMTX", "MARA")), "RESEARCH_FACTS_AND_GAPS_NOT_VISIBLE")
        http("http_write_is_blocked", port, ETF, 405, method="POST", query=query)
        http("http_head_is_supported", port, ETF, 200, method="HEAD", query=query)
        http("http_invalid_id_denied", port, ETF, 400, query={"receipt_id": "not-a-hash"})
        # Published stock history keeps its own fixed book and report when queried at the same time.
        require(http("stock_historical_report_after", port, OLD_HISTORY, 200,
                     query={"decision_at": original_history_cutoff}) == before_history, "STOCK_HISTORICAL_BEHAVIOR_CHANGED")
        require(http("stock_annotations_after_etf", port, STOCK, 200, query={"as_of": old_cutoff}) == baseline,
                "STOCK_ANNOTATIONS_CHANGED")
        policy_db = state / "policies.sqlite3"
        original_policy_db = sha(policy_db)
        envelope = out / "read_only_etf_receipt.json"
        write(envelope, row)
        call("03_research_receipt_rejected", "domains.user_config.replay",
             ["--policy-db", policy_db, "start", "--policy-scope", "value",
              "--packet", envelope, "--packet-sha256", sha(envelope)], 2, "HISTORICAL_PACKET_NOT_APPROVED")
        require(sha(policy_db) == original_policy_db and not (state / "admitted_history.sqlite3").exists(),
                "ETF_OBSERVATION_CREATED_FORMAL_03_OR_04_STATE")
    with start_server(root, state, out / "reopen_portal.log") as port:
        require(http("http_reopened_exact", port, ETF, 200, query=query)["items"] == [row],
                "REOPENED_ETF_CHANGED")
        require(http("http_reopened_stock_annotations", port, STOCK, 200, query={"as_of": old_cutoff}) == baseline,
                "REOPENED_STOCK_BEHAVIOR_CHANGED")
    require(row_counts(receipt_db) == {"01_research_annotation": 2, "etf_research_observation": 1},
            "DUPLICATE_OR_MISCLASSIFIED_RECORD")
    with closing(sqlite3.connect(receipt_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        require(db.execute("PRAGMA integrity_check").fetchone() == ("ok",), "DB_INTEGRITY")
    altered = out / "corrupt_state"
    shutil.copytree(state, altered)
    changed_db = altered / receipt_db.name
    replacement = json.dumps({**row, "research_score": "0.99"}, sort_keys=True, separators=(",", ":"))
    with closing(sqlite3.connect(changed_db)) as db, db:
        db.execute("UPDATE portal_records SET body=?,digest=? WHERE kind=?",
                   (replacement, sha256(replacement.encode()).hexdigest(), "etf_research_observation"))
    call("02_recomputed_digest_still_rejected", "domains.historical_performance.feedback",
         receive_args(altered, "read-etf-observation", receipt_id=row["receipt_id"], as_of=actual),
         2, "ETF_OBSERVATION_STORED_BINDING_MISMATCH")
    with start_server(root, altered, out / "corrupt_portal.log") as port:
        http("http_corrupt_etf_rejected", port, ETF, 409, query=query)
        require(http("http_corrupt_etf_stock_unchanged", port, STOCK, 200, query={"as_of": old_cutoff}) == baseline,
                "CORRUPT_ETF_BROKE_STOCK_ROUTE")
        changed_page = http("http_corrupt_page_isolated", port, PAGE, 200, query={"decision_at": actual})
        require("ETF 研究观察暂不可用" in changed_page and "AMTX" in changed_page, "CORRUPT_PAGE_DISCLOSURE_FAILED")
    require(sha(root / PORTAL / "domains/user_config/research_packets.json") == approval_before,
            "OFFICIAL_CATALOG_CHANGED")
    return {"results": results, "accepted_receipt": row, "actual_record_counts": row_counts(receipt_db),
            "stock_nav_control": before_history["report"]["closing_nav"],
            "native_admissions": 0, "native_formal_publications": 0, "portal_launches": 3,
            "approved_catalog_sha256": approval_before}


def main():
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("run_name")
    args = cli.parse_args()
    require(re.fullmatch("[A-Za-z0-9_-]+", args.run_name), "INVALID_RUN_NAME")
    out = HERE / args.run_name
    out.mkdir()
    root = out / "mirror"
    original_code = stage(root)
    result = verify(root, out)
    require(all(sha(PROJECT / item) == checksum for item, checksum in original_code.items()),
            "ORIGINAL_FILES_CHANGED_DURING_THE_RUN")
    result["original_inputs_and_sources_sha256"] = original_code
    result["status"] = "PASS_ISOLATED_ETF_02_AND_PORTAL_OBSERVATION"
    write(out / "verification.json", result)
    print(f"{len(result['results'])} checks passed across CLI and live loopback HTTP.")


if __name__ == "__main__":
    main()
