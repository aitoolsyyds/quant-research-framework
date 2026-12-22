"""Run real SPY research and the admitted common-stock report through the same local Portal."""
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from select import select
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = LANES.parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
MAIN_STATE = PORTAL / "local"
STOCK = LANES.parent / "V1.2中控联调/portal_canonical_acceptance/admitted_history_readback_v2"
ETF = LANES / "portal/wave30/moderator_canonical"
ETF_02 = HERE.parent / "wave7/moderator_joint/read_only_etf_receipt.json"
CASE = "spy-etf-close-20210730"
sys.path.insert(0, str(PORTAL))

from domains.historical_performance import admitted, admitted_routes, asset_research_routes, etf_observation, feedback
from domains.user_config import etf_research


def require(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def pin(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": digest(path)}


def inventory(path):
    require(not any(path.with_name(path.name + ext).exists() for ext in ("-wal", "-journal")), path)
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        return dict(db.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind"))


def before(value):
    return (datetime.fromisoformat(value) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")


def cli(state, command, *args, reason=None):
    proc = subprocess.run([sys.executable, "-B", "-m", "domains.historical_performance.feedback",
                           "--state-dir", str(state), command, *args], cwd=PORTAL, text=True,
                          capture_output=True, timeout=30)
    require(proc.returncode == (2 if reason else 0) and not proc.stderr, (proc.returncode, proc.stdout, proc.stderr))
    body = json.loads(proc.stdout)
    require(reason is None or body.get("reason") == reason, body)
    return {"command": [command, *args], "exit": proc.returncode, "body": body}


@contextmanager
def portal(state):
    argv = [sys.executable, "-B", str(PORTAL / "serve.py"), "--port", "0", "--state-dir", str(state),
            "--asset-research-preview"]
    with subprocess.Popen(argv, cwd=PORTAL, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        try:
            ready, _, _ = select([process.stdout], [], [], 12)
            require(ready, "Original Portal did not report a loopback port")
            message = process.stdout.readline()
            if not message.startswith("Investment OS: http://127.0.0.1:"):
                _, stderr = process.communicate(timeout=5)
                raise RuntimeError((message, stderr))
            yield message.removeprefix("Investment OS: ").strip().removesuffix("/apps/web/")
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=6)


def get(base, path, query=None, status=200, error=None):
    url = base + path + ("?" + urlencode(query) if query else "")
    opener = build_opener(ProxyHandler({}))
    try:
        response = opener.open(url, timeout=8)
    except HTTPError as refused:
        response = refused
    with response:
        require(response.status == status, (url, response.status))
        raw = response.read()
        payload = json.loads(raw) if response.headers.get_content_type() == "application/json" else raw.decode()
    require(error is None or payload["error"] == error, payload)
    return {"path": path, "query": query, "status": status, "payload": payload}


def receive_private(state, stock, preview, existing):
    source_run = stock["history"]["run"]["source_run_id"]
    stock_at = stock["feedback"]["available_at"]
    source_spy = preview["data"]["evidence"]["source_run_id"]
    fdb = state / "feedback_receipts.sqlite3"
    start = inventory(fdb)
    check_store = etf_observation.bound_body()
    require({key: value for key, value in existing.items() if key != "received_at"} == check_store
            and etf_observation.KIND not in start, "Original observational binding or canonical registration changed")
    etf_args = ("--case-id", existing["case_id"], "--candidate-sha256", existing["candidate_sha256"],
                "--source-receipt-sha256", existing["source_receipt_sha256"], "--security-id", existing["security_id"],
                "--listing-mic", existing["listing_mic"], "--currency", existing["currency"], "--as-of", existing["received_at"])
    current = cli(state, "receive-etf-observation", *etf_args)
    observed = current["body"]
    require(observed["receipt_id"] == existing["receipt_id"] and observed["received_at"] >= existing["received_at"]
            and etf_observation.verify_stored(observed, check_store, observed["received_at"]) == observed,
            "Private receipt incorrectly backdated or changed")
    after_etf = digest(fdb)
    etf_repeat = cli(state, "receive-etf-observation", *etf_args)
    require(etf_repeat["body"] == observed and after_etf == digest(fdb), "ETF research repeat changed state")
    start_cli = ("--source-run-id", source_run, "--as-of", stock_at)
    inspect = cli(state, "inspect", *start_cli)
    binding = inspect["body"]
    common_args = (*start_cli, "--consumer", "02", "--strategy-id", binding["strategy_id"],
                   "--report-id", binding["report_id"], "--policy-id", binding["policy_id"], "--target-set-sha256")
    wrong_target = cli(state, "receive", *common_args, observed["source_score_sha256"],
                       reason="FEEDBACK_02_TARGET_VERSION_MISMATCH")
    bad_etf = list(etf_args)
    bad_etf[bad_etf.index("--source-receipt-sha256") + 1] = binding["target_set_sha256"]
    reverse = cli(state, "receive-etf-observation", *bad_etf, reason="ETF_OBSERVATION_RECEIPT_MISMATCH")
    separate_preview = cli(state, "inspect", "--source-run-id", source_spy, "--as-of", preview["available_at"],
                           reason="ADMITTED_HISTORY_UNKNOWN")
    require(after_etf == digest(fdb), "Cross-scope refusals changed private receipt book")
    accepted = cli(state, "receive", *common_args, binding["target_set_sha256"])
    after_both = digest(fdb)
    main = accepted["body"]
    require(main["policy_scope"] == "value" and main["consumer"] == "02"
            and main["research_attachment"] == "frozen_02_target_set"
            and all(main[x] == "none" for x in ("score_effect", "target_effect", "training_use"))
            and main["target_set_sha256"] == binding["target_set_sha256"]
            and main["received_at"] >= observed["received_at"], "Incorrect real reused stock history binding")
    again = cli(state, "receive", *common_args, binding["target_set_sha256"])
    require(again["body"] == main and after_both == digest(fdb), "Stock receipt repeat mutated original")
    now = inventory(fdb)
    require(now == {**start, etf_observation.KIND: 1,
                    "feedback_receipt": start.get("feedback_receipt", 0) + 1}, "Unexpected record mutation")
    return {"before": start, "after": now, "etf": current, "stock_source": inspect, "ordinary_stock_02": accepted,
            "ETF_score_as_stock_target": wrong_target, "stock_target_as_ETF_source_receipt": reverse,
            "ETF_preview_as_admitted_feedback": separate_preview, "repeats_added": 0}


def http_checks(base, private_state, result, stock, preview):
    study = result["etf"]["body"]
    score_id, score_at = study["receipt_id"], study["received_at"]
    common = result["ordinary_stock_02"]["body"]
    stock_id, stock_at = common["receipt_id"], common["received_at"]
    source_run = common["source_run_id"]
    scope_api = admitted.API + "/" + source_run
    etf_api = admitted_routes.ETF_API
    study_early = get(base, etf_api, {"receipt_id": score_id, "as_of": before(score_at)},
                      404, "RESEARCH_RECEIPT_NOT_VISIBLE")
    study_live = get(base, etf_api, {"receipt_id": score_id, "as_of": score_at})
    wrong_observation = get(base, etf_api, {"receipt_id": stock_id, "as_of": stock_at},
                            404, "RESEARCH_RECEIPT_NOT_VISIBLE")
    wrong_annotation = get(base, admitted_routes.RESEARCH_API, {"receipt_id": score_id, "as_of": stock_at},
                           404, "RESEARCH_RECEIPT_NOT_VISIBLE")
    early_stock = get(base, scope_api, {"decision_at": before(stock_at)})
    stock_at_receipt = get(base, scope_api, {"decision_at": stock_at})
    view = stock_at_receipt["payload"]
    require(study_live["payload"]["items"] == [study] and study["analysis_target"] is None and study["order_target"] is None
            and early_stock["payload"].get("receipts", []) == [] and view["receipts"] == [common]
            and view["report"] == stock["history"]["performance"]
            and view["report"]["benchmarks"]["market"]["benchmark_id"] == "SPY_research_buy_and_hold",
            "Cross-view stock report or actual receipt visibility mismatched")
    view_spy = get(base, asset_research_routes.API, {"case": CASE, "decision_at": preview["available_at"]})
    no_admission = get(base, admitted.API + "/" + preview["data"]["evidence"]["source_run_id"],
                       {"decision_at": stock_at}, 404, "ADMITTED_HISTORY_UNKNOWN")
    require(view_spy["payload"]["data"] == preview["data"]
            and view_spy["payload"]["data"]["scope"] == "isolated_research_preview_only",
            "Preexisting SPY research preview changed")
    expected_file = {p.name: digest(p) for p in private_state.glob("*.sqlite3")}
    # Verify original routes again without depending on startup snapshots or markup.
    page = get(base, admitted_routes.PAGE, {"decision_at": stock_at})
    require("ETF 研究观察" in page["payload"] and "Mom12m · 中长期价值" in page["payload"]
            and "尚无分析目标或订单" in page["payload"]
            and expected_file == {p.name: digest(p) for p in private_state.glob("*.sqlite3")}, "Portal missed shared display")
    stock_summary = {"run": source_run, "policy_scope": view["run"]["policy_scope"],
                     "market_benchmark": view["report"]["benchmarks"]["market"]["benchmark_id"],
                     "closing_nav": view["report"]["closing_nav"], "received_at": stock_at}
    spy_summary = {"case": CASE, "run": view_spy["payload"]["data"]["evidence"]["source_run_id"],
                   "scope": view_spy["payload"]["data"]["scope"],
                   "closing_nav": view_spy["payload"]["data"]["report"]["closing_nav"],
                   "original_available_at": preview["available_at"]}
    return {"ETF_at_receipt": {"status": study_live["status"], "received_at": score_at, "receipt_id": score_id,
                               "analysis_target": study["analysis_target"], "order_target": study["order_target"]},
            "stock_before_receipt": {"status": early_stock["status"], "receipts": 0},
            "stock_at_receipt": stock_summary, "separate_SPY_04_preview": spy_summary,
            "refusals": [study_early, wrong_observation, wrong_annotation, no_admission],
            "combined_list_showing_both_and_research_boundary": page["status"]}


def main():
    sources = [MAIN_STATE / name for name in ("feedback_receipts.sqlite3", "opportunities.sqlite3")]
    sources += [STOCK / "state" / name for name in ("policies.sqlite3", "admitted_history.sqlite3")]
    sources += [ETF / "state/asset_research_preview.sqlite3"]
    archived = [STOCK / "Mom12m_report.json", ETF / "reopen1_spy-etf-close-20210730.json", ETF_02, etf_research.CATALOG]
    initial = [pin(path) for path in [*sources, *archived]]
    stock, preview, original_score = map(read, archived[:3])
    canonical_etf = read(etf_research.CATALOG)
    require(canonical_etf["packets"] == {}, "New actual ETF approval needs separate evidence review")
    with TemporaryDirectory(prefix="shared-receipt-native-", dir=HERE) as tmp:
        state = Path(tmp)
        for source in sources:
            require(not any(source.with_name(source.name + suffix).exists() for suffix in ("-wal", "-journal")), source)
            shutil.copyfile(source, state / source.name)
        private = {p.name: digest(p) for p in state.glob("*.sqlite3") if p.name != "feedback_receipts.sqlite3"}
        result = receive_private(state, stock, preview, original_score)
        with portal(state) as base:
            http = http_checks(base, state, result, stock, preview)
        require(private == {p.name: digest(p) for p in state.glob("*.sqlite3") if p.name != "feedback_receipts.sqlite3"},
                "A source database copy changed")
    require(initial == [pin(path) for path in [*sources, *archived]], "Original inputs changed")
    output = {"status": "VERIFIED_SHARED_RECEIPT_BOUNDARY_NO_FORMAL_ETF_ADMISSION",
              "source_pins": initial, "known_existing_SPY_receipt_at": original_score["received_at"],
              "accepted_etf_formal_packets": len(canonical_etf["packets"]), "native": result,
              "portal_loopback": http, "formal_writes": 0}
    print(json.dumps(output, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
