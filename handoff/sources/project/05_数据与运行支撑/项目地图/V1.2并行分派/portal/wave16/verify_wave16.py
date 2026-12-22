"""Replay the sealed asset candidate through the actual local Portal."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import select
import shutil
import sqlite3
import subprocess
import sys
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
LANES = Path("05_数据与运行支撑/项目地图/V1.2并行分派")
CONTROL = PROJECT / LANES.parent / "V1.2中控联调/portal_canonical_acceptance/admitted_history_readback_v2"
BASELINE = PROJECT / LANES / "assets/wave1/moderator_recheck/entries"
API = "/api/asset-research-preview"
PAGE = "/apps/web/asset-research-preview"
ADMITTED = "/api/admitted-research-history/"
HTTP = build_opener(ProxyHandler({}))
ENV = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}


def read(path):
    return json.loads(path.read_text())


def write(path, record):
    path.write_text(json.dumps(record, ensure_ascii=False, indent=2) + "\n")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def request(port, path, query=None, method="GET"):
    url = f"http://127.0.0.1:{port}{path}" + ("?" + urlencode(query) if query else "")
    try:
        response = HTTP.open(Request(url, method=method), timeout=8)
    except HTTPError as error:
        response = error
    with response:
        body = response.read()
        if body and response.headers.get_content_type() == "application/json":
            body = json.loads(body)
        else:
            body = body.decode()
        return response.status, body, response.headers


def check_preview(port, case, body, out, save):
    visible_at = body["available_at"]
    just_before = (datetime.fromisoformat(visible_at) - timedelta(microseconds=1)).isoformat()
    report = body["data"]["report"]
    case_query = {"case": case}
    calls = {}
    for label, time in (("before", just_before), ("first", visible_at)):
        query = {**case_query, "decision_at": time}
        http, data, headers = request(port, API, query)
        assert http == 200 and headers["Cache-Control"] == "no-store"
        calls[label] = {"decision_at": time, "status": data["status"]}
        page_status, page, _ = request(port, PAGE, query)
        assert page_status == 200 and "本机资产历史研究预览" in page
        if label == "before":
            assert data == {"status": "not_yet_available", "decision_at": data["decision_at"]}
            assert "尚无可用预览" in page and report["report_id"] not in page
        else:
            assert {k: v for k, v in data.items() if k not in ("status", "decision_at")} == body
            assert all(value in page for value in ("可用现金", "应收", "单位乘数", "缺可比序列",
                       report["closing_nav"], report["report_id"], report["source_ledger_id"]))
            if save:
                (out / f"{case}_page.html").write_text(page)
    head = request(port, API, case_query, "HEAD")
    post = request(port, API, case_query, "POST")
    assert head[0] == 200 and head[1] == "" and post[0:2] == (405, {"error": "READ_ONLY"})
    assert post[2]["Allow"] == "GET, HEAD"
    return calls


def check_source_integrity(portal, out, catalog, state):
    sys.path.insert(0, str(portal))
    from domains.historical_performance import asset_research

    def rejected(operation, reason):
        try:
            operation()
        except ValueError as error:
            assert str(error) == reason, error
        else:
            raise AssertionError(f"Expected {reason}")

    tampering = out / "tampering"
    tampering.mkdir()
    modified_catalog = tampering / "catalog.json"
    modified_catalog.write_bytes(asset_research.CATALOG.read_bytes() + b" ")
    with patch.object(asset_research, "CATALOG", modified_catalog):
        rejected(lambda: asset_research.prepare("spy-etf"), "ASSET_RESEARCH_CATALOG_HASH_MISMATCH")

    altered_project = tampering / "project"
    native = altered_project / LANES / "research"
    native.parent.mkdir(parents=True)
    native.symlink_to(PROJECT / LANES / "research", target_is_directory=True)
    row = catalog["sources"]["spy-etf"]
    refs = [catalog["replay_receipt"], row["sqlite"], row["book"], row["projection"], row["report"]]
    for ref in refs:
        copy = altered_project / ref["path"]
        copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / ref["path"], copy)
    archive = asset_research.AssetResearchPreview(asset_research.preview_path(state))
    original = digest(archive.path)
    rejections = {"catalog": "ASSET_RESEARCH_CATALOG_HASH_MISMATCH"}
    for field in ("sqlite", "projection"):
        copy = altered_project / row[field]["path"]
        valid = copy.read_bytes()
        copy.write_bytes(valid + b" ")
        with patch.object(asset_research, "PROJECT", altered_project):
            rejected(lambda: archive.publish_preview("spy-etf"), "ASSET_RESEARCH_SOURCE_HASH_MISMATCH")
        copy.write_bytes(valid)
        rejections[field] = "ASSET_RESEARCH_SOURCE_HASH_MISMATCH"
    assert digest(archive.path) == original
    return rejections


def verify(tree, out):
    out.mkdir()
    portal = tree / PORTAL
    state = out / "state"
    state.mkdir()
    commands = []
    catalog = read(portal / "domains/historical_performance/asset_research_sources.json")
    rows = catalog["sources"]
    origin_refs = [catalog["replay_receipt"]] + [
        ref for row in rows.values() for ref in row.values() if isinstance(ref, dict)]
    inputs = {str(PROJECT / ref["path"]): ref["sha256"] for ref in origin_refs}
    for path in (BASELINE / "03_engine_probe_book.json", BASELINE / "receipt.json",
                 BASELINE / "03_engine_probe_packet.json", CONTROL / "verification.json"):
        inputs[str(path)] = digest(path)
    for filename in ("admitted_history.sqlite3", "policies.sqlite3", "opportunities.sqlite3"):
        path = CONTROL / "state" / filename
        inputs[str(path)] = digest(path)
        shutil.copy2(path, state / filename)
    assert all(digest(Path(path)) == expected for path, expected in inputs.items())

    def cli(cwd, module, *arguments, code=0):
        argv = [sys.executable, "-B", "-m", module, *map(str, arguments)]
        completed = subprocess.run(argv, cwd=cwd, env=ENV, capture_output=True, text=True, timeout=30)
        commands.append({"argv": argv, "cwd": str(cwd), "exit_code": completed.returncode, "stderr": completed.stderr})
        assert completed.returncode == code, (argv, completed.stdout, completed.stderr)
        return json.loads(completed.stdout)

    @contextmanager
    def server(path, opt_in):
        argv = [sys.executable, "-B", str(path / "serve.py"), "--port", "0", "--state-dir", str(state)]
        if opt_in:
            argv.append("--asset-research-preview")
        with (out / f"server_{len(commands)}.log").open("w") as log:
            completed = subprocess.Popen(argv, cwd=path, env=ENV, text=True, stdout=subprocess.PIPE, stderr=log)
        try:
            assert select.select([completed.stdout], [], [], 8)[0], "Portal listener start timeout"
            address = completed.stdout.readline()
            port = int(address.split("127.0.0.1:")[1].split("/")[0])
            yield port
        finally:
            if completed.poll() is None:
                completed.terminate()
            code = completed.wait(timeout=10)
            completed.stdout.close()
            commands.append({"argv": argv, "cwd": str(path), "exit_code": code, "intentional_shutdown": code == -15})

    official = PROJECT / PORTAL
    cutoff = datetime.now(timezone.utc).isoformat()
    baseline_cases = read(BASELINE / "receipt.json")["portal"]["admission_cli"]
    findings = {}
    for label, query in (("etf", baseline_cases["etf"]), ("spx_and_spy", baseline_cases["spx_and_spy"])):
        packet_args = query["argv"][query["argv"].index("start") + 1:]
        reply = cli(official, "domains.user_config.replay", "--policy-db", state / "policies.sqlite3",
                    "start", *packet_args, code=2)
        assert reply["reason"] == "HISTORICAL_PACKET_NOT_APPROVED", reply
        findings[label] = reply["reason"]
    source = read(BASELINE / "03_engine_probe_book.json")
    publication_failures = {}
    for case, run_id, upper, experiment in (
        ("unfixed_etf_probe", source["run_id"], source["events"][-1]["event_upper_seq"], source["config"]["strategy_id"]),
        ("spx_research_sidecar", rows["spx-cash"]["source_ledger_id"], rows["spx-cash"]["event_upper_seq"], "spx-cash"),
    ):
        reply = cli(official, "domains.historical_performance.admitted", "--state-dir", state, "publish",
                    "--source-run-id", run_id, "--event-upper-seq", upper, "--experiment-id", experiment,
                    "--policy-scope", "value", code=2)
        publication_failures[case] = reply
    assert all(row["status"] == "rejected" for row in publication_failures.values())

    stock_files = [read(CONTROL / f"{name}_report.json") for name in ("Mom12m", "AssetGrowth")]
    stock_routes = [(ADMITTED + d["history"]["run"]["source_run_id"], {"decision_at": cutoff}) for d in stock_files]
    with server(official, False) as port:
        stock_catalog = request(port, "/api/research-history")
        assert stock_catalog[0] == 200
        for item in stock_catalog[1]["windows"]:
            window = item["key"]
            path, query = "/api/research-history", {"window": window}
            status, listing, _ = request(port, path, query)
            assert status == 200
            stock_routes.append((path, query))
            stock_routes.extend((f"{path}/{strategy['key']}", {"decision_at": cutoff, "window": window})
                                for strategy in listing["strategies"])
        stock_baseline = [request(port, path, query)[:2] for path, query in stock_routes]
        assert all(status == 200 and ("strategies" in payload
                   or payload.get("status", payload.get("feedback", {}).get("status")) == "available")
                   for status, payload in stock_baseline), stock_baseline
        assert request(port, ADMITTED + rows["spx-cash"]["source_ledger_id"])[:2] == (
            404, {"error": "ADMITTED_HISTORY_UNKNOWN"})
    policy_before = {p.name: digest(p) for p in state.glob("*.sqlite3")}

    def candidate(*args, code=0):
        return cli(portal, "domains.historical_performance.asset_research", "--state-dir", state,
                   *args, code=code)

    no_writes = {
        "spy-physical": "PHYSICAL_EXPIRY_UNRESOLVED",
        "unfixed_etf_probe": "ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED",
        "Mom12m": "ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED",
        rows["spx-cash"]["source_ledger_id"]: "ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED",
    }
    for case, reason in no_writes.items():
        assert candidate("publish-preview", "--case", case, code=2)["reason"] == reason
    private = state / "asset_research_preview.sqlite3"
    assert not private.exists()

    with server(portal, False) as port:
        assert request(port, API, {"case": "spy-etf"})[:2] == (
            404, {"error": "ASSET_RESEARCH_PREVIEW_DISABLED"})
    results = {}
    for case in ("spy-etf", "spx-cash"):
        data = candidate("publish-preview", "--case", case)
        assert candidate("publish-preview", "--case", case) == data
        assert data["availability_clock"] == "wall_clock_utc"
        assert data["data"]["scope"] == "isolated_research_preview_only"
        assert "feedback" not in data and "admitted_at" not in data
        results[case] = data
        write(out / f"{case}_first.json", data)

    etf, spx = (results[name]["data"] for name in ("spy-etf", "spx-cash"))
    etf_rows = {row["kind"]: row for row in etf["checkpoints"]}
    spx_rows = {row["kind"]: row for row in spx["checkpoints"]}
    payout = Decimal("234") * Decimal("1.375875")
    assert Decimal(etf_rows["accrue"]["receivable_exact"]) == payout
    assert etf_rows["accrue"]["available_cash"] == etf_rows["buy"]["available_cash"] == "1329.22"
    assert etf_rows["accrue"]["source_event_time"] is None and etf_rows["accrue"]["valuation_cut"] is None
    assert etf_rows["sell"]["available_cash"] == "98928.28"
    assert etf_rows["pay"]["business_date"] == "2021-07-30" and etf_rows["pay"]["available_cash"] == "99250.23"
    assert Decimal(etf_rows["pay"]["receivable_exact"]) == 0
    assert Decimal(spx_rows["expiry"]["receivable_exact"]) == (Decimal("4491.72") - Decimal("4490")) * 100
    assert spx_rows["mark"]["unit_multiplier"] == 100 and spx_rows["mark"]["position_quantity"] == 1
    assert spx_rows["expiry"]["available_cash"] == "7760.00" and spx_rows["expiry"]["source_event_time"] is None
    assert spx_rows["cash_delivery"]["business_date"] == "2023-09-18" and spx_rows["cash_delivery"]["available_cash"] == "7932.00"
    assert Decimal(spx_rows["cash_delivery"]["receivable_exact"]) == 0
    for asset, nav in ((etf, "99250.23"), (spx, "7932.00")):
        assert asset["report"]["closing_nav"] == nav and asset["report"]["fees"] == "0.00"
        assert set(row["status"] for row in asset["report"]["benchmarks"].values()) == {"missing"}
    integrity_rejections = check_source_integrity(portal, out, catalog, state)
    repeated = []
    for save in (True, False):
        with server(portal, True) as port:
            assert [request(port, path, query)[:2] for path, query in stock_routes] == stock_baseline
            assert request(port, API, {"case": "spy-physical"})[:2] == (
                404, {"error": "ASSET_RESEARCH_PREVIEW_UNKNOWN"})
            assert request(port, ADMITTED + rows["spx-cash"]["source_ledger_id"])[:2] == (
                404, {"error": "ADMITTED_HISTORY_UNKNOWN"})
            repeated.append({name: check_preview(port, name, body, out, save) for name, body in results.items()})
    assert repeated[0] == repeated[1]
    assert all(digest(state / file) == digest_before for file, digest_before in policy_before.items())
    with closing(sqlite3.connect(private.as_uri() + "?mode=ro", uri=True)) as db:
        records = db.execute("SELECT kind,id FROM portal_records ORDER BY id").fetchall()
        assert records == [("sealed_asset_research_preview", "spx-cash"),
                           ("sealed_asset_research_preview", "spy-etf")]
    assert all(digest(Path(path)) == expected for path, expected in inputs.items())

    write(out / "verification.json", {
        "status": "PASS", "source_inputs_sha256_before_and_after": inputs,
        "original_admission_rejections": findings, "original_publisher_rejections": publication_failures,
        "candidate_rejections": no_writes, "edited_source_hash_rejections": integrity_rejections,
        "stock_http_equal_after_restarts": len(stock_routes),
        "case_result": {name: {"report": data["data"]["report"], "checkpoints": data["data"]["checkpoints"],
                              "visibility": repeated[0][name]} for name, data in results.items()},
        "database_records": records, "commands": commands,
    })


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--tree", required=True, type=Path)
    cli.add_argument("--out", required=True, type=Path)
    args = cli.parse_args()
    verify(args.tree.resolve(), args.out.resolve())
    print(args.out / "verification.json")


if __name__ == "__main__":
    main()
