"""Verify the isolated dual-SPX candidate through actual Portal CLI and HTTP."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from html.parser import HTMLParser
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
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
DOMAIN = PORTAL / "domains/historical_performance"
MAP = PORTAL.parent / "项目地图"
LANES = MAP / "V1.2并行分派"
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
CONTROL = MAP / "V1.2中控联调"
LEGACY_STATE = LANES / "portal/wave16/moderator_canonical/state"
APP = "/apps/web"
API = "/api/asset-research-preview"
PAGE = APP + "/asset-research-preview"
HISTORY = APP + "/research-history"
STOCK = "/api/research-history"
ADMITTED = "/api/admitted-research-history"
OCT = "spx-20231020-put"
CASES = ("spy-etf", "spx-cash", OCT)
OLD_LINK = f' <a href="{PAGE}">本机资产历史研究预览</a>'


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def formal_unchanged(digests):
    assert all(sha(PROJECT / path) == value for path, value in digests.items())


def stage(root, patch):
    originals = {}

    def copy(path):
        source, dest = PROJECT / path, root / path
        if not dest.exists():
            dest.parent.mkdir(parents=True, exist_ok=True)
            originals[str(path)] = sha(source)
            shutil.copyfile(source, dest)
            assert sha(dest) == originals[str(path)], path

    for group in (PORTAL / "domains", PORTAL / "apps", NATIVE):
        for path in (PROJECT / group).rglob("*"):
            if path.is_file() and "__pycache__" not in path.parts:
                copy(path.relative_to(PROJECT))
    for path in (PORTAL / "serve.py", LANES / "portal/history.py", LANES / "portal/performance.py",
                 LANES / "research/wave4/option_replay.py", LANES / "research/wave4/build_inputs.py",
                 LANES / "research/wave3/etf_ledger.py", LANES / "research/wave2/run/etf_for_03.json",
                 LANES / "research/wave4/moderator_recheck/evidence.json",
                 LANES / "research/wave4/moderator_recheck/verification.json"):
        copy(path)
    for path in (PROJECT / LANES / "assets/wave8/fixture").glob("*.json"):
        copy(path.relative_to(PROJECT))
    for catalog_file in (PROJECT / DOMAIN / "asset_research_sources.json",
                         HERE / "candidate" / DOMAIN / "asset_research_spx_oct.json"):
        catalog = read(catalog_file)
        refs = [catalog["replay_receipt"]]
        refs.extend(ref for row in catalog["sources"].values() for ref in row.values()
                    if isinstance(ref, dict) and "path" in ref)
        for ref in refs:
            path = Path(ref["path"])
            copy(path)
            assert sha(root / path) == ref["sha256"], ref
    rows = read(PROJECT / DOMAIN / "sources.json")
    rows += [row for window in read(PROJECT / DOMAIN / "windows.json").values() for row in window["sources"]]
    for row in rows:
        directory = CONTROL / row["directory"]
        copy(directory / "history.sqlite3")
        copy(directory / "portal_receipt.json")
    for path in (LANES / "research/RESULT.json", LANES / "research/run", LANES / "research/wave6",
                 LANES / "research/wave8", LANES / "research/wave10", LANES / "research/real_handoff.py",
                 MAP / "V1.2_P1共用测试包_1.0.0", Path("01_投资目标与研究/V1.2判断卡制作")):
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.symlink_to(PROJECT / path)

    # Preserve a reproducible control even after the coordinator adopts the patch.
    base = HERE / "base"
    candidate = HERE / "candidate"
    for saved in candidate.rglob("*"):
        if not saved.is_file():
            continue
        path = saved.relative_to(candidate)
        dest, prior = root / path, base / path
        if prior.is_file():
            assert sha(dest) in {sha(prior), sha(saved)}, path
            shutil.copyfile(prior, dest)
        elif dest.exists():
            assert sha(dest) == sha(saved), path
            dest.unlink()
    if patch:
        subprocess.run(["git", "apply", "--check", str(HERE / "portal-two-spx.patch")], cwd=root, check=True)
        subprocess.run(["git", "apply", str(HERE / "portal-two-spx.patch")], cwd=root, check=True)
        for saved in candidate.rglob("*"):
            if saved.is_file():
                assert sha(root / saved.relative_to(candidate)) == sha(saved), saved
    return originals


class Page(HTMLParser):
    def __init__(self, content):
        super().__init__()
        self.links = []
        self.times = []
        self.feed(content)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "a":
            self.links.append(attrs)
        if tag == "time":
            self.times.append(attrs["datetime"])


def verify(out):
    out.mkdir()
    control, mirror = out / "control", out / "mirror"
    digests = stage(control, False)
    assert stage(mirror, True) == digests
    state = out / "state"
    state.mkdir()
    for name in ("asset_research_preview", "admitted_history", "opportunities", "policies"):
        path = LEGACY_STATE / f"{name}.sqlite3"
        digests[str(path)] = sha(PROJECT / path)
        shutil.copyfile(PROJECT / path, state / path.name)
    store = state / "asset_research_preview.sqlite3"
    commands, calls = [], []
    cutoff = datetime.now(timezone.utc).isoformat()

    def cli(root, *args, code=0):
        cmd = [sys.executable, "-B", "-m", "domains.historical_performance.asset_research",
               "--state-dir", str(state), *args]
        run = subprocess.run(cmd, cwd=root / PORTAL, text=True, capture_output=True, timeout=30)
        commands.append({"cmd": cmd, "cwd": str(root / PORTAL), "exit": run.returncode, "stderr": run.stderr})
        assert run.returncode == code, (run.stdout, run.stderr)
        return json.loads(run.stdout)

    @contextmanager
    def server(root, label, opt_in=True):
        argv = [sys.executable, "-B", str(root / PORTAL / "serve.py"), "--state-dir", str(state), "--port", "0"]
        if opt_in:
            argv.append("--asset-research-preview")
        log_path = out / (label + ".log")
        with log_path.open("w") as log:
            with subprocess.Popen(argv, cwd=root / PORTAL, stdout=subprocess.PIPE, stderr=log, text=True) as process:
                try:
                    assert select.select([process.stdout], [], [], 18)[0], log_path.read_text()
                    line = process.stdout.readline().strip()
                    match = re.fullmatch(r"Investment OS: http://127.0.0.1:(\d+)/apps/web/", line)
                    assert match, (line, log_path.read_text())
                    yield int(match[1])
                finally:
                    if process.poll() is None:
                        process.terminate()
                    process.wait(timeout=10)
                    commands.append({"cmd": argv, "exit": process.returncode, "phase": label})

    def http(port, route, query=None, *, method="GET", host=None):
        if query:
            route += "?" + urlencode(query)
        with closing(HTTPConnection("127.0.0.1", port, timeout=12)) as con:
            con.request(method, route, headers={} if host is None else {"Host": host})
            response = con.getresponse()
            original = response.read().decode()
            headers = dict(response.getheaders())
            body = json.loads(original) if original and "json" in headers["Content-Type"] else original
        calls.append({"method": method, "route": route, "status": response.status,
                      "result": body.get("error", body.get("status")) if isinstance(body, dict) else None})
        return response.status, body, headers

    def routes_http(port, routes):
        results = [http(port, path, query)[:2] for path, query in routes]
        assert all(status == 200 for status, _ in results), results
        return [body for _, body in results]

    inputs = read(mirror / DOMAIN / "asset_research_spx_oct.json")
    row = inputs["sources"][OCT]
    expected_04 = read(mirror / row["report"]["path"])
    states = {db.name: sha(db) for db in state.glob("*.sqlite3") if db != store}
    with server(control, "old") as port:
        history_before = http(port, HISTORY, {"decision_at": cutoff})[1]
        assert isinstance(history_before, str) and PAGE not in history_before
        stock_routes = [(STOCK, None)]
        for window in http(port, STOCK)[1]["windows"]:
            query = {"window": window["key"]}
            stock_routes.append((STOCK, query))
            for strategy in http(port, STOCK, query)[1]["strategies"]:
                stock_routes.append((STOCK + "/" + strategy["key"], {**query, "decision_at": cutoff}))
        archive = PROJECT / CONTROL / "portal_canonical_acceptance/admitted_history_readback_v2"
        for name in ("Mom12m", "AssetGrowth"):
            item = read(archive / (name + "_report.json"))["history"]["run"]["source_run_id"]
            stock_routes.append((ADMITTED + "/" + item, {"decision_at": cutoff}))
        stock_before = routes_http(port, stock_routes)
        assert all(x.get("status", x.get("feedback", {}).get("status", "available")) == "available"
                   for x in stock_before)
        old = {case: http(port, API, {"case": case, "decision_at": cutoff})[1] for case in CASES[:2]}
        assert all(data["status"] == "available" for data in old.values())
        assert http(port, API, {"case": OCT})[:2] == (404, {"error": "ASSET_RESEARCH_PREVIEW_UNKNOWN"})

    with server(mirror, "opt-out", False) as port:
        for route in (API, PAGE):
            assert http(port, route)[:2] == (404, {"error": "ASSET_RESEARCH_PREVIEW_DISABLED"})
        assert http(port, HISTORY, {"decision_at": cutoff})[1] == history_before
        assert routes_http(port, stock_routes) == stock_before

    store_before = sha(store)
    assert cli(mirror, "publish-preview", "--case", "spy-physical", code=2)["reason"] == "PHYSICAL_EXPIRY_UNRESOLVED"
    assert sha(store) == store_before
    for case, data in old.items():
        assert cli(mirror, "publish-preview", "--case", case) == {
            key: value for key, value in data.items() if key not in {"status", "decision_at"}}
    assert sha(store) == store_before

    first = cli(mirror, "publish-preview", "--case", OCT)
    data = first["data"]
    timing, report = data["option_timing"], data["report"]
    before = (datetime.fromisoformat(first["available_at"]) - timedelta(microseconds=1)).isoformat()
    assert cli(mirror, "publish-preview", "--case", OCT) == first
    assert first["availability_clock"] == "wall_clock_utc"
    assert report == expected_04 and report["closing_nav"] == "30040.00" and report["fees"] == "0.00"
    assert report["first_input_complete_at"] == timing["local_03_last_recorded_at"]
    assert report["first_input_complete_at"] <= first["registered_at"] <= first["available_at"]
    assert timing["quote_observed_at"] == "2023-08-25T19:45:00Z"
    assert timing["exchange_expiry_business_date"] == "2023-10-20"
    assert timing["modeled_expiry_at"] == "2023-10-20T20:00:00Z"
    assert timing["modeled_cash_value_at"] == "2023-10-23T20:00:00Z"
    assert all(timing[key] is None for key in ("quote_historical_first_available_at",
                "exchange_set_historical_published_at", "historical_project_intake_at", "broker_cash_posted_at"))
    assert data["evidence"]["source_ledger_id"] == report["source_ledger_id"] == row["source_ledger_id"]
    assert data["evidence"]["source_book_sha256"] == report["source_ledger_sha256"]
    steps = {event["kind"]: event for event in data["checkpoints"]}
    assert steps["expiry"]["available_cash"] == "8610.00" and steps["expiry"]["receivable_exact"] == "21430.00"
    assert steps["cash_delivery"]["available_cash"] == "30040.00" and steps["cash_delivery"]["receivable_exact"] == "0.00"
    write(out / "october_receipt.json", first)

    def rendered_cases(port, save):
        status, history, _ = http(port, HISTORY, {"decision_at": cutoff})
        assert status == 200 and history.count(OLD_LINK) == 1 and history.replace(OLD_LINK, "") == history_before
        selected = next(link["href"] for link in Page(history).links if link.get("href") == PAGE)
        status, choose, _ = http(port, selected)
        assert status == 200 and "资产与合约" in choose
        links = {link["href"] for link in Page(choose).links if link.get("href", "").startswith(PAGE + "?")}
        assert links == {PAGE + "?" + urlencode({"case": case}) for case in CASES}
        if save:
            (out / "selector.html").write_text(choose)
        records = {**old, OCT: {"status": "available", "decision_at": first["available_at"], **first}}
        results = {}
        for case, expected in records.items():
            at = expected["decision_at"]
            status, reply, headers = http(port, API, {"case": case, "decision_at": at})
            assert status == 200 and headers["Cache-Control"] == "no-store" and reply == expected
            href = next(link for link in links if link.endswith("=" + case))
            assert (href in {link["href"] for link in Page(choose).links}), href
            status, html, _ = http(port, href)
            assert status == 200
            assert len([link for link in Page(html).links if link.get("aria-current") == "page" and link["href"] == href]) == 1
            actual_report = expected["data"]["report"]
            assert actual_report["report_id"] in html and actual_report["closing_nav"] in html
            assert all(other["data"]["report"]["report_id"] not in html
                       for other_case, other in records.items() if other_case != case)
            if case == OCT:
                for label in ("历史报价首次可用", "交易所 SET 首次发布", "历史项目收件", "实际券商资金入账", "21430.00",
                              row["sqlite"]["sha256"], row["report"]["sha256"]):
                    assert label in html, label
                assert {timing["quote_observed_at"], timing["modeled_expiry_at"], timing["modeled_cash_value_at"],
                        report["first_input_complete_at"], first["available_at"]}.issubset(Page(html).times)
            if save:
                (out / (case + ".html")).write_text(html)
            results[case] = {"report_id": actual_report["report_id"], "closing_nav_usd": actual_report["closing_nav"]}
        status, hidden, _ = http(port, API, {"case": OCT, "decision_at": before})
        assert status == 200 and set(hidden) == {"status", "decision_at"} and hidden["status"] == "not_yet_available"
        status, before_html, _ = http(port, PAGE, {"case": OCT, "decision_at": before})
        assert status == 200 and "该时点尚无可用预览" in before_html and report["report_id"] not in before_html
        return results

    with server(mirror, "candidate") as port:
        results = rendered_cases(port, True)
        assert routes_http(port, stock_routes) == stock_before
        assert http(port, ADMITTED + "/" + row["source_ledger_id"])[:2] == (404, {"error": "ADMITTED_HISTORY_UNKNOWN"})
        assert http(port, API, {"case": "spy-physical"})[:2] == (404, {"error": "ASSET_RESEARCH_PREVIEW_UNKNOWN"})
        assert http(port, API)[:2] == (400, {"error": "ASSET_RESEARCH_CASE_REQUIRED"})
        assert http(port, API, {"case": OCT}, method="HEAD")[:2] == (200, "")
        status, _, headers = http(port, API, {"case": OCT}, method="POST")
        assert status == 405 and headers["Allow"] == "GET, HEAD"
        assert http(port, API, {"case": OCT}, host="localhost")[:2] == (400, {"error": "INVALID_HOST"})

    with server(mirror, "reopened") as port:
        assert rendered_cases(port, False) == results
        assert routes_http(port, stock_routes) == stock_before

    legitimate = store.read_bytes()
    tampering = {}
    with server(mirror, "tampering") as port:
        tamper_paths = {"catalog": mirror / DOMAIN / "asset_research_spx_oct.json"}
        for key in ("sqlite", "book", "projection", "report"):
            tamper_paths[key] = mirror / row[key]["path"]
        for kind, path in tamper_paths.items():
            valid = path.read_bytes()
            path.write_bytes(valid + b" ")
            try:
                expected = "ASSET_RESEARCH_CATALOG_HASH_MISMATCH" if kind == "catalog" else "ASSET_RESEARCH_SOURCE_HASH_MISMATCH"
                assert http(port, API, {"case": OCT})[:2] == (409, {"error": expected})
                assert cli(mirror, "publish-preview", "--case", OCT, code=2)["reason"] == expected
                tampering[kind] = expected
            finally:
                path.write_bytes(valid)
        replacement = read(mirror / DOMAIN / "asset_research_sources.json")["sources"]["spx-cash"]["report"]
        october_report = tamper_paths["report"]
        original_report = october_report.read_bytes()
        try:
            october_report.write_bytes((mirror / replacement["path"]).read_bytes())
            assert http(port, API, {"case": OCT})[:2] == (409, {"error": "ASSET_RESEARCH_SOURCE_HASH_MISMATCH"})
            tampering["cross_contract_report"] = "ASSET_RESEARCH_SOURCE_HASH_MISMATCH"
        finally:
            october_report.write_bytes(original_report)
        wal = mirror / (row["sqlite"]["path"] + "-wal")
        wal.touch()
        try:
            assert http(port, API, {"case": OCT})[:2] == (409, {"error": "ASSET_RESEARCH_SNAPSHOT_NOT_SEALED"})
            tampering["sidecar"] = "ASSET_RESEARCH_SNAPSHOT_NOT_SEALED"
        finally:
            wal.unlink()
        assert store.read_bytes() == legitimate
        # A new digest over a forged stored report cannot substitute the exact 04 source.
        forged = json.loads(json.dumps(first))
        forged["data"]["report"]["closing_nav"] = "12345.00"
        payload = json.dumps(forged, sort_keys=True, separators=(",", ":"), allow_nan=False)
        try:
            with closing(sqlite3.connect(store)) as db, db:
                db.execute("UPDATE portal_records SET body=?,digest=? WHERE id=?",
                           (payload, sha256(payload.encode()).hexdigest(), OCT))
            assert http(port, API, {"case": OCT})[:2] == (409, {"error": "ASSET_RESEARCH_PREVIEW_CONTENT_CONFLICT"})
            tampering["rehashed_cached_report"] = "ASSET_RESEARCH_PREVIEW_CONTENT_CONFLICT"
        finally:
            store.write_bytes(legitimate)
        assert http(port, API, {"case": OCT})[1]["data"] == data

    with closing(sqlite3.connect(store.as_uri() + "?mode=ro", uri=True)) as db:
        records = db.execute("SELECT id FROM portal_records ORDER BY id").fetchall()
        assert [name for name, in records] == sorted(CASES)
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    assert states == {name: sha(state / name) for name in states}
    formal_unchanged(digests)
    write(out / "verification.json", {
        "status": "PASS_ISOLATED_PORTAL_PREVIEW", "published_preview_rows": sorted(CASES),
        "cases": results, "official_orders": 0, "official_admissions_created": 0,
        "stock_routes_equal": len(stock_routes), "http_checks": calls, "subprocesses": commands,
        "tampering_rejected": tampering, "october_timing": timing,
        "actual_04_id": report["report_id"], "sealed_provenance": data["evidence"],
        "preview_first_available_at": first["available_at"], "legacy_state_sha256_unchanged": states,
        "original_read_only_sha256": digests,
    })
    print(f"PASS {len(calls)} HTTP requests and {len(commands)} subprocesses")
    print(out / "verification.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    out = args.out.resolve()
    assert out.is_relative_to(HERE) and not out.exists(), "Use a fresh output under wave9"
    verify(out)


if __name__ == "__main__":
    main()
