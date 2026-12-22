"""Replay the sealed SPY Portal candidate against the normal loopback server."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler


WAVE = Path(__file__).resolve().parent
SOURCE = WAVE.parents[4]
AREA = Path("05_数据与运行支撑")
PORTAL_DIR = AREA / "Investment_OS_2.0"
DOMAIN = Path("domains/historical_performance")
PROJECT_MAP = AREA / "项目地图/V1.2并行分派"
CASE = "spy-option-same-day"
API = "/api/asset-research-preview"
PAGE = "/apps/web/asset-research-preview"
HISTORY = "/apps/web/research-history"
RUN = PROJECT_MAP / "research/wave4/moderator_wave14_canonical_1539/round_trip.sqlite3"
REPLAY = PROJECT_MAP / "research/wave4/option_replay.py"
ASSETS = PROJECT_MAP / "assets/wave14/moderator_canonical_1539"
CATALOG = DOMAIN / "asset_research_spy_same_day.json"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


class Links(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.hrefs = []
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self.hrefs.append(dict(attrs).get("href"))


def verify(portal, out):
    out.mkdir()
    state = out / "state"
    state.mkdir()
    manifest = json.loads((portal / CATALOG).read_bytes())
    entry = manifest["sources"][CASE]
    frozen = {SOURCE / value["path"]: value["sha256"] for value in entry.values() if isinstance(value, dict)}
    receipt = manifest["replay_receipt"]
    frozen[SOURCE / receipt["path"]] = receipt["sha256"]
    quote = json.loads((SOURCE / entry["quote_evidence"]["path"]).read_bytes())
    for key in ("archive", "layout"):
        source_path = Path(quote[key]["path"])
        assert source_path.stat().st_size == quote[key]["bytes"]
        frozen[source_path] = quote[key]["sha256"]
    for path in (REPLAY, PORTAL_DIR / DOMAIN / "asset_research.py",
                 PORTAL_DIR / DOMAIN / "asset_research_routes.py", PORTAL_DIR / "serve.py"):
        frozen[SOURCE / path] = digest(SOURCE / path)
    assert all(digest(path) == expected for path, expected in frozen.items())
    commands, services, responses = [], [], []

    def command(name, args, *, cwd=portal, expected=0):
        argv = [sys.executable, "-B", *map(str, args)]
        run = subprocess.run(argv, cwd=cwd, capture_output=True, timeout=25)
        (out / (name + ".json")).write_bytes(run.stdout)
        if run.stderr and run.returncode != expected:
            (out / (name + ".stderr")).write_bytes(run.stderr)
        commands.append({"name": name, "argv": argv, "cwd": str(cwd), "exit": run.returncode,
                         "stdout_sha256": sha256(run.stdout).hexdigest()})
        assert run.returncode == expected, (name, run.stderr, run.stdout)
        return json.loads(run.stdout)

    def publish(name, key=CASE, *, expected=0):
        return command(name, ("-m", "domains.historical_performance.asset_research",
                              "--state-dir", state, "publish-preview", "--case", key), expected=expected)

    @contextmanager
    def serve(name, *, enabled):
        argv = [sys.executable, "-B", "serve.py", "--port", "0", "--state-dir", str(state)]
        if enabled:
            argv.append("--asset-research-preview")
        log = out / (name + ".log")
        with log.open("wb") as stream:
            server = subprocess.Popen(argv, cwd=portal, stdin=subprocess.DEVNULL, stdout=stream, stderr=stream)
            process_evidence = {"name": name, "argv": argv, "cwd": str(portal), "pid": server.pid}
            services.append(process_evidence)
            try:
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    text = log.read_text()
                    for line in text.splitlines():
                        if line.startswith("Investment OS: http://127.0.0.1:"):
                            base = line.split(" ", 2)[-1].rsplit("/apps/web/", 1)[0]
                            process_evidence["listener"] = base
                            break
                    else:
                        assert server.poll() is None, text
                        time.sleep(0.025)
                        continue
                    break
                else:
                    raise RuntimeError("Portal startup timed out")
                yield base
            finally:
                if server.poll() is None:
                    server.terminate()
                process_evidence["exit"] = server.wait(timeout=5)
                process_evidence["log_sha256"] = digest(log)

    opener = build_opener(ProxyHandler({}))

    def request(name, base, path, *, expected=200, as_json=True):
        try:
            response = opener.open(base + path, timeout=10)
        except HTTPError as exc:
            response = exc
        except URLError as exc:
            raise AssertionError((name, exc)) from exc
        with response:
            status, raw = response.code, response.read()
            kind = response.headers.get_content_type()
        body = out / (name + (".json" if as_json else ".html"))
        body.write_bytes(raw)
        responses.append({"name": name, "method": "GET", "url": base + path, "http": status,
                          "content_type": kind, "body_sha256": digest(body)})
        assert status == expected, (name, status, raw)
        assert kind == ("application/json" if as_json else "text/html"), (name, kind)
        return json.loads(raw) if as_json else raw.decode()

    native = command("original_03_snapshot", (SOURCE / REPLAY, SOURCE / RUN, "spy", "snapshot"))
    sealed_book = json.loads((SOURCE / ASSETS / "new_round_read.json").read_bytes())
    canonical_04 = json.loads((SOURCE / ASSETS / "actual_04_report.json").read_bytes())
    assert native == sealed_book
    assert native["events"][-1]["ledger_id"] == canonical_04["report"]["source_ledger_id"]
    damaged = out / "damaged_catalog_fixture.json"
    damaged.write_bytes((portal / CATALOG).read_bytes() + b" ")
    choose_damaged = (
        "import sys; from pathlib import Path; "
        "from domains.historical_performance import asset_research as a; "
        "case = a.SPY_SAME_DAY_CASE; _, digest, scope = a.CASE_CATALOGS[case]; "
        "a.CASE_CATALOGS[case] = (Path(sys.argv.pop(1)), digest, scope); a.main()"
    )
    refused = command("damaged_catalog_refused", ("-c", choose_damaged, damaged, "--state-dir", state,
                                                  "publish-preview", "--case", CASE), expected=2)
    assert refused["reason"] == "ASSET_RESEARCH_CATALOG_HASH_MISMATCH"
    assert publish("unknown_case_refused", "spy-option-physical-pending", expected=2)["reason"] == (
        "ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED")

    node = publish("first_publish")
    added = {key: publish("publish_" + key, key) for key in ("spy-etf", "spx-cash", "spx-20231020-put")}
    assert node["data"]["report"] == canonical_04["report"]
    opt = node["data"]["spy_same_day"]
    assert opt["contracts"] == 1 and opt["premium_multiplier_usd"] == 100
    assert [quote["bid_usd_per_point"] for quote in opt["quotes"]] == ["6.4500", "6.0200"]
    assert [quote["ask_usd_per_point"] for quote in opt["quotes"]] == ["6.4700", "6.0600"]
    assert opt["quotes"][1]["market_observation_utc"] is None
    assert opt["historical_project_received_at"] is opt["actual_cleared_cash_delivery_at"] is None
    assert opt["actual_fills_verified"] is opt["formal_admission"] is False
    assert opt["separate_physical_expiry"]["status"] == "PHYSICAL_EXPIRY_UNRESOLVED"
    assert opt["separate_physical_expiry"]["source_ledger_id"] != node["data"]["report"]["source_ledger_id"]
    assert [row["position_quantity"] for row in node["data"]["checkpoints"]] == [0, 1, 1, 0]
    available = node["available_at"]
    before = (datetime.fromisoformat(available) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
    path = API + "?" + urlencode({"case": CASE, "decision_at": available})
    pre_api = API + "?" + urlencode({"case": CASE, "decision_at": before})
    pre_page = PAGE + "?" + urlencode({"case": CASE, "decision_at": before})
    with serve("disabled", enabled=False) as base:
        assert request("disabled_api", base, path, expected=404)["error"] == "ASSET_RESEARCH_PREVIEW_DISABLED"
    db = state / "asset_research_preview.sqlite3"
    sqlite_sha = digest(db)
    pages, apis = [], []
    for stage in ("first", "reopen1", "reopen2"):
        with serve(stage, enabled=True) as base:
            history = request(stage + "_entry", base, HISTORY, as_json=False)
            assert PAGE in Links(history).hrefs
            landing = request(stage + "_listing", base, PAGE, as_json=False)
            page_path = PAGE + "?" + urlencode({"case": CASE})
            assert page_path in Links(landing).hrefs
            html = request(stage + "_spy_page", base, page_path, as_json=False)
            for text in ("Cboe Option EOD Summary", "6.4500", "6.4700", "6.0200", "6.0600",
                         "按卖一买入，支出 647.00 USD", "按买一卖出，收回 602.00 USD",
                         "9955.00 USD", "-0.45%", "研究模型假定零佣金", "旧样例仍有 1 张实物交割待查",
                         "实际报价事件时刻未知", "项目当年收件时间、实际券商成交与现金清算时间未知",
                         opt["separate_physical_expiry"]["source_ledger_id"], available,
                         canonical_04["report"]["report_id"], canonical_04["report"]["source_ledger_id"]):
                assert text in html, text
            payload = request(stage + "_spy_api", base, path)
            assert payload == {"status": "available", "decision_at": available, **node}
            pages.append(html)
            apis.append(payload)
            if stage == "first":
                assert request("before_first_appearance", base, pre_api) == {
                    "status": "not_yet_available", "decision_at": before}
                hidden = request("before_first_appearance_page", base, pre_page, as_json=False)
                assert "该时点尚无可用预览" in hidden and "9955.00" not in hidden
                assert request("legacy_alias_refused", base, API + "?case=spy-option-physical-pending",
                               expected=404)["error"] == "ASSET_RESEARCH_PREVIEW_UNKNOWN"
                admission_path = "/api/admitted-research-history/" + canonical_04["report"]["report_id"]
                request("admitted_report_absent", base, admission_path, expected=404)
                for key, expected in added.items():
                    answer = request(key + "_same_registry", base, API + "?" + urlencode(
                        {"case": key, "decision_at": expected["available_at"]}))
                    assert answer["data"] == expected["data"]
        assert digest(db) == sqlite_sha
        assert publish(stage + "_retry") == node and digest(db) == sqlite_sha
    assert pages[0] == pages[1] == pages[2] and apis[0] == apis[1] == apis[2]
    assert len({service["pid"] for service in services}) == 4
    assert all(service["exit"] == -15 for service in services)
    assert all(digest(path) == expected for path, expected in frozen.items())
    assert {p.name for p in state.iterdir()} == {".initialize.lock", "policies.sqlite3", "opportunities.sqlite3", db.name}
    return {"status": "PASS", "commands": commands, "services": services, "http_responses": responses,
            "available_at": available, "before_available_at": before, "scope": node["data"]["scope"],
            "report_id": node["data"]["report"]["report_id"], "ledger_id": node["data"]["report"]["source_ledger_id"],
            "event_upper_seq": node["data"]["report"]["event_upper_seq"],
            "model": opt, "closing_nav": "9955.00", "net_return_pct": "-0.45000000",
            "same_html_and_api_after_two_reopens": True, "same_preview_sqlite_after_all_retries": sqlite_sha,
            "frozen_inputs_before_after_sha256": {str(path): expected for path, expected in frozen.items()},
            "state_files": sorted(p.name for p in state.iterdir())}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--portal", type=Path, default=WAVE / "mirror" / PORTAL_DIR)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    out = args.out.resolve()
    result = verify(args.portal.resolve(), out)
    (out / "verification.json").write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps({k: result[k] for k in ("status", "available_at", "report_id", "ledger_id")}))
