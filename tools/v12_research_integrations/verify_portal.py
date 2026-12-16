"""Acceptance through the same local HTTP routes as the Portal forms."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4


API = "/api/research-tools"
PAGE = "/apps/web/research-tools"
CURRENT_MARA = "/api/research-history/mara-mvp?window=mara-mvp-2021-06-demo"


class LocalPortal:
    def __init__(self, base):
        url = urlsplit(base)
        if url.scheme != "http" or url.hostname != "127.0.0.1" or url.path:
            raise ValueError("Portal acceptance requires a local loopback origin")
        self.base = base
        self.http = build_opener(ProxyHandler({}))
        _, page = self.request(PAGE + "?section=research")
        self.token = re.search(rb'name="csrf" value="([a-zA-Z0-9_-]+)"', page)[1].decode()

    def request(self, path, body=None, *, form=False, expected=200, token=None, origin=None):
        req = Request(self.base + path)
        if body is not None:
            req.data = (urlencode(body) if form else json.dumps(body)).encode()
            req.add_header("Content-Type", "application/x-www-form-urlencoded" if form else "application/json")
            req.add_header("Origin", self.base if origin is None else origin)
            req.add_header("X-Portal-CSRF", self.token if token is None else token)
        try:
            with self.http.open(req, timeout=15) as response:
                status, payload = response.status, response.read()
        except HTTPError as error:
            status, payload = error.code, error.read()
        if status != expected:
            raise ValueError((path, status, expected, payload[:350]))
        return status, payload

    def call(self, body=None, *, expected=200, **options):
        return json.loads(self.request(API, body, expected=expected, **options)[1])

    def job(self, identifier):
        return json.loads(self.request(API + "?" + urlencode({"job": identifier}))[1])

    def submit(self, operation, params=None, request_id=None):
        return self.call({"action": "submit", "operation": operation, "params": params or {},
                          "request_id": request_id or uuid4().hex}, expected=202)

    def finish(self, identifier):
        deadline = time.monotonic() + 135
        while time.monotonic() < deadline:
            job = self.job(identifier)
            if job["status"] not in {"queued", "running"}:
                return job
            time.sleep(.15)
        raise TimeoutError(identifier)


def verify_controls(portal):
    for section, label in [("research", "研究与文档"), ("quant", "因子与模型"),
                           ("performance", "复盘与对账"), ("tools", "工具配置"), ("tasks", "任务与产物")]:
        _, page = portal.request(PAGE + "?" + urlencode({"section": section}))
        assert label in page.decode(), label
    bad = {"action": "submit", "operation": "dsa.research", "params": {}}
    assert portal.call(bad, expected=403, origin="http://example.invalid")["error"] == "INVALID_ORIGIN"
    assert portal.call(bad, expected=403, token="wrong")["error"] == "INVALID_CSRF"
    assert portal.call(bad, expected=400)["error"] == "INVALID_INTEGRATION_REQUEST"
    bad["request_id"] = uuid4().hex
    disabled = portal.call({"action": "settings", "tool": "dsa", "enabled": False})
    assert not disabled["enabled"]
    assert portal.call(bad, expected=409)["error"] == "INTEGRATION_DISABLED"
    assert portal.call({"action": "settings", "tool": "dsa", "enabled": True})["enabled"]
    assert portal.call({**bad, "params": {"paths": ["/etc/passwd"]}},
                       expected=400)["error"] == "UNKNOWN_INTEGRATION_INPUT"
    request = uuid4().hex
    with ThreadPoolExecutor(max_workers=3) as pool:
        submitted = list(pool.map(lambda _: portal.submit("dsa.research", request_id=request), range(3)))
    assert all(job["id"] == request for job in submitted)
    assert sum(job["id"] == request for job in portal.call()["jobs"]) == 1
    assert portal.call({**bad, "request_id": request, "operation": "dsa.evaluate"},
                       expected=409)["error"] == "INTEGRATION_REQUEST_CONFLICT"
    response = portal.finish(request)
    assert response["status"] == "succeeded", response

    # Exercise the actual browser form encoding and redirect, not just the JSON route.
    form_id = uuid4().hex
    _, html = portal.request(PAGE, {"csrf": portal.token, "action": "submit", "operation": "dsa.research",
                                   "request_id": form_id}, form=True)
    assert "个股与事件研究" in html.decode()
    assert portal.finish(form_id)["status"] == "succeeded"
    return response


def verify_cancellation(portal):
    # Check this last. A worker that already started might have produced an effect.
    identifier = portal.submit("dsa.research")["id"]
    cancelled = portal.call({"action": "cancel", "job": identifier})
    saved = portal.finish(identifier)
    assert saved == cancelled and saved["id"] == identifier
    if saved["started_at"] is None:
        assert saved["status"] == "cancelled" and saved["error"] is None
    else:
        assert (saved["status"], saved["error"]) == ("interrupted", "OUTCOME_UNKNOWN")
    return saved


def verify_history(portal, previous=None):
    url = CURRENT_MARA
    if previous is not None:
        at = previous.get("mara_decision_at")
        if not at:
            raise ValueError("Missing original historical query time. Keep the old receipt unverified.")
        url += "&" + urlencode({"decision_at": at, "ledger_id": previous["mara_ledger_id"],
                                "report_id": previous["mara_report_id"]})
    _, source = portal.request(url)
    view = json.loads(source)
    report = view["report"]
    feedback = view["feedback"]["feedback"]
    stamp = view["decision_at"]
    if not (isinstance(stamp, str) and stamp.endswith("Z")
            and view["config_history"]["as_of"] == stamp
            and view["strategy"] == "mara-mvp"
            and view["scope"] == feedback["scope"] == "historical_research_only"
            and view["feedback"]["status"] == "available"
            and view["run_id"] == feedback["run_id"]
            and report["report_id"] == feedback["report_id"]
            and report["valuation_as_of"] == feedback["valuation_as_of"]
            and report["net_return_pct"] == feedback["net_return_pct"]
            and report["closing_nav"] == "10137.91"
            and all(re.fullmatch("[0-9a-f]{64}", report[k]) for k in ("report_id", "source_ledger_id"))):
        raise ValueError("Historical report and feedback do not match")
    if datetime.fromisoformat(stamp.replace("Z", "+00:00")) < datetime.fromisoformat(feedback["available_at"].replace("Z", "+00:00")):
        raise ValueError("Feedback not yet available at the requested time")
    receipt = {"mara_decision_at": stamp, "mara_report_id": report["report_id"],
               "mara_ledger_id": report["source_ledger_id"], "mara_run_id": view["run_id"],
               "mara_readback": "available", "mara_response_sha256": sha256(source).hexdigest()}
    if previous is not None and any(previous.get(k) != v for k, v in receipt.items()):
        raise ValueError("Historical report changed at the original query time")
    return receipt


def reopen_jobs(portal, previous):
    jobs = previous["jobs"]
    if previous["statuses"] != {label: job["status"] for label, job in jobs.items()}:
        raise ValueError("Inconsistent saved job statuses")
    for label, job in jobs.items():
        if job["status"] != "succeeded" or portal.job(job["id"]) != job:
            raise ValueError(f"Reopened task differs or was not successful: {label}")
    return len(jobs)


def main():
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from quant_results_volume import require_external_output

    cli = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    cli.add_argument("base")
    cli.add_argument("output", type=Path)
    cli.add_argument("--operations", nargs="+", default=[])
    cli.add_argument("--controls", action="store_true")
    cli.add_argument("--restart-readback", type=Path)
    args = cli.parse_args()
    require_external_output(args.output)
    previous = None
    if args.restart_readback:
        if args.controls or args.operations:
            raise ValueError("Restart verification is read-only. Run new operations separately.")
        require_external_output(args.restart_readback)
        original = args.restart_readback.read_bytes()
        previous = json.loads(original)
        if not isinstance(previous, dict):
            raise ValueError("Invalid restart receipt")
    portal = LocalPortal(args.base)
    result = verify_history(portal, previous)
    result["jobs"] = {}
    if previous is not None:
        result["reopened_jobs"] = reopen_jobs(portal, previous)
        result["restart_source_sha256"] = sha256(original).hexdigest()
    if args.controls:
        control = verify_controls(portal)
        result["control_checks"] = ["existing Pages", "invalid origin", "invalid CSRF", "disable and enable",
                                    "reject arbitrary path", "parallel request replay dedupe", "request conflict",
                                    "cancel and readback", "form POST and redirect"]
        result["jobs"]["controls.dsa"] = control
    def evaluate(operation):
        params = {"query": "Alpha#1", "as_of": "2000-01-01T00:00:00Z"} if operation.endswith(":early") else {}
        name = operation.removesuffix(":early")
        job = portal.finish(portal.submit(name, params)["id"])
        return operation, job
    # Knowledge searches follow ingestion. The independent calls in each group can run concurrently.
    operations = list(args.operations)
    ingestion = "knowledge.ingest"
    if ingestion in operations:
        operations.remove(ingestion)
        key, job = evaluate(ingestion)
        result["jobs"][key] = job
    if operations:
        with ThreadPoolExecutor(max_workers=4) as pool:
            result["jobs"].update(pool.map(evaluate, operations))
    if "knowledge.search" in result["jobs"]:
        _, early = evaluate("knowledge.search:early")
        assert (early["status"], early["error"]) == ("failed", "KNOWLEDGE_SOURCE_UNAVAILABLE_AT_DECISION")
        no_match = portal.finish(portal.submit("knowledge.search", {"query": "Alpha 999"})["id"])
        assert no_match["status"] == "succeeded" and not no_match["artifact"]["result"]["hits"]
        result["knowledge_controls"] = {"future_source_rejected": early["id"], "empty_retrieval": no_match["id"]}
    if "dsa.notice" in result["jobs"]:
        repeat = portal.finish(portal.submit("dsa.notice")["id"])
        assert repeat["status"] == "succeeded" and repeat["artifact"]["result"]["status"] == "already_prepared"
        result["notice_repeat_deduped"] = repeat["id"]
    if "platform.catalog" in result["jobs"]:
        catalog = result["jobs"]["platform.catalog"]["artifact"]["result"]
        keys = {(row["definition_id"], row["component_id"]) for row in catalog["rows"]}
        assert len(keys) == 578 and len({key for key, _ in keys}) == 527
        params = {"section": "tasks", "job": result["jobs"]["platform.catalog"]["id"], "filter": "TALIB::WMA"}
        assert "当前显示 1 项" in portal.request(PAGE + "?" + urlencode(params))[1].decode()
    for operation in ("knowledge.search", "platform.compare", "vibe.reconcile", "vibe.valuation", "vibe.options",
                      "quantstats.replay", "pandera.snapshot"):
        if operation in result["jobs"]:
            job = result["jobs"][operation]
            if job["status"] != "succeeded":
                continue
            query = urlencode({"section": "tasks", "job": job["id"]})
            html = portal.request(PAGE + "?" + query)[1]
            assert "查看完整产物和接收回执".encode() in html, operation
            if operation in {"quantstats.replay", "pandera.snapshot"}:
                output = job["artifact"]["result"]
                assert output["report_id"] == result["mara_report_id"], operation
                assert output["ledger_id"] == result["mara_ledger_id"], operation
    if args.controls:
        result["cancellation"] = verify_cancellation(portal)
    result["statuses"] = {label: job["status"] for label, job in result["jobs"].items()}
    if previous is not None:
        result["jobs"] = previous["jobs"]
        result["statuses"] = previous["statuses"]
    require_external_output(args.output)
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps({key: value for key, value in result.items() if key != "jobs"}, ensure_ascii=False))
    if any(status != "succeeded" for status in result["statuses"].values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
