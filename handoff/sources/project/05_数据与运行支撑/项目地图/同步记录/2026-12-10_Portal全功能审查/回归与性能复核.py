"""Audit the local Portal using a copied state directory and actual bounded jobs."""

from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter
from urllib.parse import urlencode


ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tools/v12_research_integrations"))
from verify_portal import API, CURRENT_MARA, PAGE, LocalPortal


def distribution(values):
    return {"runs": len(values), "median_ms": round(median(values), 2),
            "min_ms": round(min(values), 2), "max_ms": round(max(values), 2)}


def audit_risk():
    sys.path.insert(0, str(ROOT / "03_风控与交易执行/V1.2自有模拟"))
    from historical_risk import FIELDS, Rejected, audit

    replay = ROOT / "05_数据与运行支撑/项目地图/V1.2中控联调/historical_mvp_run_005/03_book.json"
    book = json.loads(replay.read_bytes())
    risk = book["config"]["mvp_risk_limits"]
    limits = {key: Decimal(risk[key]) for key in FIELDS}
    okay = audit(book["events"], limits, risk["max_positions"])
    for field, limit, code in (("max_position_pct", "5", "POSITION_CONCENTRATION_EXCEEDED"),
                               ("max_order_qty", "10", "ORDER_QUANTITY_LIMIT_EXCEEDED")):
        try:
            audit(book["events"], limits | {field: Decimal(limit)}, risk["max_positions"])
        except Rejected as error:
            assert error.code == code
            if field == "max_position_pct":
                max_position_denial = error.evidence
            else:
                max_order_denial = error.evidence
        else:
            raise AssertionError(code)
    return {"baseline": okay, "position_limit_rejected": max_position_denial, "order_limit_rejected": max_order_denial,
            "scope": "original 03 historical replay risk rules and ledger checkpoints"}


def calls(portal, path, count, valid, parallel=1):
    def one(_):
        started = perf_counter()
        try:
            status, raw = portal.request(path)
            assert status == 200 and valid(raw)
            return {"ms": (perf_counter() - started) * 1000, "bytes": len(raw)}
        except Exception as error:
            return {"error": type(error).__name__, "detail": str(error)[:220]}

    with ThreadPoolExecutor(max_workers=parallel) as executor:
        results = list(executor.map(one, range(count)))
    successes = [row["ms"] for row in results if "ms" in row]
    return {"parallel": parallel, "attempted": count, "errors": count - len(successes),
            "latency": distribution(successes) if successes else {}, "requests": results}


def timed_jobs(portal, operation, count, parallel, result_valid):
    def run(_):
        started = perf_counter()
        submitted = portal.submit(operation)
        result = portal.finish(submitted["id"])
        ended = perf_counter()
        status = result["status"]
        receipt = {"id": result["id"], "status": status, "error": result["error"],
                   "client_ms_including_poll": (ended - started) * 1000}
        if status == "succeeded" and result_valid(result["artifact"]["result"]):
            submitted_at = datetime.fromisoformat(result["created_at"])
            started_at = datetime.fromisoformat(result["started_at"])
            ended_at = datetime.fromisoformat(result["ended_at"])
            receipt["queue_ms"] = (started_at - submitted_at).total_seconds() * 1000
            receipt["server_ms"] = (ended_at - submitted_at).total_seconds() * 1000
            receipt["output_validated"] = True
        return receipt

    with ThreadPoolExecutor(max_workers=parallel) as executor:
        rows = list(executor.map(run, range(count)))
    valid_rows = [row for row in rows if row.get("output_validated")]
    return {"operation": operation, "attempted": count, "parallel": parallel, "errors": count - len(valid_rows),
            "server_total": distribution([row["server_ms"] for row in valid_rows]) if valid_rows else {},
            "queue": distribution([row["queue_ms"] for row in valid_rows]) if valid_rows else {}, "jobs": rows}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    portal = LocalPortal(args.base)
    state = portal.call()
    factor = next(row for row in state["jobs"] if row["operation"] == "platform.catalog" and row["status"] == "succeeded")
    factor_html = PAGE + "?" + urlencode({"section": "tasks", "job": factor["id"]})
    snapshots = {}
    endpoints = {
        "policy": "/api/user-config?strategy=value",
        "research_current": "/api/opportunities?scope=current",
        "research_replay": "/api/opportunities?scope=research_replay",
        "simulation_summary": "/api/simulation/latest",
        "close_worker": "/api/research-close-worker",
        "mara_report": CURRENT_MARA,
    }
    for name, path in endpoints.items():
        for expected in (200, 404, 400):
            try:
                status, raw = portal.request(path, expected=expected)
            except ValueError:
                continue
            payload = json.loads(raw)
            if name == "policy":
                payload = {"effective_status": payload["effective_status"], "effective": bool(payload["effective"])}
            elif name.startswith("research_") and "items" in payload:
                payload = {"scope": payload["scope"], "items": len(payload["items"]),
                           "status_distribution": {key: sum(row.get("display_status") == key for row in payload["items"])
                                                   for key in sorted({row.get("display_status", "unknown") for row in payload["items"]})}}
            elif name == "mara_report":
                payload = {"report_id": payload["report"]["report_id"], "nav": payload["report"]["closing_nav"],
                           "feedback": payload["feedback"]["status"]}
            snapshots[name] = {"http": status, "result": payload}
            break
    initial = calls(portal, "/apps/web/", 10, lambda raw: b"Investment OS" in raw)
    history = calls(portal, CURRENT_MARA, 10, lambda raw: json.loads(raw)["report"]["closing_nav"] == "10137.91")
    catalog = calls(portal, factor_html, 10, lambda raw: "当前显示 578 项".encode() in raw)
    parallel_catalog = calls(portal, factor_html, 20, lambda raw: "当前显示 578 项".encode() in raw, parallel=4)
    # Use positive native results rather than treating job acceptance as completed work.
    research_jobs = timed_jobs(portal, "dsa.research", 6, 4,
                               lambda result: len(result["evidence"]) == 2 and bool(result["counter_evidence"]))
    wma_jobs = timed_jobs(portal, "platform.compare", 5, 1,
                          lambda result: (result["finite_pairs"], result["mismatches"]) == (253, 0))
    data = {"snapshots": snapshots, "risk_replay": audit_risk(), "performance": {"shell_http": initial,
            "historical_report_http": history, "catalog_http": catalog,
            "catalog_http_burst": parallel_catalog, "research_jobs": research_jobs, "wma_jobs": wma_jobs}}
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps({"snapshots": snapshots, "risk_replay": data["risk_replay"],
                      "performance": {key: {field: value for field, value in result.items()
                                            if field not in {"requests", "jobs"}}
                                      for key, result in data["performance"].items()}}, ensure_ascii=False))


if __name__ == "__main__":
    main()
