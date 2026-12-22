"""Bind external research output to the current project's own historical evidence."""

from datetime import UTC, datetime
from zoneinfo import ZoneInfo
from decimal import Decimal
import json
import math
import re
import sqlite3
import subprocess
from contextlib import closing
from hashlib import file_digest, sha256

from ..control.storage import PORTAL, guard, check_database, regular_file

from ..historical_performance import data
from .store import OPERATIONS, PROJECT, digest, now, tool_python
from .tracking_source import REVIEW_OPERATIONS, matches_upstream, receipt_matches, review_tool
from .tracking_source import METRIC_OPERATIONS, check_metrics, check_vibe, published_metrics, read_source


MARA_WINDOW = "mara-mvp-2021-06-demo"
MARA_CASE = PROJECT / "05_数据与运行支撑/项目地图/V1.2中控联调/historical_mvp_run_005"
FACTOR_HISTORY = PROJECT / "因子研究与量化选股/V1.2全量验收/historical_scope_current.json"


# Only the reviewed local paper revision and historical research receipt are supported.
PAPER_INDEX = "5558c409ad7e71313a01114d4bfde1455489d7ac196d680e3b83efc031f4057a"
CARD_RECEIPT = "3cc59dae52fe5c926886ec1469124d94f9c3cefac91dc56dbb8a09616bd7c45d"
NEW_YORK = ZoneInfo("America/New_York")
CITED_OPERATIONS = REVIEW_OPERATIONS | {"dsa.research", "dsa.evaluate", "dsa.notice", "knowledge.ingest", "knowledge.search"}


def _require_source(ok):
    if not ok:
        raise ValueError("INTEGRATION_CITATION_MISMATCH")


def _document(path, expected=None):
    relative = path.relative_to(PROJECT)
    actual = path.resolve(strict=True)
    _require_source(".." not in relative.parts and actual in (path, guard.ROOT / relative))
    raw = actual.read_bytes()
    pin = sha256(raw).hexdigest()
    _require_source(expected is None or pin == expected)
    return raw, {"path": str(relative), "sha256": pin}


def _research_card(result, received_at):
    raw, receipt_ref = _document(MARA_CASE / "02_research_receipt.json", CARD_RECEIPT)
    receipt = json.loads(raw)
    case_path = MARA_CASE.parents[1] / "V1.2并行分派/research/wave14/mara_case.json"
    raw, case_ref = _document(case_path, receipt["case_hash"])
    case = json.loads(raw)
    raw, card_ref = _document(MARA_CASE / "01_card.json")
    card = json.loads(raw)
    cutoff = data.instant(card["decision_at"])
    _require_source(card == case["card"] and card["card_id"] == receipt["card_id"]
                    == digest({k: v for k, v in card.items() if k != "card_id"})
                    and card["execution_eligible"] is False and card["order_target"] is None
                    and receipt["order_authorization"] is False and receipt["analysis_target"] is None
                    and receipt["decision_at"] == card["decision_at"]
                    and receipt["score_security_id"] == card["licensed_score_security_id"]
                    and data.instant(receipt["received_at"]) <= received_at)
    evidence, excluded, refs = [], [], [case_ref, card_ref, receipt_ref]
    for item in case["archival_evidence"]:
        record = item["data"]
        if max(data.instant(record[k]) for k in ("published_at", "effective_at", "available_at")) > cutoff:
            excluded.append(item["id"])
        elif item["id"] in card["evidence_ids"]:
            _, link = _document(PROJECT / record["path"], record["sha256"])
            refs.append(link)
            evidence.append(dict(source_id=item["id"], revision=record["revision"], source=record["url"],
                                 published_at=record["published_at"], available_at=record["available_at"],
                                 received_at=record["ingested_at"]))
    expected = {k: card[k] for k in ("card_id", "symbol", "decision", "decision_at", "valid_until",
                                      "invalidation_rule", "buy_price_cap", "supporting_evidence", "counter_evidence")}
    expected.update(security_id=receipt["score_security_id"], scope="historical_research_only",
                    input_refs=refs, research_receipt=receipt["receipt_id"],
                    actual_project_received_at=receipt["received_at"], evidence=evidence,
                    future_evidence_excluded=excluded, upstream_calls=["render_analysis_context_pack_overview"])
    _require_source([e["source_id"] for e in evidence] == card["evidence_ids"]
                    and set(result) == set(expected) | {"overview", "limitations"}
                    and digest({k: result[k] for k in expected}) == digest(expected))
    by_id = {e["source_id"]: e["source"] for e in evidence}
    summary = result["overview"]
    blocks = [(b["key"], b["status"], b["source"]) for b in summary["blocks"]]
    _require_source(summary["subject"]["code"] == card["symbol"] and summary["created_at"] == receipt["received_at"]
                    and summary["counts"]["available"] == len(evidence) and summary["counts"]["missing"] == 1
                    and blocks == [("quote", "missing", None),
                                   ("fundamentals", "available", by_id["edgar_amendment_and_class"]),
                                   ("news", "available", by_id["issuer_q1"])])


# The fixed historical sample is checked against its original evidence.
# Matching the archived observation does not validate returns or run a backtest.
MARA_RUN_SHA = "87aaa97678c95a473dc84c2bef05ec541421ca92de6fddfdbe61fca827512b9c"
MARA_MARKET_SHA = "cabc2ac12a454c87393c69846c623f6fa4dba601e9a9edeb5327dd3ca3c35712"
MARA_OBSERVATION_SHA = "e95671f078aee3addbbd984679daf5583c2fb56e55f607d951b17a54b298c720"


def _bound_file(binding):
    path = PROJECT / binding["path"]
    relative = path.relative_to(PROJECT)
    actual = path.resolve(strict=True)
    _require_source(".." not in relative.parts and actual in (path, guard.ROOT / relative))
    with actual.open("rb") as stream:
        _require_source(file_digest(stream, "sha256").hexdigest() == binding["sha256"])
    return {"path": str(relative), "sha256": binding["sha256"]}


def _archived_observation(result, run, received_at, native):
    raw, target_ref = _document(MARA_CASE / "02_target.json",
                                "dd0cea4bc2750fac1046e75d345ad48073c12e802ad6f965461dc1bae9941571")
    record = json.loads(raw)
    target = record["target"]
    raw, market_ref = _document(MARA_CASE / "05_market_input.json", MARA_MARKET_SHA)
    market = json.loads(raw)
    binding = market["source_bindings"]
    position, = target["positions"]
    decision = data.instant(target["decision_at"])
    session = data.instant(market["open_at"])
    observation = result["outcome"]
    _require_source(digest(target) == record["target_id"] == run["target_id"]
                    and native["ledger_id"] == run["ledger_id"] and native["report_id"] == run["report_id"]
                    and decision < session < data.instant(market["close_at"]) <= received_at
                    and data.instant(native["valuation_as_of"]) <= received_at
                    and position["security_id"] == "SHARADAR:192581" and Decimal(position["target_weight"]) > 0
                    and observation["anchor_date"] == decision.astimezone(NEW_YORK).date().isoformat()
                    and digest(observation) == MARA_OBSERVATION_SHA)
    expected = dict(scope="historical_research_only", symbol="MARA", security_id=position["security_id"],
                    decision_at=target["decision_at"], source_target_id=run["target_id"],
                    observed_session=session.astimezone(NEW_YORK).date().isoformat(), outcome=observation,
                    upstream_calls=["BacktestEngine.evaluate_decision_signal"],
                    limitations=["Direction comes from the frozen positive 02 research target, not a DSA or 01 buy signal.",
                                 "One close-to-close observation, with no fill, cost, or intraday ordering claim."])
    _require_source(digest({k: v for k, v in result.items() if k != "input_refs"}) == digest(expected))
    refs = [target_ref, market_ref, _bound_file(binding), _bound_file(binding["receipt"])]
    _require_source(result["input_refs"] == refs)


def _one_row(path, query, args):
    check_database(path)
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        row, = db.execute(query, args).fetchall()
    return row


def _preview_claim(root, identifier, close, received_at):
    workload = dict(stocks=["MARA"], portfolio=None, market_review_enabled=False, market_review_region="us",
                    report_language="zh", report_type="simple",
                    options=dict(no_notify=True, no_market_review=True, dry_run=True, force_run=False, single_notify=False))
    occurrence = close.astimezone(UTC).isoformat()
    claimed, = _one_row(root / "work/dsa_notice.sqlite3",
                        "SELECT claimed_at FROM scheduled_analysis_claims WHERE occurrence=? AND workload=?",
                        (occurrence, digest(workload)))
    db_path = root / "jobs.sqlite3"
    check_database(db_path)
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        rows = db.execute("SELECT id, started_at, ended_at, status, params FROM jobs "
                          "WHERE operation='dsa.notice' AND started_at IS NOT NULL").fetchall()
    _require_source(math.isfinite(claimed) and close.timestamp() <= claimed <= received_at.timestamp())
    owners = []
    current = []
    for job, start, end, state, params in rows:
        started = data.instant(start)
        ended = data.instant(end) if end is not None else None
        if started.timestamp() <= claimed and (ended is None or claimed <= ended.timestamp()):
            owners.append((job, state))
        if job == identifier:
            _require_source(started <= received_at and json.loads(params) == {}
                            and ((state == "running" and ended is None) or
                                 (state == "succeeded" and ended is not None and started <= ended)))
            current.append(started)
    # A timestamp cannot identify the first request if worker intervals overlap.
    (owner, owner_state), = owners
    started, = current
    if owner == identifier:
        return "preview_ready"
    _require_source(owner_state == "succeeded" and started.timestamp() > claimed)
    return "already_prepared"


def _notice(result, run, run_ref, root, identifier, received_at):
    raw, report_ref = _document(MARA_CASE / "04_report.json",
                                "cd1f5ffa5bc59ee44de4f2afcb4ee822b9d0594144bf57aa40538290ef5e792e")
    report = json.loads(raw)
    close = data.instant(report["valuation_as_of"]).astimezone(NEW_YORK).replace(
        hour=16, minute=0, second=0, microsecond=0)
    _require_source(report["source_ledger_id"] == run["ledger_id"] and report["report_id"] == run["report_id"]
                    and report["closing_nav"] == run["closing_nav"] and report["currency"] == "USD")
    expected = dict(scope="historical_research_only", symbol="MARA", input_refs=[report_ref, run_ref],
                    upstream_calls=["evaluate_notification_noise", "claim_scheduled_analysis"],
                    source_ledger_id=run["ledger_id"], report_id=run["report_id"], historical_session_close=close.isoformat(),
                    status=_preview_claim(root, identifier, close, received_at), delivery="local_preview_only",
                    content=f"MARA 历史研究复盘 · {close.date().isoformat()} · 期末净值 {report['closing_nav']} 美元",
                    notice_gate="allowed", external_delivery_attempts=0,
                    limitations=["No standing schedule, live market data, or external delivery was configured."])
    _require_source(digest(expected) == digest(result))


def _paper_index(root):
    path = root / "work/knowledge/papers.sqlite3"
    check_database(path)
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        entry, = db.execute("SELECT revision_id, index_sha256, body FROM paper_revision WHERE source_id=?",
                            ("arXiv:1601.00991v3",)).fetchall()
    revision, pin, text = entry
    _require_source(pin == PAPER_INDEX == sha256(text.encode()).hexdigest())
    index = json.loads(text)
    manifest = index["manifest"]
    pdf = PROJECT / manifest["input_path"]
    _document(pdf, manifest["source_sha256"])
    raw, _ = _document(pdf.with_name("source_receipt.json"), manifest["source_receipt_sha256"])
    receipt = json.loads(raw)
    _require_source(manifest["revision_id"] == revision and manifest["source_sha256"] == receipt["sha256"]
                    and manifest["source_uri"] == receipt["url"]
                    and data.instant(receipt["downloaded_at_utc"]) == data.instant(manifest["available_at"]))
    return index


# Rebuild the retriever input from the verified revision, never from the returned hits.
# The project keeps BM25 and its English stemmer in the knowledge worker environment.
_RANK_QUERY = """
import json, sys
sys.path.insert(0, sys.argv[1])
import bm25s, Stemmer
query, texts = json.load(sys.stdin)
options = dict(stemmer=Stemmer.Stemmer("english"), show_progress=False)
model = bm25s.BM25()
model.index(bm25s.tokenize(texts, stopwords="en", **options), show_progress=False)
ids, scores = model.retrieve(bm25s.tokenize(query, **options), k=min(len(texts), 3), show_progress=False)
print(json.dumps([[int(i), float(s)] for i, s in zip(ids[0], scores[0]) if s > 0], allow_nan=False))
"""


def _verify_ranking(query, chunks, hits):
    _require_source(isinstance(query, str) and 1 <= len(query.strip()) <= 300)
    if not chunks:
        _require_source(not hits)
        return
    keys = list(chunks)
    texts = [f"chunk_index: {i}\n\n{chunks[key]['text']}".strip() for i, key in enumerate(keys)]
    library = PROJECT / "tools/four_project_env/knowledge"
    result = subprocess.run(["/usr/bin/sandbox-exec", "-p", "(version 1) (allow default) (deny network*) (deny file-write*)",
                             str(tool_python("knowledge")), "-I", "-B", "-c", _RANK_QUERY, str(library)],
                            input=json.dumps([query, texts]), text=True, check=True, timeout=20,
                            capture_output=True, cwd=library,
                            env={"PATH": "/usr/bin:/bin", "LC_CTYPE": "UTF-8", "OPENBLAS_NUM_THREADS": "1"})
    expected = [[keys[i], score] for i, score in json.loads(result.stdout)]
    _require_source(digest(expected) == digest([[hit["chunk_id"], hit["score"]] for hit in hits]))


def _citations(operation, result, params, root, received_at):
    index = _paper_index(root)
    manifest = index["manifest"]
    _require_source(params.get("paper_id", manifest["source_id"]) == manifest["source_id"])
    cutoff = data.instant(result["decision_at"])
    if "decision_at" in params:
        _require_source(cutoff == data.instant(params["decision_at"]))
    _require_source(max(data.instant(manifest[k]) for k in ("available_at", "received_at")) <= cutoff <= received_at
                    and ("as_of" not in params or data.instant(params["as_of"]) == cutoff))
    expected = dict(manifest, consumer="01", index_sha256=PAPER_INDEX, decision_at=result["decision_at"])
    if operation == "knowledge.search":
        query = params.get("query", "Alpha 1")
        hits = result["hits"]
        _require_source(isinstance(hits, list) and len(hits) <= 3)
        expected.update(query=query, hits=hits, status="matches" if hits else "no_match")
        formula = re.fullmatch(r"\s*alpha\s*#?\s*([1-9][0-9]{0,2})\s*", query, re.I)
        marker = re.compile(r"\balpha\s*#?\s*" + formula[1] + r"\s*:", re.I) if formula else None
        chunks = {c["chunk_id"]: c for c in index["chunks"] if not marker or marker.search(c["text"])}
        seen = set()
        for hit in hits:
            chunk = chunks[hit["chunk_id"]]
            page, text = chunk["page_number"], chunk["text"]
            start = marker.search(text).start() if marker else 0
            offset = index["pages"][str(page)].find(text)
            score = hit["score"]
            _require_source(offset >= 0 and chunk["chunk_id"] not in seen
                            and type(score) in (float, int) and math.isfinite(score) and score > 0)
            seen.add(chunk["chunk_id"])
            citation = dict(chunk_id=chunk["chunk_id"], page=page, score=score,
                            locator=f"{manifest['source_uri']}#page={page}",
                            excerpt=text[start:start + 140], exact_text_offset=offset + start)
            _require_source(digest(citation) == digest(hit))
        _verify_ranking(query, chunks, hits)
        expected.update(method="QuantMind BM25 from reopened local page index",
                        limitations=["Lexical retrieval only. Page citations are evidence for human review."])
    else:
        expected.update(method="QuantMind physical-page PDF parsing and chunking",
                        limitations=["No remote embedding, model-generated summary, or formal factor extraction was used."])
    _require_source(set(result) == set(expected)
                    and digest({k: result[k] for k in expected}) == digest(expected))


def check_citations(operation, result, params, root, received_at, *, identifier=None, native=None):
    try:
        if operation in REVIEW_OPERATIONS:
            review_tool(operation, params, result, data.instant(received_at), native, root, identifier)
        elif operation == "dsa.research":
            _require_source(not params)
            _research_card(result, data.instant(received_at))
        elif operation in {"dsa.evaluate", "dsa.notice"}:
            _require_source(not params)
            raw, run_ref = _document(MARA_CASE / "RESULT.json", MARA_RUN_SHA)
            run = json.loads(raw)
            received = data.instant(received_at)
            if operation == "dsa.evaluate":
                _archived_observation(result, run, received, native)
            else:
                _notice(result, run, run_ref, root, identifier, received)
        elif operation in {"knowledge.ingest", "knowledge.search"}:
            _citations(operation, result, params, root, data.instant(received_at))
        else:
            raise ValueError("INVALID_CITATION_OPERATION")
    except (AttributeError, KeyError, IndexError, TypeError, ArithmeticError, RuntimeError,
            ValueError, OSError, sqlite3.Error, subprocess.SubprocessError) as exc:
        raise ValueError("INTEGRATION_PAGE_EVIDENCE_INVALID") from exc


def _cashflow_reference(jobs_root, params, result):
    from .cashflow_source import scenario_inputs

    inputs = scenario_inputs(jobs_root, params)
    rate = Decimal(inputs["discount_pct"]) / 100
    expected_pv = sum(Decimal(row["projected_cash_usd"]) / (1 + rate) ** row["year"] for row in inputs["projection"])
    if (any(result.get(key) != value for key, value in inputs.items())
            or result["scope"] != "research_cash_flow_scenario" or result["execution_eligible"] is not False
            or result["upstream_call"] != "fundmath.npv"
            or abs(Decimal(result["present_value_usd"]) - expected_pv) > Decimal("0.01")):
        raise ValueError("CASHFLOW_RESEARCH_SCENARIO_MISMATCH")
    reference = {key: inputs[key] for key in ("source_job_id", "source_artifact_sha256", "source_receipt_sha256", "filing")}
    reference["automatic_publication"] = False
    return reference


def _archive_reference(root, params, result):
    """Verify the recorded run in place. Never open a URI supplied by the tracking database."""
    run = result["mlflow_run_id"]
    _require_source(re.fullmatch("[a-f0-9]{32}", run) and result["artifact_path"] == "accepted-artifact.json"
                    and result["run_status"] == "FINISHED" and result["readback_verified"] is True)
    path = root / "mlflow/tracking.sqlite3"
    directory = root / "mlflow/artifacts" / run / "artifacts"
    artifact = directory / "accepted-artifact.json"
    check_database(path)
    _require_source(directory.resolve() == directory and regular_file(artifact))
    identifier = params["source_job_id"]
    operation, pin, source = read_source(root, identifier)
    receipt = source["receipt"]
    reference = dict(source_job_id=identifier, source_operation=operation,
                     source_artifact_sha256=pin, source_receipt_sha256=source["receipt_sha256"])
    fields = dict(reference, source_tool_version=receipt["upstream"]["commit"],
                  source_input_sha256=receipt["input_sha256"])
    native = receipt["native_reference"]
    fields.update({key: native[key] for key in ("report_id", "ledger_id", "source_run_id") if key in native})
    values = source["result"]
    keys = ("compounded_return_pct", "max_drawdown_magnitude_pct", "observations",
            "rows_validated", "native_closing_nav", "native_fees")
    metrics = {key: float(values[key]) for key in keys if key in values}
    if "fixed_path_scenarios" in values:
        metrics["scenario_count"] = len(values["fixed_path_scenarios"])
    _require_source(metrics and all(math.isfinite(n) for n in metrics.values()))
    _require_source(all(result[key] == value for key, value in fields.items())
                    and digest(result["metrics"]) == digest(metrics))
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN")
        row, = db.execute("""
            SELECT r.run_uuid, r.experiment_id, r.artifact_uri FROM runs r
            JOIN experiments e ON e.experiment_id=r.experiment_id
            JOIN tags t ON t.run_uuid=r.run_uuid
            WHERE e.name='Portal non-factor research' AND e.lifecycle_stage='active'
              AND r.lifecycle_stage='active' AND r.status='FINISHED' AND r.start_time<=r.end_time
              AND t.key='portal_source_job' AND t.value=?
        """, (identifier,)).fetchall()
        _require_source(row[:2] == (run, int(result["experiment_id"])))
        locations = {directory.as_uri()}
        legacy = PORTAL / "local/research-integrations/mlflow/artifacts" / run / "artifacts"
        if legacy.resolve() == directory:
            locations.add(legacy.as_uri())
        _require_source(row[2] in locations)
        tag, = db.execute("SELECT value FROM tags WHERE run_uuid=? AND key='portal_source_artifact_sha256'",
                          (run,)).fetchall()
        _require_source(tag == (pin,))
        stored = db.execute("SELECT key,value FROM params WHERE run_uuid=?", (run,)).fetchall()
        latest = db.execute("SELECT key,value,is_nan FROM latest_metrics WHERE run_uuid=?", (run,)).fetchall()
        _require_source(sorted(stored) == sorted(fields.items())
                        and sorted(latest) == sorted((key, value, 0) for key, value in metrics.items()))
        _require_source(digest(json.loads(artifact.read_bytes())) == digest(source))
    return dict(reference, formal_nav_effect="none")


def _derived_reference(operation, root, params, result):
    try:
        if operation == "mlflow.archive":
            return _archive_reference(root, params, result)
        return _cashflow_reference(root, params, result)
    except (AttributeError, KeyError, IndexError, TypeError, ArithmeticError, RuntimeError,
            ValueError, OSError, sqlite3.Error) as exc:
        raise ValueError("DERIVED_RESEARCH_EVIDENCE_INVALID") from exc


def _check_policy_result(result, reference):
    expected = dict(policy=reference["policy"], findings=reference["findings"], rows_checked=1,
                    validation_status="rejected" if reference["findings"] else "accepted",
                    configuration_changed=False)
    if digest(result) != digest(expected):
        raise ValueError("PANDERA_POLICY_READBACK_MISMATCH")


def _check_policy_display(detail, root):
    """Recheck the selected historical version, even after a later policy takes effect."""
    artifact = detail["artifact"]
    try:
        reference = native_reference("01", "pandera.policy", detail["params"], root)
        _require_source(digest(reference) == digest(artifact["receipt"]["native_reference"]))
        _require_source(datetime.fromisoformat(reference["policy"]["saved_at"])
                        <= datetime.fromisoformat(detail["created_at"]))
        _check_policy_result(artifact["result"], reference)
    except (AttributeError, KeyError, TypeError, ArithmeticError, ValueError, RuntimeError, OSError, sqlite3.Error) as exc:
        raise ValueError("PANDERA_POLICY_READBACK_MISMATCH") from exc


def check_display_receipt(detail, root):
    artifact = detail["artifact"]
    _require_source(receipt_matches(detail, artifact))
    op = detail["operation"]
    if op == "pandera.policy":
        _check_policy_display(detail, root)
    if op in {"vibe.cashflow", "mlflow.archive"}:
        reference = _derived_reference(op, root, detail["params"], artifact["result"])
        _require_source(digest(reference) == digest(artifact["receipt"]["native_reference"]))
    if op in CITED_OPERATIONS:
        receipt = artifact["receipt"]
        check_citations(op, artifact["result"], detail["params"], root, receipt["received_at"],
                        identifier=detail["id"], native=receipt["native_reference"])


def native_reference(consumer, operation, params, jobs_root=None):
    if operation == "pandera.policy":
        from ..user_config.validation_source import native_findings, selected_policy

        check_database(jobs_root.parent / "policies.sqlite3")
        record, reference = selected_policy(jobs_root, params)
        return {"policy": reference, "findings": native_findings(record), "formal_nav_effect": "none"}
    if operation == "exchange_calendars.preview":
        from ..data_support.calendar_preview import baseline

        source = baseline()
        return {**source, "formal_nav_effect": "none"}
    if operation == "apprise.preview":
        from .notice_preview import from_report

        return from_report(params.get("as_of"))
    if consumer == "01" and operation == "dsa.research":
        card = json.loads((MARA_CASE / "01_card.json").read_bytes())
        if card["decision"] != "research_observation_only" or card["execution_eligible"]:
            raise ValueError("RESEARCH_CARD_SCOPE_CHANGED")
        return {"card_id": card["card_id"], "security_id": card["licensed_score_security_id"],
                "symbol": card["symbol"], "decision_at": card["decision_at"], "review_only": True}
    if consumer == "02":
        current = json.loads(FACTOR_HISTORY.read_bytes())
        if (current["definitions"], current["components"]) != (527, 578):
            raise ValueError("FROZEN_CATALOG_SCOPE_CHANGED")
        return {"definitions": 527, "components": 578, "inventory": current["sources"]["frozen_catalog"],
                "historical_backfill": "paused", "strategy_adoption": "paused"}
    if operation in METRIC_OPERATIONS:
        return published_metrics(params, now())[0]
    if consumer == "04" and operation != "vibe.options":
        # The same sealed native reader serves the Portal page. It verifies the publication receipt.
        entry = data.window_entries(MARA_WINDOW, data.windows())["mara-mvp"]
        report = data.single_view(entry)["report"]
        if report is None:
            raise ValueError("NATIVE_REPORT_NOT_YET_AVAILABLE")
        return {"source_run_id": entry.run_id, "ledger_id": report["source_ledger_id"],
                "report_id": report["report_id"], "valuation_as_of": report["valuation_as_of"],
                "formal_nav_effect": "none"}
    return {"scope": "local_research", "automatic_publication": False}


def receive(identifier, operation, params, payload, *, jobs_root=None):
    """Seal a sidecar receipt with its native context. A receipt cannot become an order or official score."""
    consumer = OPERATIONS[operation][0]
    if (payload["operation"], payload["consumer"]) != (operation, consumer):
        raise ValueError("INTEGRATION_ACTION_MISMATCH")
    source = payload["upstream"]
    if not matches_upstream(operation, source):
        raise ValueError("INTEGRATION_CHECKOUT_MISMATCH")
    result = payload["result"]
    if not isinstance(result, dict) or not result:
        raise ValueError("INTEGRATION_EMPTY_ARTIFACT")
    if operation in {"mlflow.archive", "vibe.cashflow"}:
        reference = _derived_reference(operation, jobs_root, params, result)
    elif operation in METRIC_OPERATIONS:
        reference = check_metrics(operation, params, result, now())
    else:
        reference = native_reference(consumer, operation, params, jobs_root)
    if operation in {"pypfopt.shadow", "nautilus.shadow"}:
        from .shadow_source import execution_receipt, portfolio_receipt

        check_shadow = portfolio_receipt if operation == "pypfopt.shadow" else execution_receipt
        reference = check_shadow(result)
    if operation == "edgartools.filings":
        from .edgar_source import source_result

        expected, _ = source_result(jobs_root / "work" / identifier, params)
        if result != expected:
            raise ValueError("SEC_FILING_READBACK_MISMATCH")
        reference = {"cik": expected["cik"], "symbol": expected["symbol"], "sources": expected["sources"],
                     "automatic_publication": False}
    binding_keys = {
        "dsa.research": {"card_id": "card_id", "security_id": "security_id", "decision_at": "decision_at"},
        "platform.catalog": {"definitions": "definitions", "components": "components"},
        "vibe.reconcile": {"source_ledger_id": "ledger_id", "report_id": "report_id"},
        "vibe.experiment": {"source_ledger_id": "ledger_id", "report_id": "report_id"},
        "exchange_calendars.preview": {key: key for key in ("registry_sha256", "schedule_sha256",
                                                           "authority_sha256", "approved_run_count",
                                                           "market", "timezone", "start", "end")},
    }.get(operation, {})
    if any(result[key] != reference[original] for key, original in binding_keys.items()):
        raise ValueError("INTEGRATION_NATIVE_BINDING_MISMATCH")
    if operation in {"vibe.experiment", "vibe.reconcile"}:
        check_vibe(operation, params, result, reference)
    if operation == "pandera.policy":
        _check_policy_result(result, reference)
    if operation == "exchange_calendars.preview":
        reference.pop("sessions")
    if operation in CITED_OPERATIONS:
        check_citations(operation, result, params, jobs_root, now(), identifier=identifier, native=reference)
    receipt = {"run_id": identifier, "integration_id": operation, "consumer": consumer,
               "received_at": now(), "scope": "local_research_only", "native_reference": reference,
               "upstream": source, "input_sha256": digest(params), "output_sha256": digest(result),
               "effect_on_production": "none"}
    return {"receipt": receipt, "receipt_sha256": digest(receipt), "result": result}
