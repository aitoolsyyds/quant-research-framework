"""Read and verify a previously accepted local research artifact."""

from contextlib import closing
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from zoneinfo import ZoneInfo
from hashlib import sha256
import json
import re
import sqlite3

from .registry import OPERATIONS, TOOLS, TRACKABLE_OPERATIONS
from .store import IDENTIFIER, digest


METRIC_OPERATIONS = {"quantstats.replay", "pandera.snapshot"}


def published_metrics(params, received_at):
    """Read the sealed report visible at the request cutoff and original receipt time."""
    from ..historical_performance.workspace_snapshot import SOURCE_BINDING, select_historical_workspace

    try:
        cutoff = params.get("as_of", received_at)
        if (not isinstance(received_at, str) or not isinstance(cutoff, str) or set(params) - {"as_of"}
                or any(datetime.fromisoformat(t).utcoffset() is None for t in (cutoff, received_at))):
            raise ValueError("INVALID_INTEGRATION_CUTOFF")
        workspace = select_historical_workspace(cutoff).get("workspace")
        if workspace is None or datetime.fromisoformat(workspace["published_at"]) > min(
                datetime.fromisoformat(cutoff), datetime.fromisoformat(received_at)):
            raise ValueError("NATIVE_REPORT_NOT_YET_AVAILABLE")
        perf = workspace["performance"]
        reference = {**{k: workspace[k] for k in SOURCE_BINDING}, "formal_nav_effect": "none",
                     "rows": len(perf["valuations"]), "net_return_pct": perf["net_return_pct"],
                     "max_drawdown_pct": perf["max_drawdown_pct"]}
        return reference, perf
    except (AttributeError, KeyError, TypeError, OSError, OverflowError, sqlite3.Error) as exc:
        raise ValueError("PUBLISHED_METRICS_UNAVAILABLE") from exc


def _published_series(performance):
    """Use the published returns directly. Displayed NAVs may be rounded to cents."""
    rows = performance["valuations"]
    if (not rows or rows[0]["period_net_return_pct"] is not None
            or rows[0]["nav"] != performance["opening_nav"] or rows[-1]["nav"] != performance["closing_nav"]
            or performance["return_basis"] != "net_total_return"):
        raise ValueError("NATIVE_NET_RETURN_SERIES_UNAVAILABLE")
    periods = []
    previous = None
    for row in rows:
        stamp = datetime.fromisoformat(row["at"])
        nav = Decimal(row["nav"])
        if (set(row) != {"at", "nav", "period_net_return_pct"} or not isinstance(row["nav"], str)
                or not nav.is_finite() or nav <= 0 or not row["at"].endswith(("Z", "+00:00"))
                or stamp.utcoffset() is None or (previous is not None and stamp <= previous)):
            raise ValueError("INVALID_PUBLISHED_VALUATION")
        if previous is not None:
            value = row["period_net_return_pct"]
            if not isinstance(value, str) or not Decimal(value).is_finite() or Decimal(value) <= -100:
                raise ValueError("NATIVE_NET_RETURN_INVALID")
            periods.append({"at": row["at"], "period_net_return_pct": value})
        previous = stamp
    return periods


def check_metrics(operation, params, result, received_at):
    """Apply identical source, row and aggregate checks at receipt and downstream reuse."""
    from ..historical_performance.workspace_snapshot import SOURCE_BINDING

    ref, perf = published_metrics(params, received_at)
    expected = {k: ref[k] for k in SOURCE_BINDING}
    try:
        periods = _published_series(perf)
        if operation == "pandera.snapshot":
            expected.update(rows_validated=ref["rows"], validation_status="accepted",
                            checks=["strict_columns", "decimal_strings", "unique_ordered_utc", "opening_baseline"])
        elif operation == "quantstats.replay" and periods:
            expected.update(period_net_returns=periods, observations=len(periods),
                            return_basis=perf["return_basis"], sample_frequency="published_intervals")
            for field, target in (("compounded_return_pct", Decimal(ref["net_return_pct"])),
                                  ("max_drawdown_magnitude_pct", abs(Decimal(ref["max_drawdown_pct"])))):
                raw = result[field]
                if not isinstance(raw, str) or not re.fullmatch(r"-?\d+\.\d{8}", raw, flags=re.ASCII):
                    raise ValueError("QUANTSTATS_PUBLISHED_METRICS_MISMATCH")
                value = Decimal(raw)
                if (not target.is_finite() or abs(value - target) > Decimal("0.000001")
                        or (field == "max_drawdown_magnitude_pct" and not 0 <= value <= 100)):
                    raise ValueError("QUANTSTATS_PUBLISHED_METRICS_MISMATCH")
                expected[field] = raw
        else:
            raise ValueError("NATIVE_NET_RETURN_SERIES_UNAVAILABLE")
        if digest(result) != digest(expected):
            raise ValueError("INTEGRATION_PUBLISHED_SERIES_MISMATCH")
    except (AttributeError, TypeError, KeyError, ArithmeticError, IndexError) as exc:
        raise ValueError("INVALID_PUBLISHED_METRICS") from exc
    return ref



# Pinned teaching assumptions and sealed research snapshots only. These checks
# neither run the upstream models nor grant access to a new data release.
REVIEW_OPERATIONS = frozenset({
    "vibe.valuation", "vibe.options", "platform.catalog", "platform.compare",
    "platform.quality", "exchange_calendars.preview", "apprise.preview",
})


def _check_review(valid):
    if not valid:
        raise ValueError("HISTORICAL_TOOL_SOURCE_MISMATCH")


def _source_bytes(relative, fingerprint):
    from pathlib import Path
    from .store import PROJECT, guard

    name = Path(relative)
    _check_review(not name.is_absolute() and ".." not in name.parts)
    path = (PROJECT / name).resolve(strict=True)
    _check_review(path in (PROJECT / name, guard.ROOT / name))
    raw = path.read_bytes()
    _check_review(sha256(raw).hexdigest() == fingerprint)
    return raw


def _review_valuation(result):
    from math import isclose

    fixed = ("assumptions", "input_refs", "independent_checks", "limitations", "upstream_calls")
    _check_review(digest({k: result[k] for k in fixed}) ==
                  "0f6b1b7902d8070108a3d259f99e8abe2a336fdb9b4b0a63a03135707218a0b3")
    _check_review(result["scope"] == "illustrative_model_fixture" and set(result) == set(fixed) | {
        "scope", "value_per_share", "enterprise_value", "wacc", "sensitivity", "three_statement", "comparable_company"})
    # Three fixed annual cash flows and a mid-year perpetuity. Check all nine cells.
    def check_number(observed, expected):
        _check_review(type(observed) in (float, int) and isclose(observed, expected, abs_tol=1e-9, rel_tol=1e-12))

    def enterprise(rate, growth):
        flows = (60, 67.75, 75.5)
        terminal = flows[-1] * (1 + growth) / (rate - growth)
        return sum(x / (1 + rate) ** (i + .5) for i, x in enumerate(flows)) + terminal / (1 + rate) ** 2.5

    rate = .7 * (.04 + 1.2 * .05 + .01) + .3 * .06 * .75
    grid = result["sensitivity"]
    _check_review(set(grid) == {"wacc", "growth", "values_per_share"})
    check_number(result["wacc"], rate)
    check_number(result["enterprise_value"], enterprise(rate, .03))
    check_number(result["value_per_share"], (enterprise(rate, .03) - 170) / 100)
    for w, w_value, row in zip((.08, rate, .1), grid["wacc"], grid["values_per_share"], strict=True):
        check_number(w_value, w)
        for g, g_value, price in zip((.02, .03, .04), grid["growth"], row, strict=True):
            check_number(g_value, g)
            check_number(price, (enterprise(w, g) - 170) / 100)
    _check_review(result["comparable_company"] == dict(basis="ltm", peer_count=3, median_ev_ebitda=1100 / 150,
                                                      median_implied_equity=1010.0, warnings=[]))
    period = result["three_statement"]
    balance = period["balance_sheet"]
    assets = balance["cash"] + balance["net_working_capital"] + balance["ppe"]
    financing = balance["revolver_balance"] + balance["paid_in_capital"] + balance["retained_earnings"]
    _check_review(assets == financing and period["converged"] is True
                  and digest(period) == "8a352489a795107d763e58333b4fd383cad90464740804fe2f8aa403f8c20fec")


def _review_option(result):
    # Pre-expiry model outputs are immutable illustrative figures. Reconcile
    # expiry separately with the historical events, including the premium.
    fixed = ("model_scenarios", "model_greeks_per_underlying_unit", "model_assumptions",
             "upstream_calls", "input_refs", "limitations")
    _check_review(digest({k: result[k] for k in fixed}) ==
                  "608036320959ce1eac9f40e1571d98547bf47b412e2d84196a21b23479c3530c")
    registry, raw_book, evidence, quotes = [_source_bytes(r["path"], r["sha256"]) for r in result["input_refs"]]
    source = json.loads(registry)["sources"]["spx-20231020-put"]
    book = json.loads(raw_book)
    contract = json.loads(evidence)["cases"]["spx_oct_put"]
    entry, = (e for e in book["events"] if e["kind"] == "open")
    expiry, = (e for e in book["events"] if e["kind"] == "expiry")
    _check_review(not book["formal_admission"] and source["source_ledger_id"] == book["events"][-1]["ledger_id"]
                  and entry["instrument_id"] == expiry["instrument_id"] == contract["instrument_id"]
                  and contract["right"] == "put" and len(quotes) == result["input_refs"][3]["bytes"])
    strike = float(contract["strike"])
    premium = float(contract["quote"]["ask"])
    settle = float(contract["cash_settlement_reference"]["value"])
    multiplier = float(contract["premium_multiplier_usd"])
    count = int(entry["contracts_open"])
    def payoff(spot):
        return (max(Decimal(str(strike)) - Decimal(str(spot)), Decimal(0))
                - Decimal(str(premium))) * Decimal(str(multiplier)) * count

    amount = Decimal(expiry["settlement_receivable_cents"] + entry["available_cash_delta_cents"]) / 100
    point, = result["breakevens"]
    _check_review(amount == payoff(settle) and abs(point - (strike - premium)) < 1e-9)
    expected = {k: result[k] for k in fixed}
    expected.update(scope="historical_research_only", source_run_id=book["run_id"],
                    source_ledger_id=source["source_ledger_id"], instrument_id=contract["instrument_id"],
                    strike=strike, contracts=count, entry_premium=premium, multiplier=multiplier,
                    official_settlement=settle, settlement_payoff_usd=str(amount), breakevens=[point],
                    expiry_scenarios=[dict(spot=s, payoff_usd=f"{payoff(s):.2f}")
                                      for s in result["model_scenarios"]["spots"]])
    _check_review(digest(expected) == digest(result))


def _review_catalog(result, status):
    import csv
    from io import StringIO

    # The register is ordered. Check both identifiers, not just row counts.
    header = {k: v for k, v in result.items() if k != "rows"}
    _check_review(digest(header) == "3a93a3cacd172634194a766279a8a69f6dc56678d05f6b9788e1f06f55cffa96")
    refs = status["sources"]
    register = _source_bytes(refs["frozen_register"]["path"], result["register_sha256"])
    catalog = json.loads(_source_bytes(refs["frozen_catalog"]["path"], result["source_sha256"]))
    survey = _source_bytes("05_数据与运行支撑/项目地图/外部来源调研/2026-12-10_冻结527免费与付费全量核查/冻结527_逐项现成值与远程计算核查.csv",
                           result["source_survey"]["sha256"])
    origins = {row["定义ID"]: row for row in csv.DictReader(StringIO(survey.decode("utf-8-sig")))}
    definitions = {v["source_id"]: v for v in catalog["records"].values()}
    evidence = {(v["source_id"], v["component"]): v for v in status["components_and_closing_evidence"]}
    _check_review(origins.keys() == definitions.keys() and len(definitions) == 527 and len(evidence) == 578)
    seen = set()
    for row, item in zip(csv.DictReader(StringIO(register.decode("utf-8-sig"))), result["rows"], strict=True):
        key = row["source_id"], row["component"]
        definition, current, origin = definitions[key[0]], evidence[key], origins[key[0]]
        _check_review(key not in seen and key[1] in definition["components"]
                      and row["catalog_contract_hash"] == definition["contract_hash"] == current["frozen_contract_sha256"]
                      and row["frozen_version"] == definition["effective_project_version"] == current["frozen_version"])
        seen.add(key)
        label = {"A": "作者版公开文件有列", "B": "作者版目录有候选，权限及值待验",
                 "C": "远程计算候选，冻结口径待验"}.get(origin["核查结论"].split("_", 1)[0], "现成值来源待核")
        external = dict(evidence_state=label, candidate=origin["候选来源"], column_or_endpoint=origin["来源列或端点"],
                        recorded_observation=origin["本轮实际验证"], remaining_checks=origin["仍需核对"],
                        formal_replacement=False)
        expected = dict(definition_id=key[0], component_id=key[1], version=row["frozen_version"],
                        contract_sha256=row["catalog_contract_hash"], parameters=definition["parameters"],
                        source_ref=definition["source_contract_ref"], axis=current["axis"],
                        fixed_scope_acceptance=row["fixed_scope_acceptance"],
                        historical_status=current["current_evidence_status"], closing_evidence=current["closing_evidence"],
                        external_source=external)
        _check_review(digest(item) == digest(expected))
    _check_review(seen == evidence.keys())


def _review_platform(op, result, native):
    from statistics import fmean
    status = json.loads(_source_bytes("因子研究与量化选股/V1.2全量验收/historical_scope_current.json",
                                     "cc8b46b074b3196bfd2370c437667836b91231d7c2d6e54a765c69d309ddd6f1"))
    _check_review(native == dict(definitions=527, components=578, inventory=status["sources"]["frozen_catalog"],
                                 historical_backfill="paused", strategy_adoption="paused"))
    if op == "platform.catalog":
        _review_catalog(result, status)
    elif op == "platform.compare":
        # Recheck the sealed comparison and its original inputs without rerunning WMA.
        _check_review(digest(result) == "05474427c4d6c39d00df5d2971dd8e8a19915100cc1cf54599fc4c657d283957")
        _source_bytes(result["input_path"], result["source_sha256"])
        folder = result["input_path"].rsplit("/", 2)[0]
        _source_bytes(folder + "/source_reference.dylib", result["reference_sha256"])
        _source_bytes(folder + "/native.py", "3cf0236351f6661032efc38fc65f9d62b52f1c9f8fd1fbeb1c85729a9947d0c4")
        _source_bytes("tools/four_project_sources/platform/backend/shared/dsl/compiler.py",
                      result["upstream_compiler_sha256"])
    else:
        # The published batch has ten historical scores. Read them only; no new scores.
        _check_review(digest(result) == "7168da30ba14d51034ad29339d917c388cdd937020245c62991990db76aedceb")
        envelope = json.loads(_source_bytes(result["input_path"], result["source_sha256"]))
        target = envelope["target"]
        rows = target["positions"]
        scores = [float(r["score"]) for r in rows]
        dist = result["distribution"]
        _check_review(result["target_id"] == envelope["target_id"] and result["batch_id"] == target["batch_id"]
                      and result["decision_at"] == target["decision_at"] and result["source_id"] == target["factor_id"]
                      and len({r["security_id"] for r in rows}) == len(rows) == dist["count"] == 10
                      and dist["mean"] == round(fmean(scores), 6)
                      and sum(b["count"] for b in dist["histogram"]) == 10)


def _review_calendar(params, result, received, native, root, identifier):
    from ..data_support.calendar_preview import baseline
    from ..historical_performance.data import instant
    from ..control.storage import check_database

    expected = baseline()
    sessions = expected.pop("sessions")
    _check_review(digest(native) == digest(dict(expected, formal_nav_effect="none")))
    cutoff = instant(result["as_of"])
    if "as_of" in params:
        _check_review(instant(params["as_of"]) == cutoff)
    else:
        db_path = root / "jobs.sqlite3"
        check_database(db_path)
        with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            row, = db.execute("SELECT started_at, params FROM jobs WHERE id=? AND operation='exchange_calendars.preview'",
                              (identifier,)).fetchall()
        _check_review(json.loads(row[1]) == {} and instant(row[0]) <= cutoff <= received)
    future = next((dict(session_date=day, earliest_check_at=instant(at).isoformat())
                   for day, at in sorted(sessions.items()) if instant(at) > cutoff), None)
    expected.update(as_of=result["as_of"], confirmed_sessions=len(sessions), next_session=future,
                    mode="preview_only", job_started=False, scheduler=dict(
                        version="3.11.3", license="MIT",
                        license_sha256="6163f7987dfb38d6bc320ce2b70b2f02b862bc41126516d552ef1cd43247e758"))
    _check_review(digest(expected) == digest(result))


def review_tool(op, params, result, received, native, root, identifier):
    if op in {"exchange_calendars.preview", "apprise.preview"}:
        _check_review(set(params) <= {"as_of"})
        if op == "exchange_calendars.preview":
            _review_calendar(params, result, received, native, root, identifier)
        else:
            from ..historical_performance.data import instant
            from .notice_preview import from_report

            cutoff = min(instant(params["as_of"]), received) if "as_of" in params else received
            expected = from_report(cutoff.isoformat())
            _check_review(digest(result) == digest(expected) == digest(native))
        return
    _check_review(params == {})
    if op.startswith("platform."):
        _review_platform(op, result, native)
        return
    _check_review(digest(native) == digest(dict(scope="local_research", automatic_publication=False)))
    if op == "vibe.valuation":
        _review_valuation(result)
    elif op == "vibe.options":
        _review_option(result)
    else:
        raise ValueError("UNKNOWN_REVIEW_OPERATION")


def _require(valid):
    if not valid:
        raise ValueError("VIBE_HISTORICAL_EVIDENCE_MISMATCH")


def _cost_scenarios(rows, book):
    # Check only the existing checkpoints. Never place, reprice or match orders.
    rates = sorted({0, int(book["config"]["fee_bps"]), 25})
    _require(isinstance(rows, list) and len(rows) == len(rates))
    for rate, row in zip(rates, rows):
        _require(type(row["fee_bps"]) is int and row["fee_bps"] == rate)
        fees = Decimal(0)
        path = []
        for event in book["events"]:
            for fill in event.get("fills", []):
                amount = Decimal(fill["notional"]) * rate / 10000
                fees += amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            path.append(Decimal(event["nav_exact"]) + Decimal(event["fees_to_date"]) - fees)
        _require(row["fees_usd"] == str(fees) and row["closing_nav"] == str(
            path[-1].quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)))
        peak = start = end = 0
        worst = Decimal(0)
        for i, value in enumerate(path):
            if value > path[peak]:
                peak = i
            decline = 1 - value / path[peak]
            if decline > worst:
                worst, start, end = decline, peak, i
        _require(type(row["peak_checkpoint_index"]) is int and type(row["trough_checkpoint_index"]) is int
                 and (row["peak_checkpoint_index"], row["trough_checkpoint_index"]) == (start, end))
        for field, expected in (("net_return_pct", path[-1] / path[0] - 1), ("max_drawdown_pct", worst)):
            _require(type(row[field]) in (float, int)
                     and abs(Decimal(str(row[field])) - expected * 100) <= Decimal("1e-10"))


def _reconciliation(result, book, report):
    events = book["events"]
    fills = sum(len(event.get("fills", [])) for event in events)
    days = {datetime.fromisoformat(event["as_of"]).astimezone(ZoneInfo("America/New_York")).date()
            for event in events[1:]}
    summary = {"fills_checked": fills, "issue_count": 0, "nav_rows_checked": len(days)}
    check = result["independent_reconciliation"]
    end = check["expected_end_state"]
    _require(check["status"] == "ok" and check["reconciled"] is True and check["issues"] == []
             and digest(check["summary"]) == digest(summary) and end["positions"] == []
             and Decimal(str(end["cash"])) == Decimal(report["closing_nav"])
             and result["native_closing_nav"] == report["closing_nav"]
             and result["native_fees"] == report["fees"]
             and result["fee_bps"] == book["config"]["fee_bps"])


def check_vibe(operation, params, result, reference):
    """Recheck the fixed MARA research example against the published originals."""
    from .accept import MARA_CASE, MARA_WINDOW, PROJECT, data

    try:
        _require(params == {} and result["scope"] == data.HISTORICAL and reference["formal_nav_effect"] == "none")
        # Read fixed project paths only, never a path supplied by a research job.
        directory = MARA_CASE.relative_to(PROJECT)
        originals = {}
        refs = []
        for name in ("03_book.json", "04_report.json", "RESULT.json"):
            raw = (MARA_CASE / name).read_bytes()
            refs.append({"path": str(directory / name), "sha256": sha256(raw).hexdigest()})
            originals[name] = json.loads(raw)
        _require(refs == result["input_refs"])
        book, report, receipt = originals["03_book.json"], originals["04_report.json"], originals["RESULT.json"]
        entry = data.window_entries(MARA_WINDOW, data.windows())["mara-mvp"]
        history = data.PortalHistory(entry.db).history(entry.run_id)
        entry.check_source()
        _require(digest(history["original_ledger"]) == digest(book) == report["source_ledger_sha256"]
                 and digest(history["performance"]) == digest(report)
                 and receipt["status"] == "PASS_HISTORICAL_MVP_REPLAY"
                 and receipt["scope"] == report["scope"] == book["config"]["scope"] == data.HISTORICAL
                 and reference["source_run_id"] == entry.run_id == "history-" + book["run_id"]
                 and result["source_run_id"] == book["run_id"]
                 and result["source_ledger_id"] == reference["ledger_id"] == report["source_ledger_id"] == receipt["ledger_id"]
                 and result["report_id"] == reference["report_id"] == report["report_id"] == receipt["report_id"]
                 and reference["valuation_as_of"] == report["valuation_as_of"]
                 and receipt["closing_nav"] == report["closing_nav"])
        if operation == "vibe.experiment":
            _cost_scenarios(result["fixed_path_scenarios"], book)
        else:
            _require(operation == "vibe.reconcile")
            _reconciliation(result, book, report)
    except (ArithmeticError, AttributeError, IndexError, KeyError, OSError, RuntimeError, TypeError,
            ValueError, sqlite3.Error) as exc:
        raise ValueError("VIBE_HISTORICAL_EVIDENCE_MISMATCH") from exc


LICENSE_DIGESTS = {
    "apprise": "9ac007e806bd7199cf3158adff83a16351ae85c46373c3533a98b961975103f2",
    "dsa": "87915011a44adbd0b2b085dbf931a21bd082f65c4a0824d61c1dec50dc54f2a4",
    "edgartools": "249fb5021f07689c5fb17925c4d8bcd04fd9e2cee4b4b789499fb80b1e9dfe0c",
    "exchange_calendars": "e35c4578f7db4498e62e278978f6c42e0fce6f21f9993a060b08a33549cd3044",
    "knowledge": "b8448ee82145dc1d9676f0e06abca44ca9b9ba3f0aceadf622397f4b92fcf324",
    "mlflow": "6395355de6f391afff35996a30fb41b189b4991a4cb54993ace35ab69a0bfa28",
    "nautilus": "ee907919ec88c9c017b1f8b608db20960b6598aefcc4fe58820bde955d65ed3c",
    "pandera": "142d0a4e2b2ade63e1d3f85d8289865f729397aafeec9afced01877826c54640",
    "platform": "6f1e622c82a380075843bb084a7ec3b1f1d12a4a02526d75e78b0924a860aa75",
    "pypfopt": "0e401d63a7b31bde363ca577a2537af1c345fccbf532edc55cb589f568b2a883",
    "quantstats": "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30",
    "vibe": "b155549b8bc4e43a9b96b2288dbf4eb1bc0c697f14b3f5ec6b36bf64d5a18679",
}


def matches_upstream(operation, source):
    """The registered tool version and the reviewed license file must both match."""
    tool = operation.partition(".")[0]
    repo, commit, license_id = TOOLS[tool]
    return source == dict(repo=repo, commit=commit, license=license_id,
                          license_sha256=LICENSE_DIGESTS[tool])


def receipt_matches(job, artifact):
    """Bind the artifact to a completed job before displaying or consuming its result."""
    try:
        receipt = artifact["receipt"]
        operation = job["operation"]
        times = [datetime.fromisoformat(item) for item in (
            job["created_at"], job["started_at"], receipt["received_at"], job["ended_at"])]
        return (all(t.utcoffset() is not None for t in times) and times == sorted(times)
                and job["status"] == "succeeded" and job["error"] is None
                and IDENTIFIER.fullmatch(job["id"]) is not None and job["id"] == receipt["run_id"]
                and receipt["integration_id"] == operation and receipt["consumer"] == OPERATIONS[operation][0]
                and receipt["scope"] == "local_research_only" and receipt["effect_on_production"] == "none"
                and matches_upstream(operation, receipt["upstream"])
                and receipt["input_sha256"] == digest(job["params"])
                and receipt["output_sha256"] == digest(artifact["result"])
                and artifact["receipt_sha256"] == digest(receipt)
                and job["artifact_sha256"] == digest(artifact))
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError):
        return False


def _filing_matches(jobs_root, job, result, receipt):
    """Reconstruct the saved filing from the original two files on each use."""
    from .edgar_source import source_result

    folder = jobs_root / "work" / job["id"]

    def identity(name):
        path = folder / name
        if path.resolve(strict=True) != path or not path.is_file():
            raise ValueError("FILING_SOURCE_REDIRECTED")
        stat = path.stat()
        if stat.st_nlink != 1:
            raise ValueError("FILING_SOURCE_NOT_UNIQUE")
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns

    names = ("submissions.json", "companyfacts.json")
    before = [identity(name) for name in names]
    expected, _ = source_result(folder, job["params"])
    if before != [identity(name) for name in names]:
        return False
    start = datetime.fromisoformat(job["started_at"])
    end = datetime.fromisoformat(receipt["received_at"])
    if not all(start <= datetime.fromisoformat(source["local_received_at"]) <= end
               for source in expected["sources"].values()):
        return False
    # Early summary-only receipts may still be viewed. Never add new input to them.
    if "annual_cash_flow" not in result:
        expected.pop("annual_cash_flow")
    reference = dict(cik=expected["cik"], symbol=expected["symbol"], sources=expected["sources"],
                     automatic_publication=False)
    return digest(receipt["native_reference"]) == digest(reference) and digest(result) == digest(expected)


def verified_result(job, artifact, *, jobs_root):
    """Old receipts stay readable. Only current evidence can feed another operation."""
    if not receipt_matches(job, artifact):
        return False
    try:
        operation, params = job["operation"], job["params"]
        receipt = artifact["receipt"]
        result = artifact["result"]
        ref = receipt["native_reference"]
        if operation == "edgartools.filings":
            try:
                return _filing_matches(jobs_root, job, result, receipt)
            except (OSError, RuntimeError, IndexError):
                return False
        if operation not in TRACKABLE_OPERATIONS or ref["formal_nav_effect"] != "none":
            return False
        if operation in {"vibe.experiment", "vibe.reconcile"}:
            check_vibe(operation, params, result, ref)
            return True
        expected = check_metrics(operation, params, result, receipt["received_at"])
        return digest(ref) == digest(expected)
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError):
        return False


def read_source(jobs_root, identifier, *, operations=TRACKABLE_OPERATIONS):
    if not isinstance(identifier, str) or not IDENTIFIER.fullmatch(identifier):
        raise ValueError("INVALID_TRACKING_SOURCE_JOB")
    path = jobs_root / "jobs.sqlite3"
    if path.is_symlink() or not path.is_file():
        raise ValueError("TRACKING_SOURCE_UNAVAILABLE")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        db.row_factory = sqlite3.Row
        row = db.execute("SELECT * FROM jobs WHERE id=?", (identifier,)).fetchone()
    if not row or row["operation"] not in operations or row["status"] != "succeeded" or not row["artifact"]:
        raise ValueError("TRACKING_SOURCE_NOT_ACCEPTED")
    job = dict(row)
    raw = job.pop("artifact")
    if sha256(raw.encode()).hexdigest() != job["artifact_sha256"]:
        raise ValueError("TRACKING_SOURCE_ARTIFACT_CHANGED")
    artifact = json.loads(raw)
    job["params"] = json.loads(job["params"])
    if not verified_result(job, artifact, jobs_root=jobs_root):
        raise ValueError("TRACKING_SOURCE_BINDING_MISMATCH")
    return job["operation"], job["artifact_sha256"], artifact
