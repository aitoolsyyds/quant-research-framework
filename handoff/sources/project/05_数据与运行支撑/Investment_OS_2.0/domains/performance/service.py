"""Rebuild a detached review from one independently pinned ledger window.

No order, task or publication interface. The caller supplies historical
receipts, not live pointers. Derived views cannot replace their source rows.
"""
from copy import deepcopy
import json
from zoneinfo import ZoneInfo

from domains.control.contracts import _require, _text, _time, digest
from domains.data_support.sources import ReadScope, SourceLicense, check_source_license
from domains.execution.admission import _fields, _pin
from domains.execution.execution_review import review_periods
from .attribution import (factor_attribution, implementation_shortfall, security_contributions,
                          strategy_contributions)
from .reports import _history, build_report, compare_strategy, feedback_for
from .valuation import value_account


def _scope_record(record):
    _fields(record, "source_id dataset_id fields start_date end_date frequency partitions", exact=True)
    _require(all(type(record[k]) is list for k in ("fields", "partitions")), "INVALID_READ_SCOPE")
    return ReadScope(**record)


def _benchmark_permissions(comparison, permissions, trusted, report_at, as_of):
    """Bind trial benchmarks to independently verified research terms.

    This private, derived comparison is built after the original evidence
    pin has been verified. A permission can restrict, never override, a
    packet. An absent or expired grant leaves other benchmarks usable.
    """
    _fields(comparison, "benchmarks published_at")
    sources = comparison["benchmarks"]
    _require(type(sources) is dict, "BENCHMARK_KIND")
    if permissions is None:
        _require("benchmark_permissions" not in trusted, "MISSING_BENCHMARK_PERMISSIONS")
        permissions = {}
    else:
        _pin(trusted, "benchmark_permissions", permissions)
        _require(type(permissions) is dict and permissions.keys() <= sources.keys(), "UNEXPECTED_GRANT")
    clocks = (comparison["published_at"], report_at, as_of)
    for kind, source in sources.items():
        proof = permissions.get(kind)
        if source is None:
            _require(proof is None, "UNEXPECTED_GRANT")
            continue
        _fields(source, "benchmark_id kind periods")
        if proof is None:
            source["permitted"] = False
            continue
        _fields(proof, "packet_digest version available_at request license", exact=True)
        _require(proof["packet_digest"] == digest(source) and source["kind"] == kind
                 and source.get("source_version") == _text(proof["version"]), "BENCHMARK_RECEIPT")
        _require(_time(proof["available_at"]) <= _time(clocks[0]), "LATE_BENCHMARK_LICENSE")
        request = _scope_record(proof["request"])
        card = proof["license"]
        _fields(card, "scope terms_ref subscription valid_from valid_until research retention "
                      "redistribution model_use", exact=True)
        license = SourceLicense(**{**card, "scope": _scope_record(card["scope"])})
        _require(request.dataset_key == (source.get("source_ref"), source["benchmark_id"])
                 and license.terms_ref == source.get("license_ref"), "BENCHMARK_LICENSE_BINDING")
        required = {"gross_return"} if kind == "market" else {"eligibility", "member_returns"}
        _require(required | {"cost_fraction"} <= set(request.fields), "BENCHMARK_FIELDS")
        _require(type(source["periods"]) is list, "MISSING_BENCHMARK_PERIODS")
        for period in source["periods"]:
            _fields(period, "start_at end_at")
            first, last = (_time(period[k]).astimezone(ZoneInfo("America/New_York")).date().isoformat()
                           for k in ("start_at", "end_at"))
            _require(request.start_date <= first <= last <= request.end_date, "BENCHMARK_LICENSE_DATES")
        allowed = all(check_source_license(license, request, purpose="research", as_of=t)["allowed"]
                      for t in clocks)
        if not allowed:
            source["permitted"] = False
        source["permission_digest"] = digest(proof)


def _execution_window(series, audits, events, manifest, packets, comparison, periods, trusted):
    """Rebuild X16 from separately pinned periods before consuming the order history.

    The schedule spans the same opening and closing audits as valuation. A carry
    still open at the first cut needs pre-window evidence, so it cannot earn
    a full-window shortfall here. Missing attribution remains a partial view.
    """
    if periods is None:
        _require("execution_periods" not in trusted and "shortfall" not in packets and
                 "periods_sha256" not in (comparison["chain"].get("execution") or {}),
                 "EXECUTION_PERIODS_REQUIRED")
        return
    pin = _pin(trusted, "execution_periods", periods)
    ids = series["strategy_ids"]
    if len(ids) == 1:
        groups = {ids[0]: periods}
    else:
        _fields(periods, "by_strategy", exact=True)
        groups = periods["by_strategy"]
        _require(type(groups) is dict and groups.keys() == set(ids), "EXECUTION_OWNERS")
    common = None
    for sid, group in groups.items():
        matched = _period_series(series, audits, manifest, packets, comparison, group, sid)
        _require(common is None or common == matched, "EXECUTION_SHARED_CONFLICT")
        common = matched
    execution = comparison["chain"].get("execution")
    if execution is not None:
        _require(execution.get("periods_sha256", pin) == pin, "EXECUTION_REVISION")
        _require(execution.get("source_sha256") == audits[-1]["snapshot"]["history_digest"],
                 "EXECUTION_HISTORY_REVISION")
        execution["periods_sha256"] = pin
    if "shortfall" in packets:
        _orders_at_cut(audits[0]["snapshot"], audits[-1]["snapshot"], events, packets["shortfall"])


def _period_series(series, audits, manifest, packets, comparison, periods, sid):
    """Reconcile every owner to identical shared order and fill costs, once per book."""
    _fields(periods, "schedule records", exact=True)
    slots, records = periods["schedule"], periods["records"]
    _require(type(slots) is list and slots and type(records) is dict and
             {s["period_id"] for s in slots} == records.keys(), "EXECUTION_PERIOD_KEYS")
    _require(len(audits) >= 2 and all(audits) and not series["excluded"], "EXECUTION_CUTS")
    # Both the comparison and each attribution using X16 must have had access.
    consumers = [comparison] + [packets[k] for k in ("shortfall", "strategies") if k in packets]
    at = min((p["published_at"] for p in consumers), key=_time)
    review = review_periods(slots, read=records.get, as_of=at)
    _require(review["complete"], "EXECUTION_PERIOD_GAP")
    cuts = {audit["digest"]: i for i, audit in enumerate(audits)}
    _require(len(cuts) == len(audits), "EXECUTION_CUT_CONFLICT")
    shared = []
    index = 0
    for period in review["periods"]:
        frame = records[period["period_id"]]
        closing = cuts.get(frame["audit"]["digest"], -1)
        _require(frame["opening_audit"]["digest"] == audits[index]["digest"] and
                 closing > index and frame["run_id"] == series["run_id"], "EXECUTION_CUT_CONFLICT")
        index = closing
        # A single frozen score/target/risk chain cannot authorize a different
        # decision or risk revision, even with the same closing account.
        for kind in ("target", "risk"):
            stage = comparison["chain"].get(kind)
            if stage is not None:
                _require(stage.get("source_sha256") == frame[kind + "_sha256"],
                         "EXECUTION_DECISION_REVISION")
        _require(frame["strategy_id"] == sid, "EXECUTION_STRATEGY")
        shared.append(digest({k:frame[k] for k in ("period_id", "target_id", "target_qty",
                             "orders", "costs", "fill_cost_inputs", "data_version", "rules_sha256")}))
        shared.append(frame["audit"]["digest"])
        for line in period["fills"]:
            key = line["fill_id"]
            source = manifest.get("fill_cost_inputs", {}).get(key)
            if source is None:
                continue  # Preserve the valuation's unclassified fees.
            if series["mode"] == "trial":
                _require(all(line[k] == source[k] for k in ("commission_cents", "tax_cents")),
                         "EXECUTION_FEE_CONFLICT")
            else:
                _require(digest(source) == digest(frame["fill_cost_inputs"][key]),
                         "EXECUTION_FEE_CONFLICT")
    _require(index == len(audits) - 1, "EXECUTION_CUT_CONFLICT")
    return shared


def _orders_at_cut(first, last, events, packet):
    """Match submitted orders, including zero fills, to replayed ledger events."""
    _require(not any(row["remaining_qty"] for row in first["orders"].values()), "ORDER_CARRY")
    _fields(packet, "orders")
    rows = packet["orders"]
    _require(type(rows) is list, "ORDER_ROWS")
    for row in rows:
        _fields(row, "order_id instrument_id side qty status decision_at end_at arrival")
        _text(row["order_id"])
    orders = {row["order_id"]: row for row in rows}
    _require(len(orders) == len(rows) and orders.keys() == last["orders"].keys() - first["orders"].keys(),
             "EXECUTION_ORDER_COVERAGE")
    opened, closed = {}, {}
    for event in events:
        if not first["event_upper_seq"] < event["seq"] <= last["event_upper_seq"]:
            continue
        if event["kind"] in ("reserve", "fill", "cancel", "reject"):
            table = opened if event["kind"] == "reserve" else closed
            table[event["payload"]["order_id"]] = _time(event["occurred_at"])
    for key, row in orders.items():
        actual = last["orders"][key]
        _require(all(digest(row[k]) == digest(actual[k]) for k in
                     ("instrument_id", "side", "qty", "status")) and not actual["remaining_qty"],
                 "EXECUTION_ORDER_CONFLICT")
        _require(key in opened and key in closed and
                 _time(row["decision_at"]) <= opened[key] <= closed[key] == _time(row["end_at"]),
                 "EXECUTION_ORDER_CLOCK")
        if row["arrival"] is not None:
            _require(_time(row["arrival"]["as_of"]) >= opened[key], "EXECUTION_ARRIVAL_CLOCK")


def _factor_review(series, packet, result, reviews, trusted):
    """Replay the independently pinned research decision for each descriptive factor.

    Holdout metrics are not factor returns. Keep the accounting result separate
    from model diagnostics, and do not infer adoption or causality.
    """
    from domains.quant.evaluation import review_holdout

    receipt = _pin(trusted, "factor_reviews", reviews)
    _fields(reviews, "packet_sha256 factors", exact=True)
    _require(reviews["packet_sha256"] == digest(packet), "FACTOR_PACKET_REVISION")
    sources = reviews["factors"]
    _require(type(sources) is dict and sources.keys() == result["definitions"].keys(),
             "FACTOR_REVIEW_COVERAGE")
    protocols = {}
    confirmed, gaps = {}, set(result["gaps"])
    for name, ref in result["definitions"].items():
        row = sources[name]
        _fields(row, "factor_id definition_ref research_run_id locked_split_sha256 locked_at "
                     "periods split attempts reviewed_at available_at result_sha256", exact=True)
        split = row["split"]
        _require(name == row["factor_id"] and ref == row["definition_ref"] and
                 row["locked_split_sha256"] == digest(split), "FACTOR_REVIEW_IDENTITY")
        _require(type(row["periods"]) is list and row["periods"] and
                 all(item["run_id"] == row["research_run_id"] for item in row["periods"]),
                 "FACTOR_REVIEW_RUN")
        _require(_time(row["locked_at"]) <= _time(split["frozen_at"]) and
                 _time(row["reviewed_at"]) <= _time(row["available_at"]) <= _time(packet["frozen_at"])
                 <= _time(series["points"][0]["as_of"]), "FACTOR_REVIEW_CLOCK")
        protocols[name] = {k: row[k] for k in ("definition_ref", "research_run_id",
                                               "locked_split_sha256", "locked_at")}
        audit = review_holdout(row["periods"], split, row["attempts"], as_of=row["reviewed_at"])
        _require(audit["sha256"] == row["result_sha256"], "FACTOR_REVIEW_REVISION")
        if audit["status"] != "held_out" or audit["requires_new_test"]:
            gaps.add("exploratory:" + name)
        confirmed[name] = dict(status=audit["status"], recipe=split["recipe"],
                               result_sha256=audit["sha256"], limits=audit["limits"])
    freeze = _pin(trusted, "factor_protocols", protocols)
    summary = dict(result, research=confirmed, research_sha256=receipt,
                   protocols_sha256=freeze, gaps=sorted(gaps))
    if gaps:
        summary.update(status="partial", contribution=None, residual_return=None)
    summary.pop("digest")
    return dict(summary, digest=digest(summary))


def review_account(opening, events, audits, *, manifest, evidence, trusted, as_of,
                   previous=None, benchmark_permissions=None, execution_periods=None,
                   factor_reviews=None):
    """Replay 03 then calculate S07-10..14 and S07-17 from frozen inputs.

    Optional attribution uses raw factor packets and independently authenticated
    reviews of each definition and frozen split. Precomputed views are rejected.
    Shortfall needs the independently pinned X16 schedule and records, plus
    matching target, risk and execution history hashes for each supplied stage.
    Host pins manifest, series (including valuation clock), evidence and,
    for corrections, previous. The host authenticates the independent
    review material and pins benchmark_permissions separately when present. Missing components stay
    absent. Scope and availability are rechecked at each consumption time.
    """
    _pin(trusted, "evidence", evidence)
    _fields(evidence, "valued_at comparison report attribution", exact=True)
    _require(_time(evidence["valued_at"]) <= _time(as_of), "FUTURE_VALUATION")
    series = value_account(opening, events, audits, manifest=manifest,
                           trusted=trusted, as_of=evidence["valued_at"])
    _pin(trusted, "series", series)
    comparison = deepcopy(evidence["comparison"])
    report = deepcopy(evidence["report"])
    _fields(report, "published_at metric_inputs")
    _fields(comparison, "published_at")
    functions = {"contributions": security_contributions, "shortfall": implementation_shortfall,
                 "strategies": strategy_contributions, "factors": factor_attribution}
    packets = evidence["attribution"]
    _require(type(packets) is dict and packets.keys() <= functions.keys(), "ATTRIBUTION_INPUT")
    _require(not functions.keys() & comparison.keys() and "comparison" not in report,
             "PRECOMPUTED_VIEW")
    # Only derive child pins after verifying the independent parent above.
    _execution_window(series, audits, events, manifest, packets, comparison, execution_periods, trusted)
    _benchmark_permissions(comparison, benchmark_permissions, trusted, report["published_at"], as_of)

    def pins(packet):
        return dict(series=trusted["series"], packet=digest(packet))

    for kind, packet in packets.items():
        comparison[kind] = functions[kind](series, packet, trusted=pins(packet),
                                          as_of=comparison["published_at"])
    if "factors" in packets:
        _require(factor_reviews is not None, "FACTOR_REVIEW_MISSING")
        comparison["factors"] = _factor_review(series, packets["factors"], comparison["factors"],
                                               factor_reviews, trusted)
    else:
        _require(factor_reviews is None and "factor_reviews" not in trusted and
                 "factor_protocols" not in trusted, "UNBOUND_FACTOR_REVIEW")
    if "strategies" in packets:
        # Keep independently reconciled ledger totals even when attribution
        # has no evidence of execution coverage for the individual owners.
        summary = comparison["strategies"]
        if execution_periods is None:
            summary["gaps"] = sorted(set(summary["gaps"]) | {"missing:execution_periods"})
            summary["status"] = "partial"
            summary["execution_coverage"] = "ledger_only"
        else:
            summary["execution_coverage"] = "reconciled"
            summary["periods_sha256"] = digest(execution_periods)
        summary.pop("digest")
        summary["digest"] = digest(summary)
    report["comparison"] = compare_strategy(series, comparison, trusted=pins(comparison),
                                            as_of=report["published_at"])
    return build_report(series, report, trusted={**trusted, **pins(report)},
                        as_of=as_of, previous=previous)


def install(db):
    """Install in the review store. Never write the execution ledger."""
    db.execute("""CREATE TABLE IF NOT EXISTS performance_versions(
        window_id TEXT NOT NULL, revision INTEGER NOT NULL,
        report_id TEXT UNIQUE NOT NULL, body TEXT NOT NULL,
        PRIMARY KEY(window_id,revision))""")
    db.execute("""CREATE TABLE IF NOT EXISTS performance_uses(
        consumer_run_id TEXT NOT NULL, record_id TEXT NOT NULL, receipt_id TEXT UNIQUE NOT NULL,
        body TEXT NOT NULL, PRIMARY KEY(consumer_run_id,record_id))""")


def window_id(report):
    return digest([report[k] for k in ("run_id", "account_id", "ledger_id", "strategy_ids",
                                       "mode", "config_id", "start_at", "as_of")])


def load_versions(db, window, *, expected):
    history = []
    for revision, key, raw in db.execute(
            "SELECT revision,report_id,body FROM performance_versions WHERE window_id=? ORDER BY revision",
            (window,)):
        row = json.loads(raw)
        _require(revision == len(history) + 1 and row["report_id"] == key and window_id(row) == window,
                 "REPORT_STORE_CONFLICT")
        history.append(row)
    _require(digest(history) == expected, "REPORT_HISTORY_CHANGED")
    return history


def save_version(db, report, *, trusted, as_of):
    """Append one verified revision, preserving prior bytes. Caller owns commit."""
    _require(db.in_transaction, "CALLER_TRANSACTION_REQUIRED")
    _pin(trusted, "report", report)
    window = window_id(report)
    rows = load_versions(db, window, expected=trusted["history"])
    ids = [row["report_id"] for row in rows]
    fresh = report["report_id"] not in ids
    if fresh:
        rows.append(report)
    else:
        _require(digest(rows[ids.index(report["report_id"])]) == trusted["report"], "REPORT_CONFLICT")
    verified = _history(rows, {"history": digest(rows)}, _time(as_of))
    _require(len(verified) == len(rows), "FUTURE_REPORT")
    if fresh:
        db.execute("INSERT INTO performance_versions VALUES(?,?,?,?)",
                   (window, len(rows), report["report_id"], json.dumps(report, allow_nan=False)))
    return dict(window=window, history=digest(rows), revisions=len(rows), appended=fresh)


def record_use(db, window, *, trusted, decision_at, consumer_run_id, record_id, purpose):
    """A consuming decision is immutable, including which correction it saw."""
    _require(db.in_transaction, "CALLER_TRANSACTION_REQUIRED")
    rows = load_versions(db, window, expected=trusted["history"])
    receipt = feedback_for(rows, trusted=trusted, decision_at=decision_at,
                           consumer_run_id=consumer_run_id, record_id=record_id, purpose=purpose)
    if receipt["status"] != "available":
        return receipt
    key = (consumer_run_id, record_id)
    existing = db.execute("SELECT receipt_id,body FROM performance_uses WHERE consumer_run_id=? AND record_id=?",
                          key).fetchone()
    if existing:
        _require(existing[0] == receipt["receipt_id"] and digest(json.loads(existing[1])) == digest(receipt),
                 "FEEDBACK_USE_CONFLICT")
    else:
        db.execute("INSERT INTO performance_uses VALUES(?,?,?,?)",
                   (*key, receipt["receipt_id"], json.dumps(receipt, allow_nan=False)))
    return receipt


def _review_datasets(basis, deliveries, trusted, frozen_at, as_of):
    """Rebuild every read-only study input at freeze and again at review."""
    from domains.data_support.snapshots import receive_snapshot

    from hashlib import sha256
    refs = basis["data_refs"]
    _require(type(refs) is list and refs and all(_text(k) for k in refs) and
             type(deliveries) is dict and len(refs) == len(deliveries) and
             set(refs) == deliveries.keys(), "EXPERIMENT_SNAPSHOT_COVERAGE")
    verified = {}
    for ref in refs:
        item = deliveries[ref]
        _fields(item, "plan packet sources licenses", exact=True)
        plan = item["plan"]
        _fields(plan, "snapshot_id as_of versions purpose mode allow_gaps")
        _fields(plan["versions"], "config universe_version")
        versions = plan["versions"]
        _require(plan["snapshot_id"] == ref and plan["purpose"] == "experiment_review"
                 and plan["mode"] == "replay" and not plan["allow_gaps"]
                 and versions["config"] == basis["config_id"]
                 and versions["universe_version"] == basis["universe_ref"], "EXPERIMENT_SNAPSHOT_SCOPE")
        _require(_time(basis["start"]) <= _time(plan["as_of"]) < _time(basis["end"])
                 <= _time(frozen_at), "EXPERIMENT_SNAPSHOT_CLOCK")
        _require(type(item["packet"]) is str, "EXPERIMENT_PACKET")
        checksum = sha256(item["packet"].encode()).hexdigest()
        proof = dict(plan=plan, packet_sha256=checksum, licenses=item["licenses"])
        _pin(trusted, "experiment_snapshots", proof, ref)
        for clock in dict.fromkeys((frozen_at, as_of)):
            receipt = receive_snapshot(receiver="04", expected_sha256=checksum, now=clock, **item)
            _require(receipt["accepted"], "EXPERIMENT_DELIVERY:" + receipt["reason"])
        verified[ref] = dict(sha256=checksum, versions=versions, run_id=receipt["run_id"],
                             source_ref=receipt["source_ref"], as_of=receipt["as_of"])
    return verified


def _review_documents(rows, originals, grants, trusted, role, frozen_at, as_of):
    """Compare original bytes and independent, version-specific intake records."""
    from hashlib import sha256

    method = role == "method_origins"
    key = "entry_id" if method else "case_id"
    source = "origin_ref" if method else "source_ref"
    _require(type(originals) is dict and type(grants) is dict and
             len(rows) == len(originals) and {_text(row[key]) for row in rows} == originals.keys(),
             "EXPERIMENT_ORIGINAL_COVERAGE")
    checked = {}
    for row in rows:
        record = originals[row[key]]
        _fields(record, "content license_ref", exact=True)
        raw, license_ref = record["content"], _text(record["license_ref"])
        _require(type(raw) is bytes and raw, "EXPERIMENT_ORIGINAL_MISSING")
        if not method:
            _require(row["license_ref"] == license_ref, "EXPERIMENT_CASE_LICENSE")
        proof = dict(row=row, license_ref=license_ref, original_sha256=sha256(raw).hexdigest())
        checked[row[key]] = _pin(trusted, role, proof, row[key])
        grant = grants.get(license_ref)
        _require(grant is not None, "EXPERIMENT_LICENSE_MISSING")
        _fields(grant, "purpose references receiver valid_from valid_until active", exact=True)
        _pin(trusted, "experiment_grants", grant, license_ref)
        _require(grant["purpose"] == "experiment_review" and grant["receiver"] == "04"
                 and grant["active"] is True and type(grant["references"]) is list
                 and _text(row[source]) in grant["references"], "EXPERIMENT_LICENSE_SCOPE")
        _require(_time(grant["valid_from"]) <= _time(row["received_at"]) <= _time(frozen_at)
                 <= _time(as_of) < _time(grant["valid_until"]), "EXPERIMENT_LICENSE_CLOCK")
    return checked


def review_experiment_inputs(catalog_ctx, benchmark_ctx, entries, entry_id, plan, cases, *,
                             deliveries, originals, grants, trusted, as_of):
    """Reproduce a documented method and fixed benchmark, never run or adopt it.

    Only the host reads the original documents, dataset packets and trust pins.
    The independently registered protocol covers the account, both clocks,
    selected version, complete revision order, dataset pins and reference set.
    """
    from .experiments import candidate_catalog, freeze_benchmark

    _fields(catalog_ctx, "as_of")
    _fields(benchmark_ctx, "as_of")
    frozen_at = benchmark_ctx["as_of"]
    _require(_time(catalog_ctx["as_of"]) <= _time(frozen_at) <= _time(as_of), "EXPERIMENT_CLOCK")
    _fields(plan, "basis")
    _fields(plan["basis"], "data_refs config_id start end universe_ref")
    _fields(originals, "methods cases", exact=True)
    _require(type(entries) is list and type(cases) is list, "EXPERIMENT_RECORDS")
    for row in entries:
        _fields(row, "entry_id received_at")
    for row in cases:
        _fields(row, "case_id received_at source_ref license_ref")
    _fields(trusted, "experiment_snapshots method_origins reference_answers experiment_grants")
    _require(type(trusted["experiment_snapshots"]) is dict and type(deliveries) is dict and
             trusted["experiment_snapshots"].keys() == deliveries.keys(), "EXPERIMENT_SNAPSHOT_COVERAGE")
    protocol = dict(catalog=catalog_ctx, benchmark=benchmark_ctx, selected=entry_id, plan=plan,
                    entries=[row["entry_id"] for row in entries], cases=[row["case_id"] for row in cases],
                    snapshots=trusted["experiment_snapshots"], origins=trusted["method_origins"],
                    answers=trusted["reference_answers"])
    registration = _pin(trusted, "experiment_protocol", protocol)
    datasets = _review_datasets(plan["basis"], deliveries, trusted, frozen_at, as_of)
    documented = []
    for row in entries:
        if row.get("origin_ref") and row.get("version"):
            documented.append(row)
        else:
            _pin(trusted, "method_origins", dict(row=row, unverified=True), row["entry_id"])
    methods = _review_documents(documented, originals["methods"], grants, trusted,
                                "method_origins", catalog_ctx["as_of"], as_of)
    catalog = candidate_catalog(catalog_ctx, entries)
    answers = _review_documents(cases, originals["cases"], grants, trusted,
                                "reference_answers", frozen_at, as_of)
    benchmark = freeze_benchmark(benchmark_ctx, catalog, entry_id, plan, cases)
    body = dict(protocol_sha256=registration, datasets=datasets, methods=methods, answers=answers,
                catalog=catalog, benchmark=benchmark, checked_at=as_of, execution_eligible=False)
    return deepcopy(dict(body, digest=digest(body)))


def review_restored_copy(ctx, drill, *, store, active, indices, trusted):
    """Rehearse D09-15 to S08-08 using only a T7 isolated store.

    The host supplies the signed-off drill and separate index registration.
    The exercise verifies backup content, not a live migration or permission
    to switch versions. The destination is always new and disposable.
    """
    import tempfile
    from pathlib import Path
    from domains.data_support.storage import IsolatedStore, TEMP, guard
    from .lifecycle import review_recovery

    _require(type(store) is IsolatedStore, "ISOLATED_STORE_REQUIRED")
    binding = _pin(trusted, "recovery_inputs", [ctx, drill, active, indices])
    report = review_recovery(ctx, drill, trusted=trusted)
    _fields(active, "name version key")
    _require(active["name"] == drill["active_id"] and active["version"] == drill["old_version"],
             "RECOVERY_VERSION")
    _require(digest(store.read(active)) == drill["active_before"], "RECOVERY_ACTIVE")
    _fields(indices, "files dependencies", exact=True)
    keys = {active["key"]}
    for group, table in indices.items():
        _require(type(table) is dict and table.keys() == drill["backup"][group].keys(),
                 "RECOVERY_COVERAGE")
        for name, index in table.items():
            _fields(index, "reference bytes sha256", exact=True)
            ref = index["reference"]
            _fields(ref, "name version input_version key")
            _require(ref["name"] == name and ref["version"] == drill["old_version"]
                     and ref["input_version"] == drill["backup_id"] and _text(ref["key"]) not in keys,
                     "RECOVERY_VERSION")
            keys.add(ref["key"])
    guard.require_external_output(TEMP)
    manifest = {"files": {}, "dependencies": {}}
    with tempfile.TemporaryDirectory(dir=TEMP, prefix="restore-") as directory:
        target = IsolatedStore(Path(directory) / "copy")
        for group, table in indices.items():
            for name, index in table.items():
                restored = store.restore(index, target)
                _require(restored["ok"], "RECOVERY_COPY: " + ", ".join(restored["differences"]))
                manifest[group][name] = digest(target.read(index["reference"]))
    _require(digest(store.read(active)) == drill["active_after"], "RECOVERY_ACTIVE")
    _require(manifest == drill["backup"] == drill["restored"], "RECOVERY_CONTENT")
    body = dict(review=report, manifest=manifest, inputs_digest=binding, execution_eligible=False)
    return dict(body, digest=digest(body))


def review_return_drift(ctx, policy, history, current, *, series, convention, trusted):
    """Compare S07-06 account results once per period, separately from signals.

    Both windows must cover the checked series exactly, meeting at a period
    boundary. Only the policy, signal observations and source records are
    host inputs. No manually supplied performance or forward extrapolation.
    """
    from .lifecycle import _assess_drift
    from .returns import analyze_returns

    binding = _pin(trusted, "drift_protocol", [ctx, policy, history, current, digest(series), digest(convention)])
    _fields(ctx, "account_id mode currency strategy_id config_id as_of")
    _fields(history, "end start")
    _fields(current, "end start")
    returns = analyze_returns(series, convention=convention, trusted=trusted, as_of=ctx["as_of"])
    _require(all(ctx[k] == series[k] for k in ("account_id", "mode", "currency", "config_id"))
             and series["strategy_ids"] == [ctx["strategy_id"]] and series["status"] == "ok",
             "DRIFT_ACCOUNT")
    _require(convention is not None and returns["issues"].get("annualization") in (None, "SHORT_SAMPLE"),
             "DRIFT_CALENDAR")
    rows = returns["periods"]
    cut = _time(current["start"])
    _require(_time(history["start"]) == _time(rows[0]["start_at"]) and _time(history["end"]) == cut
             and _time(current["end"]) == _time(rows[-1]["end_at"])
             and any(_time(row["start_at"]) == cut for row in rows[1:]), "DRIFT_PERIOD")
    review = _assess_drift(ctx, policy, history, current, returns)
    body = dict(inputs_digest=binding, returns_digest=returns["digest"], review=review,
                execution_eligible=False)
    return dict(body, digest=digest(body))
