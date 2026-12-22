"""Offline, read-only views of adopted scores, research reviews and task records.

These inputs are owned by the reviewer, never query parameters. A component
directory is a dated reference, not a backdated score. No API here starts an
experiment, runs a factor, grants a data release or changes an account.
"""
import csv
from copy import deepcopy
from io import StringIO
from pathlib import Path

from domains.acceptance.net_sources import _manifests
from domains.acceptance.origin import _scores
from domains.control.contracts import COMPONENTS, VERSION, _fields, _hash, _require, _text, _time, digest
from domains.data_support import releases
from domains.performance import experiments
from domains.quant import factors


def _coverage(batch):
    c = batch["coverage"]
    for k in ("candidate_total", "eligible", "scored", "excluded", "valid", "known", "unknown"):
        _require(type(c[k]) is int and c[k] >= 0, "COVERAGE_TYPE")
    _require(c["candidate_set_complete"] is True and c["unknown"] == 0
             and c["candidate_total"] == c["known"] == c["eligible"] + c["excluded"]
             and c["excluded"] == len(batch["exclusions"]) and c["scored"] <= c["valid"] <= c["eligible"]
             and not batch["members"].keys() & batch["exclusions"].keys(), "COVERAGE_CONFLICT")
    return f"{c['scored']}/{c['eligible']} 有评分，排除 {c['excluded']}，缺评分 {c['eligible']-c['scored']}"


def _definition(spec, catalog):
    # Rebuild the formula from its input fields. A rehashed expression is not sufficient.
    fields = {"kind", "effectiveness", "sha256", "expression", "unit", "basis", "min_inputs"}
    _require(spec["formula"] != "documented", "CATALOG_ONLY")
    raw = {k:v for k,v in spec.items() if k not in fields}
    _require(factors.freeze_factor(raw, catalog=catalog) == spec, "DEFINITION_CONFLICT")
    catalog.append(spec)


def _batch_rows(binding, current):
    sources, batches = current["sources"], current["batches"]
    index = _manifests(batches, sources)
    catalog, usage = [], {key:[] for key in index}
    at = _time(binding["started_at"])
    for sid, src in sorted(sources.items()):
        inputs = src["proposal"]["inputs"]
        plan = inputs["plan"]
        rows = inputs["batches"]
        specs = plan.get("factors", [])
        _require(sid == plan["strategy_id"] and all(binding[k] == plan[k] for k in
                 ("run_id", "account_id", "config_id", "mode", "currency")) and _time(plan["as_of"]) == at,
                 "FACTOR_RUN_SCOPE")
        _require((plan["route"] == "research") == (not rows) and len(specs) == len(rows),
                 "FACTOR_ROUTE")
        signed = {z["batch_id"]:z for z in specs}
        _require(len(signed) == len(specs) and signed.keys() == {z["batch_id"] for z in rows}, "BATCH_LIST")
        _scores(inputs, {k:index[k] for k in signed}, at)
        for row in rows:
            key = row["batch_id"]
            item = signed[key]
            _require(item["sha256"] == index[key]["sha256"]
                     and all(row[k] == item[k] for k in ("factor_id", "definition_version"))
                     and _time(row["signal_available_at"]) <= at, "ADOPTED_SCORE")
            usage[key].append(sid)

    scores, snapshots = [], []
    for key, source in sorted(batches.items()):
        manifest = source["manifest"]
        batch = manifest["batch"]
        spec = batch["definition"]
        _definition(spec, catalog)
        for check in ("pool_digest", "calendar_digest", "detail_digest", "snapshot_id"):
            _hash(batch[check])
        cover = _coverage(batch)
        used = "、".join(usage[key])
        common = dict(source_ref=batch["source_ref"], source_sha256=batch["sha256"],
                      available_at=batch["as_of"], valid_until=batch["valid_until"],
                      factor_id=spec["factor_id"], batch_id=key, coverage=cover,
                      data_version=batch["data_version"], program_version=batch["code_version"],
                      score_sha256=index[key]["sha256"], received_at=manifest["received_at"],
                      published_at_source=manifest["published_at"], period=manifest["period_id"],
                      used_by=used, version=spec["formula_version"])
        withdrawn = source["withdrawn_at"]
        if withdrawn and _time(withdrawn) <= _time(binding["published_at"]):
            common.update(withdrawn_at=withdrawn, missing_reason="SCORE_LATER_WITHDRAWN",
                          valid_until=min(batch["valid_until"], withdrawn, key=_time))
        snapshots.append(dict(common, record_id=digest(["inputs",key]), snapshot_id=batch["snapshot_id"],
                              label=f"{key} · {spec['name']} · 输入快照", purpose="当次评分输入回看",
                              pool_sha256=batch["pool_digest"], calendar_sha256=batch["calendar_digest"],
                              inputs_known_at=batch["inputs_known_at"], universe_version=batch["universe_version"],
                              rule_version=batch["cleaning"]["version"], verification="未核实正式数据用途许可"))
        for row in batch["rows"]:
            sid = row["instrument_id"]
            scores.append(dict(common, record_id=digest(["score",key,sid]), instrument_id=sid, symbol=row["symbol"],
                               label=f"{spec['name']} · {row['symbol']} · {key}", score=row["score"],
                               definition=spec["expression"], definition_sha256=spec["sha256"],
                               unit="percentile" if batch["cleaning"]["percentile"] else
                                    "zscore" if batch["cleaning"]["standardize"] else spec["unit"],
                               direction=spec["direction"], window=spec["window"], horizon=spec["horizon"],
                               verification="已核对原批次和接收记录，未独立复算", effectiveness="未检验",
                               adoption="已作为当次策略输入" if row["score"] is not None else "缺评分，未参与排名",
                               reason=row["missing_reason"],
                               **({"missing_reason":"SCORE_MISSING"} if row["score"] is None
                                  and "missing_reason" not in common else {})))
        for sid, reason in sorted(batch["exclusions"].items()):
            scores.append(dict(common, record_id=digest(["score",key,sid]), instrument_id=sid,
                               symbol=manifest["excluded_symbols"][sid], label=f"{spec['name']} · {sid} · 已排除",
                               score=None, reason=reason, adoption="排除，未参与排名"))
    return scores, snapshots


def _reference(index, binding):
    _fields(index, ("checked_at","sha256"))
    _require(index["sha256"] == releases.FACTOR_INDEX and
             _time(index["checked_at"]) <= _time(binding["published_at"]), "CATALOG_SCOPE")
    # This walks only the checked metadata and original definition files.
    inventory = releases.inventory()
    info = inventory["assets"]["components"]
    raw = releases._file(Path(info["path"]), releases.guard.ROOT, index["sha256"])
    rows = []
    for row in csv.DictReader(StringIO(raw.decode("utf-8-sig"))):
        factor, component = _text(row["source_id"]), _text(row["component"])
        rows.append(dict(record_id=digest(["catalog",factor,component]), source_ref="component_index",
                         source_sha256=index["sha256"], available_at=index["checked_at"],
                         label=f"目录 · {factor} · {component}", factor_id=factor, component_id=component,
                         definition=row["formula_version"], definition_sha256=row["definition_sha256"],
                         frequency=row["frequency"], parameters=row["parameters"], coverage="目录不含计算覆盖率",
                         verification="定义文件摘要已核对，复算待验", effectiveness="待验",
                         adoption="仅供查阅，采用情况见当次批次"))
    _require(len(rows) == len({r["record_id"] for r in rows}) == inventory["components"] == 578
             and len({r["factor_id"] for r in rows}) == inventory["factors"] == 527, "CATALOG_INCOMPLETE")
    return rows


def _read(host, role, key, pin):
    _require(callable(host.get(role)), "REVIEW_READER_REQUIRED")
    row = deepcopy(host[role](_text(key)))
    _require(type(row) is dict and digest(row) == pin, "REVIEW_SOURCE_CHANGED")
    return row


def _review_benchmark(src, validation, pins, host, binding, key):
    """Require independent original records before attributing an outside review.

    Fixtures can exercise the historical display only as explicitly marked examples.
    No original file content, answers or grants are added to the output pages.
    """
    ctx = src["contexts"]
    if validation["evidence_type"] == "fixture" and "input_proof" not in pins:
        catalog = experiments.candidate_catalog(ctx["catalog"], src["entries"])
        return experiments.freeze_benchmark(ctx["benchmark"], catalog, src["entry_id"],
                                            src["plan"], src["cases"])
    from domains.performance.service import review_experiment_inputs

    _require("input_proof" in pins and "input_controls" in pins, "EXPERIMENT_INPUT_PROOF_REQUIRED")
    _require("reviewed_at" in host and _time(binding["published_at"]) <= _time(host["reviewed_at"]),
             "EXPERIMENT_REVIEW_CLOCK")
    proof = _read(host, "read_experiment_proof", key, pins["input_proof"])
    _fields(proof, ("account_window","experiment_id","deliveries","originals","grants"))
    _require(proof["account_window"] == task_binding(binding) and proof["experiment_id"] == key,
             "EXPERIMENT_PROOF_BINDING")
    _fields(proof["originals"], ("methods","cases"))
    for collection in proof["originals"].values():
        _require(type(collection) is dict, "INVALID_EXPERIMENT_ORIGINAL")
        for document in collection.values():
            _fields(document, ("content","license_ref"))
            document["content"] = _original_bytes(document["content"])
    _require(type(proof["deliveries"]) is dict, "INVALID_EXPERIMENT_DATASETS")
    for delivery in proof["deliveries"].values():
        _fields(delivery, ("plan","packet","sources","licenses"))
        _require(type(delivery["sources"]) is dict, "INVALID_EXPERIMENT_BATCHES")
        delivery["sources"] = {k:_original_bytes(v) for k,v in delivery["sources"].items()}
    review = review_experiment_inputs(ctx["catalog"], ctx["benchmark"], src["entries"],
        src["entry_id"], src["plan"], src["cases"], deliveries=proof["deliveries"],
        originals=proof["originals"], grants=proof["grants"], trusted=pins["input_controls"],
        as_of=host["reviewed_at"])
    return review["benchmark"]


def _original_bytes(value):
    from base64 import b64decode, b64encode

    data = b64decode(_text(value), validate=True)
    _require(b64encode(data).decode("ascii") == value, "INVALID_ORIGINAL_ENCODING")
    return data


def _experiment(key, pins, host, binding, sources):
    required = ("archive","comparison","validation","challenge")
    _fields(pins, required + (("input_proof","input_controls") if "input_proof" in pins else ()))
    src = _read(host, "read_experiment", key, pins["archive"])
    _fields(src, ("account_run_id","account_window","contexts","entries","entry_id","plan","cases","baseline","candidate"))
    ctx = src["contexts"]
    _fields(ctx, ("catalog","benchmark","baseline","comparison","challenge"))
    plan = src["plan"]
    sid = ctx["catalog"]["strategy_id"]
    _require(src["account_run_id"] == binding["run_id"] and src["account_window"] == task_binding(binding)
             and key == plan["experiment_id"]
             and sid in sources and plan["basis"]["config_id"] == binding["config_id"], "EXPERIMENT_BINDING")
    times = [_time(ctx[k]["as_of"]) for k in ("catalog","benchmark","baseline","comparison","challenge")]
    _require(times == sorted(times) and times[-1] <= _time(binding["published_at"])
             and _time(plan["holdout"]["end"]) <= times[-1], "EXPERIMENT_CLOCK")
    for row in ctx.values():
        _require(row["strategy_id"] == sid and all(row[k] == binding[k] for k in
                 ("account_id","config_id","mode","currency")), "EXPERIMENT_SCOPE")
    validation = _read(host, "read_validation", key, pins["validation"])
    _require(validation.get("evidence_type") in ("fixture","real"), "EVIDENCE_TYPE")
    bench = _review_benchmark(src, validation, pins, host, binding, key)
    baseline = experiments.score_baseline(ctx["baseline"], bench, src["baseline"])
    comp = experiments.compare_methods(ctx["comparison"], baseline, src["candidate"])
    review = experiments.assess_challenger(ctx["challenge"], comp, validation,
                  trusted={k:pins[k] for k in ("comparison","validation")})
    _require(digest(review) == pins["challenge"] and review["effect"] == "none", "CHALLENGE_CONFLICT")
    result = review["result"]
    kind = "隔离样例" if validation["evidence_type"] == "fixture" else "外部复核记录"
    shared = dict(experiment_id=key, hypothesis=plan["hypothesis"], origin_strategy_id=sid,
                  available_at=review["as_of"], baseline=plan["baseline"]["version"],
                  candidate=plan["candidate"]["version"], sample=plan["holdout"]["sample_id"],
                  evidence_kind=kind, comparison_sha256=pins["comparison"], validation_sha256=pins["validation"])
    study = dict(shared, record_id=digest(["experiment",key]), label=f"{key} · {kind} · 对照实验",
                 source_ref=comp["source_ref"], source_sha256=pins["archive"],
                 parameters=plan["basis"]["scoring_ref"], benchmark_ref=plan["basis"]["benchmark_ref"],
                 period=plan["basis"]["start"]+" 至 "+plan["basis"]["end"],
                 disputed_count=len(bench["disputed"]), result=comp["status"],
                 baseline_correct=comp["baseline"]["correct"], candidate_correct=comp["candidate"]["correct"],
                 known_count=comp["baseline"]["known_count"], correct_delta=comp["correct_delta"])
    change = dict(shared, record_id=digest(["review",key]), label=f"{key} · {kind} · 独立复核",
                  source_ref=review["source_ref"], source_sha256=pins["challenge"],
                  result=review["status"], adoption="仅复核建议，未核实采用决定",
                  holdout_period=plan["holdout"]["start"]+" 至 "+plan["holdout"]["end"],
                  counter_evidence=validation["counterevidence"], net_bps=validation["net_bps"],
                  fee_cents=validation["fee_cents"], risk_bps=validation["risk_bps"],
                  selection_bps=validation["selection_bps"])
    if comp["gaps"]:
        study.update(missing_reason="EXPERIMENT_GAPS",
                     reason="、".join(k+" "+",".join(v) for k,v in sorted(comp["gaps"].items())))
    if result["gaps"] or result["failed"]:
        change["reason"] = "、".join(result["gaps"] + result["failed"])
    if result["gaps"]:
        change["missing_reason"] = "VALIDATION_GAPS"
    return study, change


def task_binding(binding):
    return digest({k:binding[k] for k in ("run_id","account_id","config_id","config_sha256","scope",
                                         "ledger_id","ledger_snapshot_sha256","event_upper_seq")})


def _task(key, pin, host, binding):
    receipt = _read(host, "read_task_run", key, pin)
    m = receipt["manifest"]
    _require(m["schema_version"] == VERSION and m["component"] in COMPONENTS
             and receipt["digest"] == digest(m) and key == m["run_id"] and m["scope"] == binding["scope"]
             and m["inputs"].get("account.window") == task_binding(binding)
             and m["config"] == dict(version=binding["config_id"], digest=binding["config_sha256"])
             and digest(m["ledger"]) == digest(dict(ledger_id=binding["ledger_id"],
                 event_upper_seq=binding["event_upper_seq"], digest=binding["ledger_snapshot_sha256"])),
             "TASK_SCOPE")
    _require(type(m["sample_window"]) is list and len(m["sample_window"]) == 2
             and _time(m["sample_window"][0]) <= _time(m["sample_window"][1]) <= _time(m["as_of"])
             <= _time(receipt["recorded_at"]) <= _time(binding["published_at"]), "TASK_CLOCK")
    failed = m["exit_code"] != 0
    _require(type(m["exit_code"]) is int and receipt["status"] == ("failed" if failed else "recorded")
             and not receipt["gaps"] and bool(m.get("failure")) == failed and m["environment"]
             and (failed or m["artifacts"]), "TASK_STATUS")
    for pin_value in (*m["inputs"].values(), *m["artifacts"].values()):
        _hash(pin_value)
    # No raw command, environment, host paths, access grants or failure text.
    return dict(record_id=digest(["task",key]), available_at=receipt["recorded_at"],
                source_ref=key, source_sha256=pin, task_id=m["task_id"], tool=m["component"],
                program_version=m["code_version"], status=receipt["status"], exit_code=m["exit_code"],
                artifact_ref=digest(m["artifacts"]), artifact_count=len(m["artifacts"]),
                label=f"{m['component']} · {m['task_id']} · " + ("失败" if failed else "已有回执"),
                **({"issue":"任务失败，需复核原始回执"} if failed else {}))


def evidence_pages(binding, current, trusted, host):
    """Rebuild only from the independently pinned inputs of this account window."""
    pages, gaps = {}, {}
    scores, snapshots = _batch_rows(binding, current)
    if "component_index" in trusted:
        scores.extend(_reference(trusted["component_index"], binding))
    elif scores:
        gaps["factors"] = ["CATALOG_NOT_ATTACHED"]
    if scores:
        pages["factors"] = scores
        gaps.setdefault("factors", []).append("FACTOR_RECHECK_PENDING")
    if snapshots:
        pages["data"] = snapshots
        gaps["data"] = ["DATA_RELEASE_UNVERIFIED"]
    for key, pins in sorted(trusted.get("experiments", {}).items()):
        study, change = _experiment(key, pins, host, binding, current["sources"])
        pages.setdefault("quant", []).append(study)
        pages.setdefault("evolution", []).append(change)
        gaps["evolution"] = ["ADOPTION_UNVERIFIED"]
    for key, pin in sorted(trusted.get("task_runs", {}).items()):
        pages.setdefault("infrastructure", []).append(_task(key, pin, host, binding))
    return pages, gaps
