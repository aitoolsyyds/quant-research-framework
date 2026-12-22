"""Read-only technical evidence for the fixed eight-stage baseline.

No task submission or approval. Matrix status concerns only the named
isolated cases. A successful run never supplies a business receipt.
"""
import ast
from collections import Counter
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from domains.control.contracts import digest
from domains.control.storage import guard, PROJECT, PORTAL

GUIDE = PORTAL.parent / "项目地图/2026-12-05/制作规格"
STAGES = dict(zip(["00", "05", "01", "02", "03", "04", "Portal", "08"], "一二三四五六七八"))


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _indices(spec, business):
    rows = spec["features"]
    features = {f["id"]: f for f in rows}
    require(len(rows) == len(features) == len(business) == 148 and
            set(features) == {b["feature_id"] for b in business}, "FEATURE_SET_CHANGED")
    modules = {m["owner"]: m["ids"] for m in spec["modules"]}
    require(len(modules) == len(spec["modules"]) == 42 and
            Counter(i for group in modules.values() for i in group) == Counter(features.keys()),
            "MODULE_COVERAGE")
    require(sum(len(f["ref"]) for f in rows) == 342, "REFERENCE_COUNT")
    require(sum(len(f["deps"]) for f in rows) == 313, "DEPENDENCY_COUNT")
    names = set()
    for key, f in features.items():
        require(key in modules.get(f["owner"], []) and f["owner"].split("/")[0] in STAGES,
                "WRONG_OWNER:" + key)
        require(len(set(f["deps"])) == len(f["deps"]) and all(
            x in features and int(features[x]["level"]) < int(f["level"]) for x in f["deps"]),
            "INVALID_DEPENDENCY:" + key)
        require(len(f["testDesign"]) == 3, "CASE_COUNT:" + key)
        for t in f["testDesign"]:
            require(t["expected"].strip() and t["name"] and t["name"] not in names,
                    "INVALID_CASE:" + key)
            names.add(t["name"])
    return features


def _run(raw, earlier):
    hits = raw["success"]
    require(type(hits) is dict and len(hits) == raw["tests"] and not any(
        raw[k] for k in ("failures", "errors", "skipped")), "INCOMPLETE_RUN")
    require(earlier <= hits.keys(), "LOST_REGRESSION")
    require(datetime.fromisoformat(raw["started"]) <= datetime.fromisoformat(raw["completed"]),
            "INVALID_CLOCK")
    return set(hits)


def assertion_lines(source):
    """Locate test methods with direct assertions or same-class assertion helpers."""
    lines = {}
    for cls in ast.parse(source).body:
        if not isinstance(cls, ast.ClassDef):
            continue
        methods = {f.name: f for f in cls.body if isinstance(f, ast.FunctionDef)}
        calls = {key: {n.func.attr for n in ast.walk(fn) if isinstance(n, ast.Call)
                       and isinstance(n.func, ast.Attribute) and isinstance(n.func.value, ast.Name)
                       and n.func.value.id == 'self'} for key, fn in methods.items()}
        verified = {key for key, names in calls.items() if any(n.startswith("assert") for n in names)
                    or any(isinstance(stmt, ast.Assert) for stmt in ast.walk(methods[key]))}
        for key in methods:
            if key.startswith("test_") and (key in verified or calls[key] & verified):
                require(key not in lines, "DUPLICATED_CASE:" + key)
                lines[key] = methods[key].lineno
    return lines


def case_result(name, expected, origin, latest, module, lines):
    matches = [k for k in origin if k.startswith(module + ".") and k.endswith("." + name)]
    require(len(matches) == 1 and matches[0] in latest and name in lines,
            "MISSING_OR_DUPLICATED_RESULT:" + name)
    return dict(test=matches[0], line=lines[name], expected=expected, observed="隔离断言通过",
                differences=[], scope="isolated", business="unverified")


ADAPTERS = {
    "00": "control/service.py", "05": "data_support/pipeline.py",
    "01": "investment/service.py", "02": "quant/service.py",
    "03": "execution/service.py", "04": "performance/service.py",
    "Portal": "portal/routes.py", "08": "acceptance/readback.py",
}

# Independent of the editable mapping. Shared tests must still cover each named handoff.
SHORTFALL = "test_performance_integration.ExecutionAttribution.test_verified_shortfall_window"
EXPERIMENT = "test_performance_integration.ExperimentReview.test_verified_snapshot_and_fixed_answers"
TRANSFERS = {
    "R07": ("review_capacity", "test_execution_integration.CapacityDelivery.test_paired_rejection_preserves_requested_quantity"),
    "X03": ("stage_publication", "test_execution_integration.StoredIntentDelivery.test_interruption_then_replay_and_read_only_restart"),
    "X16": ("review_target_periods", {
        "S04-14→X16": "test_execution_integration.TargetExecutionReview.test_partial_uses_actual_four_not_target_ten",
        "R09→X16": "test_execution_integration.TargetExecutionReview.test_stop_cannot_create_new_order",
        "S04-15→X16": "test_execution_integration.ScoredExecutionReview.test_stopped_with_no_order_and_missing_period",
    }),
    "X17": ("review_cost_periods", "test_execution_integration.CostDelivery.test_net_is_already_after_fee"),
    "S07-05": ("value_account", "test_performance_valuation.FeeVerificationTests.test_tax_and_commission_do_not_change_recorded_cash"),
    "S07-09": ("review_account", "test_performance_integration.BenchmarkAdmission.test_independent_research_only_grants"),
    "S07-11": ("review_account", "test_performance_integration.JointAttribution.test_verify_both_execution_owners"),
    "S07-12": ("review_account", "test_performance_integration.FactorAttributionHandoff.test_verified_frozen_factor_receipt"),
    "S07-13": ("review_account", SHORTFALL),
    "S07-14": ("review_account", SHORTFALL),
    "S08-01": ("review_experiment_inputs", EXPERIMENT),
    "S08-03": ("review_experiment_inputs", EXPERIMENT),
}


def transfer_targets():
    """Actual defining module, including the valuation function re-exported by performance."""
    targets = {}
    for feature, (fn, tests) in TRANSFERS.items():
        module = "performance.valuation" if fn == "value_account" else (
            "performance.service" if feature.startswith("S") else "execution.service")
        for test in tests.values() if isinstance(tests, dict) else [tests]:
            target = "domains." + module + "." + fn
            require(targets.setdefault(test, target) == target, "AMBIGUOUS_HANDOFF")
    return targets


def verify_calls(suite):
    targets = transfer_targets()
    require(suite.get("transfer_calls") == targets and targets.keys() <= set(suite["success"]),
            "TRANSFER_NOT_OBSERVED")


def _binding(key, prefix, impl, trace, stage, executed, files):
    root = PORTAL.relative_to(PROJECT)
    adapter = str(root / "domains" / ADAPTERS[prefix])
    direct = prefix == "00"
    require(impl.get("entry") == (adapter if direct else impl["source"]), "WRONG_ENTRY:" + key)
    if direct:
        require(not any(k.startswith("integration") for k in impl), "UNEXPECTED_ADAPTER:" + key)
    else:
        require(impl.get("integration") == adapter and impl.get("integrationSha256") == files.get(adapter),
                "WRONG_ADAPTER:" + key)
    receipt = "regressionReceipt" if direct else "integrationReceipt"
    require(impl.get(receipt) == trace["path"] and impl.get(receipt + "Sha256") == trace["sha256"],
            "STALE_INTEGRATION_RECEIPT:" + key)
    required = {adapter, impl["entry"], impl["source"], impl["testFile"]}
    if key == "D00-12":
        verifier = str(root / "domains/acceptance/matrix.py")
        require(impl.get("matrix") == verifier, "WRONG_MATRIX")
        required.add(verifier)
    if key in TRANSFERS:
        fn, tests = TRANSFERS[key]
        field = "transferTests" if isinstance(tests, dict) else "transferTest"
        require(impl.get("transferEntry") == fn and impl.get(field) == tests
                and not ({"transferTest", "transferTests"} - {field}) & impl.keys(), "WRONG_TRANSFER:" + key)
        require(impl.get("transferProof") == stage["log"] and impl.get("transferProofSha256") == stage["log_sha256"],
                "STALE_TRANSFER_PROOF:" + key)
        for test in tests.values() if isinstance(tests, dict) else [tests]:
            required.add(str(root / "tests" / (test.split(".")[0] + ".py")))
            target = transfer_targets()[test].rsplit(".", 1)[0]
            required.add(str(root / (target.replace(".", "/") + ".py")))
    else:
        require(not any(k.startswith("transfer") for k in impl), "UNEXPECTED_TRANSFER:" + key)
    require(required <= executed and all(p in files and files[p] == stage["regression_source"].get(p)
                                         for p in required), "UNVERIFIED_ENTRY:" + key)


def _bindings(features, trace, stage, run):
    suite = run["suite"]
    require(run["passed"] is True and suite["passed"] is True and not suite["skipped"]
            and len(suite["success"]) == suite["tests"] == stage["tests"]
            and set(suite["success"]) == stage["success"].keys()
            and all(ok is True for ok in stage["success"].values()), "INCONSISTENT_REGRESSION")
    require(TRANSFERS.keys() <= features.keys(), "INCOMPLETE_HANDOFFS")
    verify_calls(suite)
    executed = set(suite["executed"])
    for key, feature in features.items():
        impl = feature["implementation"]
        if key == "D00-12":
            require(impl.get("isolatedVerification") == "tools/框架验收/独立复验.py"
                    and impl.get("isolatedVerificationSha256") == run["tool"]
                    == stage["source"].get(impl["isolatedVerification"]), "WRONG_RUNNER")
        _binding(key, feature["owner"].split("/")[0], impl, trace, stage, executed, run["files"])


def read_matrix():
    """Recheck source, ledger of prior tests, case bodies and every current pin."""
    folder = guard.ROOT / "05_数据与运行支撑"
    guard.require_external_output(folder)
    seen, cases, technical, traces = {}, {}, {}, []
    bodies = {}

    def read(path):
        path = Path(path)
        require(path.is_absolute() and path.resolve() == path and
                (path.is_relative_to(PROJECT) or path.is_relative_to(folder)),
                "UNREGISTERED_SOURCE:" + str(path))
        raw = path.read_bytes()
        checksum = sha256(raw).hexdigest()
        require(seen.setdefault(str(path), checksum) == checksum, "CHANGED_DURING_CHECK")
        return raw

    def verify(path, checksum):
        if str(path) not in seen:
            read(path)
        require(seen[str(path)] == checksum, "PIN_MISMATCH:" + str(path))

    listing = json.loads(read(GUIDE / "文件清单.json"))
    require(len({r["file"] for r in listing}) == len(listing) == 13, "BUNDLE_CHANGED")
    for entry in listing:
        require(len(read(GUIDE / entry["file"])) == entry["bytes"], "GUIDE_SIZE")
        verify(GUIDE / entry["file"], entry["sha256"])
    spec = json.loads(read(GUIDE / "功能实施与验收映射.json"))
    verify(GUIDE / spec["source"], spec["source_sha256"])
    features = _indices(spec, json.loads(read(GUIDE / spec["source"])))
    stages, current, latest = {}, {}, set()
    for prefix, number in STAGES.items():
        path = folder / f"第{number}阶段独立验收/验收结果.json"
        receipt = json.loads(read(path))
        latest = _run(receipt, latest)
        expected = {k for k, f in features.items() if f["owner"].startswith(prefix + "/")}
        require(set(receipt["checks"]) == expected, "WRONG_STAGE:" + prefix)
        if traces:
            require(receipt["previous_receipt"] == traces[-1]["path"], "MISSING_PREDECESSOR")
            if "previous_sha256" in receipt:
                verify(traces[-1]["path"], receipt["previous_sha256"])
        if "log" in receipt:
            verify(receipt["log"], receipt["log_sha256"])
        current.update(receipt["source"])
        stages[prefix] = receipt
        traces.append(dict(path=str(path), sha256=seen[str(path)], tested_at=receipt["completed"],
                           count=len(expected), regression=len(latest)))
    for path, pin in current.items():
        verify(PROJECT / path, pin)
    for path, pin in stages["08"]["regression_source"].items():
        verify(PROJECT / path, pin)
    _bindings(features, traces[-1], stages["08"], json.loads(read(stages["08"]["log"])))
    for key, f in features.items():
        prefix = f["owner"].split("/")[0]
        impl, stage = f["implementation"], stages[prefix]
        path = folder / f"第{STAGES[prefix]}阶段独立验收/验收结果.json"
        require(impl["receipt"] == str(path), "WRONG_RECEIPT:" + key)
        verify(path, impl["receiptSha256"])
        for ref in f["ref"]:
            verify(PROJECT / ref["source"], ref["sha256"])
        for k, h in (("source", "sha256"), ("testFile", "testSha256")):
            verify(PROJECT / impl[k], impl[h])
            require(impl[h] == current.get(impl[k]), "SOURCE_NOT_TRACKED:" + key)
        tf = PROJECT / impl["testFile"]
        if tf not in bodies:
            bodies[tf] = assertion_lines(read(tf))
        require([c["name"] for c in f["testDesign"]] == stage["checks"][key], "CASE_LIST:" + key)
        for c in f["testDesign"]:
            if "expected" in stage:
                require(c in stage["expected"][key], "EXPECTED_CHANGED:" + key)
            if "cases" in stage:
                require(any(u["expected"] == c["expected"] and u["test"].endswith("." + c["name"])
                            for u in stage["cases"][key]), "EXPECTED_CHANGED:" + key)
            case = case_result(c["name"], c["expected"], stage["success"], latest, tf.stem, bodies[tf])
            cases[c["name"]] = dict(case, feature=key, test_file=str(tf), source=impl["source"],
                                     input_digest=digest([impl["sha256"], impl["testSha256"], c]),
                                     receipt=str(path), checked_at=stages["08"]["completed"])
        technical[key] = dict(owner=f["owner"], cases=stage["checks"][key], status="isolated_pass",
                              dependencies=f["deps"], business="unverified")
    require(len(cases) == 444, "DENOMINATOR_CHANGED")
    for path in list(seen):
        read(path)
    guard.require_external_output(folder)
    return dict(status="isolated_only", features=technical, cases=cases, stages=traces,
                regression=len(latest), pins=seen, business_passed=0,
                business_unverified=len(technical), formal_execution="paused")


if __name__ == "__main__":
    print(json.dumps(read_matrix(), ensure_ascii=False, indent=2))
