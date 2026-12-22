"""Read-only Portal delivery projection. No execution, store access or authorization.

Counts cover unique features, not test methods. The program column concerns
mapped logic only. A historical isolation result is retained on source drift.
"""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from typing import NamedTuple

from domains.control.storage import PROJECT, PORTAL, guard
from domains.portal.workspace import PAGES
from . import matrix


class Evidence(NamedTuple):
    """Reviewed pins supplied by the host, never by an HTTP request or a directory scan."""
    mapping_sha256: str
    checklist: str
    checklist_sha256: str


BASELINE = Evidence(
    "f1b9c9e9a6cd1080f9a597f73cf7694f9a567eb7f68568bbc01f9909ea94e160",
    "20261216_185135_607152_工作台与数据交接独立条件核对后148项真实业务验收清单.json",
    "81c3ec9cc8631cbe3383960526c454c3b982ea081297212721577200e6320c43",
)
DIMENSIONS = dict(design="设计", program="程序", ui="界面", independent="独立验收",
                  integration="真实联验", formal="正式验收")
TITLES = ("首页总览", "个人投资配置", "投资机会", "个股研究", "宏观与行业", "因子中心",
          "策略实验", "选股与组合", "风险中心", "模拟交易", "资金与持仓", "绩效复盘",
          "策略改进", "数据中心", "系统与任务")
# One primary destination per feature. Cross-page links do not add to the denominator.
GROUPS = {"S01": "personal", "S02": "research", "F03": "factors", "S04": "portfolio",
          "R": "risk", "X": "execution", "S07": "performance", "S08": "evolution",
          "D09": "data", "D00": "infrastructure", "DEC": "opportunities", "AUTO": "infrastructure"}
OVERRIDES = {
    "overview": "D00-09",
    "opportunities": "S02-02 S02-16 S02-17 S02-20",
    "macro": "S02-05 S02-06 S02-12",
    "factors": "S01-13 D00-11",
    "quant": "S01-12 S04-14 S08-03 S08-04 S08-05",
    "holdings": "X08 X09 X10 X11 X13 X14 X15",
    "infrastructure": "D09-16 D09-18",
}
PRIMARY = {key: page for page, ids in OVERRIDES.items() for key in ids.split()}
# The verified local components leave these integration steps open in this baseline.
FOLLOW_UP = {
    "D00-05": "核对获准预算、余额及任务绑定",
    "D00-07": "核对原始授权来源、范围和撤销接入",
    "D00-10": "核对五方收发、签收、拒收和实际消费",
    "D00-09": "复验主界面与后端的操作、导出和重开",
}
CONDITIONS = {
    "缺原始凭证": "核实原始凭证和适用范围后再验收",
    "依赖待验": "核验所列上游凭证及接收结果",
    "待正式数据交接": "正式用途获准后按范围只读联验",
    "本次范围通过": "仅核实管理范围，正式运行仍暂停",
}
SUPPORT = guard.ROOT / "05_数据与运行支撑"
MAPPING = matrix.GUIDE / "功能实施与验收映射.json"
INVALID = (ValueError, TypeError, AttributeError, KeyError, IndexError, RuntimeError, OSError)


def _page(key):
    group = key.partition("-")[0] if "-" in key else key[0]
    return PRIMARY.get(key, GROUPS[group])


def _digest(path):
    if not path.is_file() or path.resolve() != path:
        raise ValueError("unsafe source")
    return sha256(path.read_bytes()).hexdigest()


def _unique(pairs):
    result = dict(pairs)
    matrix.require(len(result) == len(pairs), "duplicate key")
    return result


def _read(path, pin):
    matrix.require(path.is_file() and path.resolve() == path, "unsafe receipt")
    raw = path.read_bytes()
    matrix.require(sha256(raw).hexdigest() == pin, "receipt changed")
    return json.loads(raw, object_pairs_hook=_unique)


def _receipt(name, pin):
    matrix.require(Path(name).name == name and name.endswith(".json"), "invalid receipt")
    return _read(SUPPORT / "第八阶段独立验收" / name, pin)


def _design(pin):
    spec = _read(MAPPING, pin)
    business = _read(matrix.GUIDE / "148项功能规格与原生任务映射.json", spec["source_sha256"])
    features = matrix._indices(spec, business)
    for row in business:
        f = features[row["feature_id"]]
        design = row["design"]
        names = ["test_" + f["id"].replace("-", "_") + "_" + suffix
                 for suffix in ("ok", "error", "acceptance")]
        matrix.require([case["name"] for case in f["testDesign"]] == names
                       and design["目的"] == f["name"] and design["业务规则"].strip()
                       and design["验收"] == f["testDesign"][2]["expected"]
                       and _page(f["id"]) in PAGES, "invalid design")
    return features


def _stage(prefix, features, prior, previous_pin):
    path = SUPPORT / f"第{matrix.STAGES[prefix]}阶段独立验收/验收结果.json"
    group = {i: f for i, f in features.items() if f["owner"].startswith(prefix + "/")}
    pins = {f["implementation"]["receiptSha256"] for f in group.values()}
    matrix.require(len(pins) == 1, "ambiguous stage")
    pin = pins.pop()
    stage = _read(path, pin)
    current = matrix._run(stage, prior)
    matrix.require(stage["checks"].keys() == group.keys()
                   and stage.get("previous_sha256", previous_pin) == previous_pin, "wrong stage")
    successes = Counter((test.split(".")[0], test.rsplit(".", 1)[-1]) for test in current)
    for key, f in group.items():
        impl = f["implementation"]
        names = [case["name"] for case in f["testDesign"]]
        module = Path(impl["testFile"]).stem
        expected = (stage["expected"][key] if "expected" in stage else
                    [{"name": case["test"].rsplit(".", 1)[-1], "expected": case["expected"]}
                     for case in stage["cases"][key] if case["test"] in current])
        matrix.require(impl["receipt"] == str(path) and names == stage["checks"][key]
                       and expected == f["testDesign"]
                       and all(successes[module, name] == 1 for name in names), "wrong cases")
    return stage, current, pin


def _isolation(features):
    prior, pin = set(), None
    for prefix in matrix.STAGES:
        last, prior, pin = _stage(prefix, features, prior, pin)
    matrix.require(all(v is True for v in last["success"].values()), "failed regression")
    sources = last["regression_source"]
    for f in features.values():
        impl = f["implementation"]
        matrix.require(impl.get("regressionReceiptSha256", impl.get("integrationReceiptSha256")) == pin
                       and sources[impl["source"]] == impl["sha256"]
                       and sources[impl["testFile"]] == impl["testSha256"]
                       and ("integration" not in impl or
                            sources[impl["integration"]] == impl["integrationSha256"]), "wrong binding")
    return last, pin


def _business(evidence, features, last, pin):
    table = _receipt(evidence.checklist, evidence.checklist_sha256)
    items = table["items"]
    matrix.require(table["source_version"]["sha256"] == evidence.mapping_sha256
                   and table["stage"]["sha256"] == pin and table["stage"]["tested_at"] == last["completed"]
                   and datetime.fromisoformat(table["at"]) >= datetime.fromisoformat(last["completed"])
                   and items.keys() == features.keys(), "unbound checklist")
    for key, f in features.items():
        row, impl = items[key], f["implementation"]
        matrix.require(row["source"] == impl["sha256"] and row["module"] == f["owner"]
                       and row["name"] == f["name"] and row["criterion"] == f["testDesign"][2]["expected"]
                       and row["depends"] == f["deps"] and set(row["formal_dependencies"]) <= features.keys()
                       and set(row.get("upstream_gaps", [])) <= features.keys()
                       and row["status"] in CONDITIONS
                       and row["formal_passed"] is False, "invalid business evidence")
        if "integration" in impl:
            matrix.require(table["adapters"][key] == dict(path=impl["integration"],
                                                         sha256=impl["integrationSha256"]), "wrong adapter")
    matrix.require(table["formal_business_passed"] == 0
                   and Counter(r["status"] for r in items.values()) == table["counts"]
                   and sorted(table["management_only"]) ==
                   sorted(k for k, r in items.items() if r["status"] == "本次范围通过"), "wrong totals")
    return table


# Offline collectors run only inside the isolated test suite. No live route imports them.
COLLECTORS = {
    "chain": ("R08", "DEC-01", "S04-14"),
    "book": ("S04-03", "S04-06", "S04-13", "S04-X01"),
    "trace": ("D00-12", "D00-03", "AUTO-01"),
    "recovery": ("D09-03", "D09-13", "D09-15", "D09-18"),
    "reopen": ("D00-09", "D00-08", "D09-16"),
    "proof": ("D00-05", "D00-07", "D00-10"),
}
OBSERVED_KEYS = frozenset(k for keys in COLLECTORS.values() for k in keys)


# A full version-bound replay must include these program-level negative and
# positive checks. Missing issuer originals still block all real uses.
PROGRAM_TESTS = {
    "D00-05": ("test_portal_desk_proof.DeskProofTests.test_budget_and_revocation",
               "test_control_proofs.Proofs.test_new_bill_without_local_event_prevents_old_balance"),
    "D00-07": ("test_control_proofs.Proofs.test_host_three_sources_and_withdrawal",
               "test_control_proofs.Proofs.test_issuer_revocation_ahead_of_journal",
               "test_control_proofs.Proofs.test_host_rejects_stale_future_or_wrong_policy"),
    "D00-10": ("test_portal_desk_proof.DeskProofTests.test_no_promotion_or_rejected_endpoint",
               "test_control_proofs.Proofs.test_handoff_pin_requires_chain_and_exact_receiver",
               "test_control_proofs.Proofs.test_synthetic_handoff_cannot_be_promoted_by_pins"),
    "D00-09": ("test_portal_desk_reopen.ReopenEvidence.test_collect",
               "test_portal_desk_reopen.ReopenEvidence.test_out_of_range_event_and_invalid_correction",
               "test_portal_desk_reopen.ReopenEvidence.test_rate_limit_without_local_reference"),
}


def program_checks(tests, pages, rejected):
    matrix.require(set(pages) == set(PAGES) and rejected == dict(account=403, snapshot=409, history=[503]*3),
                   "workspace export and rejection checks required")
    matrix.require(all(set(names) <= set(tests) for names in PROGRAM_TESTS.values()), "missing program checks")
    return {key:list(names) for key,names in PROGRAM_TESTS.items()}


def verify_steps(records):
    """Validate bounded, public-facing fields. This never promotes business status."""
    matrix.require(type(records) is dict and records.keys() == OBSERVED_KEYS, "wrong observation set")
    for steps in records.values():
        matrix.require(type(steps) is list and 3 <= len(steps) <= 80, "invalid observation count")
        for step in steps:
            matrix.require(type(step) is dict and step.keys() == {"label", "value", "proof"},
                           "unexpected observation field")
            for value in step.values():
                matrix.require(type(value) is str and value.strip() and len(value) <= 180
                               and value.isprintable() and not any(marker in value.lower()
                                   for marker in ("/users/", "/volumes/", "bearer ", "password=", "api_key=",
                                                  "sessionid=", "sk-live-", "-----begin private")),
                               "invalid observation text")


def _drift(features, last):
    pins = last["source"] | last["regression_source"]
    paths = {key: {v for v in f["implementation"].values()
                   if isinstance(v, str) and v.startswith(("05_数据与运行支撑/", "tools/"))}
             for key, f in features.items()}
    # Track new entry points outside the original implementation mapping.
    for relative, keys in (
        ("domains/control/proofs.py", ("D00-05", "D00-07", "D00-10")),
        ("tests/test_control_proofs_audit.py", ("D00-05", "D00-07", "D00-10")),
        ("domains/control/job_review.py", ("D00-01", "D00-02", "D00-03")),
        ("tests/test_control_job_review.py", ("D00-01", "D00-02", "D00-03")),
        ("domains/acceptance/business_review.py", ("D00-09", "D00-12")),
        ("tests/test_acceptance_business_review.py", ("D00-09", "D00-12")),
        ("tests/test_control_proofs.py", ("D00-05", "D00-07", "D00-10")),
        ("launch.py", ("D00-09",)),
        ("tests/test_portal_diagnostic.py", ("D00-09",)),
        ("tests/test_portal_desk.py", ("D00-09",)),
        ("domains/portal/quality.py", ("D09-11",)),
        ("tests/test_portal_quality.py", ("D09-11",)),
        ("domains/control/readiness.py", ("D00-05", "D00-07", "D00-10")),
        ("tests/test_control_readiness.py", ("D00-05", "D00-07", "D00-10")),
        ("domains/portal/catalogue.py", ("F03-01",)),
        ("tests/test_portal_catalogue.py", ("F03-01",)),
        ("domains/acceptance/delivery.py", ("D00-09",)),
        ("tests/test_delivery_matrix.py", ("D00-09",)),
    ):
        name = str((PORTAL / relative).relative_to(PROJECT))
        if name in pins or (PROJECT / name).exists():
            for key in keys:
                paths[key].add(name)
    for module, keys in COLLECTORS.items():
        path = PORTAL / "tests" / ("test_portal_desk_" + module + ".py")
        if path.exists():
            for key in keys:
                if key in paths:
                    paths[key].add(str(path.relative_to(PROJECT)))
    for folder in (PORTAL / "apps/web", PORTAL / "apps/web/research", PORTAL / "domains/portal"):
        prefix = str(folder.relative_to(PROJECT))
        paths["D00-09"].update(p for p in pins if str(Path(p).parent) == prefix)
        if folder.is_dir() and folder.resolve() == folder:
            for path in folder.iterdir():
                if path.suffix in {".py", ".html", ".css", ".js", ".cjs", ".fragment"}:
                    paths["D00-09"].add(str(path.relative_to(PROJECT)))
        else:
            paths["D00-09"].add(prefix)
    changes, observed = {}, {}
    for name in set().union(*paths.values()):
        try:
            observed[name] = _digest(PROJECT / name)
            if name not in pins:
                changes[name] = "uncovered"
            elif observed[name] != pins[name]:
                changes[name] = "changed"
        except (OSError, RuntimeError, ValueError):
            changes[name] = "unavailable"
    drift = {key: dict(Counter(changes[name] for name in files if name in changes))
             for key, files in paths.items()}
    return drift, paths, observed


def _rechecks(hooks, result, paths, observed):
    """Host-only hooks return (receipt basename, independently pinned SHA-256).

    A delivery-recheck-v1 receipt binds checklist_sha256, stage_sha256, completed
    (offset ISO), files (project-relative name -> tested SHA-256), and items
    (feature id -> testDesign with a boolean passed on each case). This may
    revalidate mapped logic and isolation, never UI, real use or formal approval.
    """
    rows = {r["id"]: r for r in result["items"]}
    latest = {}
    for hook in hooks:
        try:
            name, pin = hook()
            receipt = _receipt(name, pin)
            at = datetime.fromisoformat(receipt["completed"])
            matrix.require(receipt["schema"] == "delivery-recheck-v1"
                           and receipt["stage_sha256"] == result["stage_sha256"]
                           and receipt["checklist_sha256"] == result["checklist_sha256"]
                           and datetime.fromisoformat(result["as_of"]) < at <= datetime.now(timezone.utc)
                           and receipt["items"] and receipt["items"].keys() <= rows.keys(), "wrong basis")
            replay = receipt.get("observations")
            if replay is not None:
                verify_steps(replay)
                matrix.require(replay.keys() <= receipt["items"].keys(), "missing feature")
            controls = receipt.get("program_checks")
            if controls is not None:
                matrix.require(replay and controls == {k:list(t) for k,t in PROGRAM_TESTS.items()},
                               "incomplete program evidence")
            outcomes = {}
            for key, cases in receipt["items"].items():
                wanted = rows[key]["testDesign"]
                valid = (len(cases) == len(wanted) and all(
                    type(case["passed"]) is bool and case == design | {"passed": case["passed"]}
                    for case, design in zip(cases, wanted))
                    and all(observed.get(p) and receipt["files"].get(p) == observed[p] for p in paths[key]))
                outcomes[key] = valid and all(case["passed"] for case in cases)
                if not valid:
                    result["issues"].append("RECHECK_MISMATCH:" + key)
            # A cross-module observation is valid only with an intact dependency set.
            linked = replay if replay and all(outcomes.values()) and outcomes.keys() == rows.keys() else {}
            for key, passed in outcomes.items():
                previous = latest.get(key)
                if previous is None or at > previous[0] or (at == previous[0] and not passed):
                    latest[key] = at, passed, pin, linked.get(key), (controls or {}).get(key)
        except Exception:
            # Third-party host adapters may include private paths or account data in errors.
            result["issues"].append("RECHECK_UNVERIFIED")
    for key, (at, passed, pin, steps, checks) in latest.items():
        row = rows[key]
        row["recheck_receipt"] = dict(completed=at.isoformat(), sha256=pin, passed=passed)
        if steps and passed:
            row["observations"] = steps
        row["states"]["independent"] = "passed" if passed else "recheck"
        if checks and steps and passed:
            row["program_evidence"] = dict(scope="isolated_program", tests=checks, receipt=pin)
        if key not in FOLLOW_UP or "program_evidence" in row:
            row["states"]["program"] = row["states"]["independent"]
            row["next_step"] = "核对主界面操作及异常反馈" if passed else "复核变更和失败案例"


def _browser(hook, result, paths, observed):
    """Independent UI attestations are bounded to the exact interface, action and outcome."""
    try:
        name, pin = hook()
        evidence = _receipt(name, pin)
        rows = {r["id"]: r for r in result["items"]}
        matrix.require(evidence["schema"] == "portal-browser-v1"
                       and evidence["checklist"] == result["checklist_sha256"]
                       and datetime.fromisoformat(result["as_of"]) <= datetime.fromisoformat(evidence["at"])
                       <= datetime.now(timezone.utc) and evidence["actions"], "wrong UI receipt")
        checked = set()
        for key, op in evidence["actions"].items():
            row = rows[key]
            files = paths[key] | paths["D00-09"]
            matrix.require(op["page"] == row["page"] and op["criterion"] == row["criterion"]
                           and op["scope"] == "isolated_ui" and op["verified"] is True
                           and all(type(op[k]) is str and op[k].strip() for k in ("action","observed","boundary"))
                           and all(observed.get(p) and evidence["files"].get(p) == observed[p]
                                   for p in files), "UI proof mismatch")
            checked.add(key)
        for key in checked:
            rows[key]["states"]["ui"] = "passed"
            rows[key]["ui_receipt"] = pin
            if rows[key]["states"]["program"] == "passed":
                rows[key]["next_step"] = rows[key]["formal_condition"]
    except Exception:
        result["issues"].append("BROWSER_UNVERIFIED")


def _totals(rows):
    total = len(rows)
    counts = {k: sum(row["states"][k] == "passed" for row in rows) for k in DIMENSIONS}
    return dict(total=total, counts=counts,
                percent={k: round(n * 100 / total, 2) if total else None for k, n in counts.items()},
                original_isolated=sum(r["original_isolated"] for r in rows),
                recheck=sum(r["states"]["independent"] == "recheck" for r in rows))


def summary(*, evidence=BASELINE, hooks=(), browser=None, state=None):
    """Build a fresh snapshot. Only reviewed source pins are inputs, never status overrides."""
    result = dict(schema="delivery-v1", status="unavailable", total=148, dimensions=dict(DIMENSIONS),
                  counts=dict.fromkeys(DIMENSIONS, 0), percent=dict.fromkeys(DIMENSIONS, 0),
                  recheck=None, original_isolated=None, regression_tests=None,
                  items=[], pages={}, issues=[], business_counts={}, as_of=None, isolated_at=None)
    try:
        features = _design(evidence.mapping_sha256)
    except INVALID:
        result["issues"].append("DESIGN_UNVERIFIED")
        return result

    last, table, drift = None, None, None
    try:
        guard.require_external_output(SUPPORT)
        last, pin = _isolation(features)
        result["isolated_at"] = last["completed"]
        result["regression_tests"] = last["tests"]
    except INVALID:
        result["issues"].append("ISOLATION_UNVERIFIED")
    if last:
        try:
            drift, paths, observed = _drift(features, last)
        except INVALID:
            result["issues"].append("SOURCES_UNVERIFIED")
        try:
            table = _business(evidence, features, last, pin)
            result.update(as_of=table["at"], business_counts=table["counts"],
                          checklist_sha256=evidence.checklist_sha256, stage_sha256=pin)
        except INVALID:
            result["issues"].append("CHECKLIST_UNVERIFIED")

    for key, f in features.items():
        row = table["items"][key] if table else {}
        changes = drift[key] if drift is not None else {}
        states = dict.fromkeys(DIMENSIONS, "unverified")
        states["design"] = "passed"
        if drift is not None:
            states["independent"] = "recheck" if changes else "passed"
            states["program"] = "partial" if key in FOLLOW_UP else states["independent"]
        status = row.get("status", "未核实")
        if status == "本次范围通过":
            status = "仅管理行为通过"
        result["items"].append(dict(
            id=key, name=f["name"], page=_page(key), module=f["module"], states=states,
            input=f["input"], case=f["case"], handoff=f["handoff"], testDesign=f["testDesign"],
            original_isolated=bool(last), changes=changes, business_status=status,
            engineering_deps=f["deps"], formal_dependencies=row.get("formal_dependencies"),
            gaps=row.get("upstream_gaps", []), criterion=f["testDesign"][2]["expected"],
            formal_condition=CONDITIONS.get(row.get("status"), "先核对验收清单"),
            next_step=FOLLOW_UP.get(key) or ("复验变更涉及的程序与案例" if changes else "核对主界面操作及异常反馈")))
    items = result["items"]
    if hooks and table and drift:
        _rechecks(hooks, result, paths, observed)
    if browser and table and drift:
        _browser(browser, result, paths, observed)
    if state is not None:
        from . import business_review
        business_review.project(result, state)
    result.update(_totals(items), status="partial" if result["issues"] else "ok")
    for page, title in zip(PAGES, TITLES, strict=True):
        rows = [r for r in items if r["page"] == page]
        result["pages"][page] = dict(title=title, ids=[r["id"] for r in rows], **_totals(rows))
    return result
