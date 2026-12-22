"""Current Portal, frozen 2201 tests and 444 prescribed cases. Default: read-only preflight."""
import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0,str(Path(__file__).resolve().parent))
import 独立复验 as old
from domains.acceptance import matrix as mapping

ROOT = old.PROJECT
APP = old.PORTAL.relative_to(ROOT)
HERE = Path(__file__).resolve()
BASE = Path(old.__file__).resolve()
check, sha, digest = old.check, old.sha, old._digest
STAGE_PIN = "25a94d79007109a41e45ec47e529cddfb4ff5c05b74366163047b08a772496c3"
GUIDE_PIN = "c6fc99326ee861b4e1ce0a7dffff750c162822e57e5d2035b24d4eb7e119eae6"
CHANGES = {str(APP / name) for name in ("serve.py", "apps/web/app.js", "apps/web/workspace.js",
                                        "apps/web/index.html")}
MODULES = ("portal/desk", "portal/diagnostic", "portal/catalogue", "portal/quality", "control/proofs", "acceptance/delivery",
           "control/readiness", "control/job_review", "acceptance/business_review")


def new_sources():
    paths = [old.PORTAL / "domains" / (name + ".py") for name in MODULES]
    paths.extend([old.PORTAL / "launch.py", ROOT / "打开澜川研究台.command",
                  old.PORTAL / "tests/test_delivery_matrix.py"])
    web = old.PORTAL / "apps/web/research"
    check(web.resolve() == web and web.is_dir(), "Missing or redirected research directory")
    for path in web.rglob("*"):
        if "__pycache__" in path.parts or path.name == ".DS_Store":
            continue
        check(not path.is_symlink(), f"Redirected input: {path}")
        if path.is_dir():
            continue
        check(path.suffix in {".py", ".js", ".cjs", ".css", ".fragment", ".html"}, f"Unexpected asset: {path}")
        paths.append(path)
    tests = old.PORTAL / "tests"
    for name in (*MODULES, "portal/delivery", "portal/readiness"):
        paths.extend(tests.glob("test_" + name.replace("/", "_") + "*.py"))
    pins = {}
    for path in sorted(paths):
        check(path.resolve() == path and path.is_file(), f"Missing or redirected addition: {path}")
        pins[str(path.relative_to(ROOT))] = sha(path)
    return pins


def historical_matrix():
    # Recheck each historical binding against its historical digest. The live tree
    # is checked separately below, including all unchanged source and test files.
    guide = mapping.GUIDE
    pins = {}

    def read(path, expected=None):
        path = Path(path)
        check(path.is_absolute() and path.resolve() == path and
              (path.is_relative_to(ROOT) or path.is_relative_to(old.OUTPUT.parent)), f"Invalid path: {path}")
        data = path.read_bytes()
        pin = hashlib.sha256(data).hexdigest()
        check(pins.setdefault(str(path), pin) == pin and (expected is None or pin == expected),
              f"Evidence drift: {path}")
        return data

    listing = json.loads(read(guide / "文件清单.json", GUIDE_PIN))
    check(len({e["file"] for e in listing}) == len(listing) == 13, "Guide set changed")
    for entry in listing:
        check(len(read(guide / entry["file"], entry["sha256"])) == entry["bytes"], "Guide size changed")
    spec = json.loads(read(guide / "功能实施与验收映射.json"))
    features = mapping._indices(spec, json.loads(read(guide / spec["source"], spec["source_sha256"])))
    stages, traces, current, latest = {}, [], {}, set()
    for code, number in mapping.STAGES.items():
        path = old.OUTPUT.parent / f"第{number}阶段独立验收/验收结果.json"
        stage = json.loads(read(path, STAGE_PIN if code == "08" else None))
        latest = mapping._run(stage, latest)
        ids = {k for k, f in features.items() if f["owner"].startswith(code + "/")}
        check(set(stage["checks"]) == ids, "Stage features: " + code)
        if traces:
            prev = traces[-1]
            check(stage["previous_receipt"] == prev["path"] and
                  stage.get("previous_sha256", prev["sha256"]) == prev["sha256"], "Stage chain: " + code)
        if "log" in stage:
            read(stage["log"], stage["log_sha256"])
        stages[code] = stage
        current.update(stage["source"])
        traces.append(dict(path=str(path), sha256=pins[str(path)], tested_at=stage["completed"],
                           count=len(ids), regression=len(latest)))
    stage = stages["08"]
    mapping._bindings(features, traces[-1], stage, json.loads(read(stage["log"], stage["log_sha256"])))
    frozen = stage["isolated_full"]
    prior = old.read(Path(frozen["path"]), frozen["sha256"])
    check(prior["technical"] is True and prior["source_verified"] is True and
          len(latest) == frozen["count"] == 2201 and sorted(latest) == prior["success"], "Frozen regression drift")
    historical = dict(prior["files"])
    for source in (current, stage["regression_source"]):
        for name, pin in source.items():
            check(historical.setdefault(name, pin) == pin, "Conflicting original pins: " + name)
    check(historical[str(BASE.relative_to(ROOT))] == sha(BASE), "Frozen verifier changed")
    cases, technical, bodies = {}, {}, {}
    for key, feature in features.items():
        code = feature["owner"].split("/")[0]
        impl, receipt = feature["implementation"], stages[code]
        check(impl["receipt"] == str(old.OUTPUT.parent / f"第{mapping.STAGES[code]}阶段独立验收/验收结果.json")
              and pins[impl["receipt"]] == impl["receiptSha256"], "Receipt binding: " + key)
        for ref in feature["ref"]:
            name = ref["source"]
            check(historical.setdefault(name, ref["sha256"]) == ref["sha256"], "Reference drift: " + name)
        for field, pin in (("source", "sha256"), ("testFile", "testSha256")):
            check(current[impl[field]] == impl[pin], "Implementation drift: " + key)
        test = ROOT / impl["testFile"]
        if test not in bodies:
            bodies[test] = mapping.assertion_lines(read(test, impl["testSha256"]))
        names = receipt["checks"][key]
        check([c["name"] for c in feature["testDesign"]] == names, "Case list: " + key)
        for case in feature["testDesign"]:
            name = case["name"]
            if "expected" in receipt:
                check(case in receipt["expected"][key], "Expected case changed: " + name)
            if "cases" in receipt:
                check(any(c["expected"] == case["expected"] and c["test"].endswith("." + name)
                          for c in receipt["cases"][key]), "Expected result changed: " + name)
            result = mapping.case_result(name, case["expected"], receipt["success"], latest, test.stem, bodies[test])
            cases[name] = dict(result, feature=key, source=impl["source"], test_file=str(test),
                               input_digest=digest([impl["sha256"], impl["testSha256"], case]))
        technical[key] = dict(cases=names, dependencies=feature["deps"])
    for path, pin in pins.items():
        check(sha(Path(path)) == pin, "Historical input changed during check: " + path)
    return dict(features=technical, cases=cases, stages=traces, pins=pins), historical, prior


def preflight():
    matrix, historical, prior = historical_matrix()
    request = old.replay_request(matrix, "frozen")
    check(set(request["cases"]) <= set(prior["success"]), "Mapped test not in original suite")
    rows, counts = old.catalog(matrix)
    files = dict(prior["files"])
    files[str(old.CHART)] = historical[str(old.CHART)]
    check(str(old.CHECK) in files and CHANGES <= files.keys(), "Incomplete original inputs")
    changed = {}
    for name, pin in historical.items():
        path = ROOT / name
        check(not Path(name).is_absolute() and ".." not in Path(name).parts and path.is_file() and
              (path.resolve() == path or (name in files and path.resolve().is_relative_to(old.guard.ROOT))),
              "Unexpected input: " + name)
        if name in files and name in rows:
            check(rows[name]["处置分组"] == "核心" and rows[name]["SHA256"] == pin, "Catalog drift: " + name)
        actual = sha(path)
        if actual != pin:
            check(name in CHANGES, "Unapproved source drift: " + name)
            changed[name] = dict(frozen=pin, current=actual)
            files[name] = actual
    added = new_sources()
    check(not historical.keys() & added.keys(), "Addition conflicts with frozen files")
    files.update(added)
    from 工作台回读 import Assets
    assets = Assets()
    web = APP / "apps/web"
    assets.feed((ROOT / web / "index.html").read_text())
    assets.close()
    for asset in assets.files:
        check(str(web / asset) in files, "Portal asset missing from isolated inputs: " + asset)
    for case in request["cases"].values():
        for field in ("source", "test_file"):
            name = case[field]
            check(files[name] == historical[name], "Prescribed test binding changed: " + name)
    interpreter = Path(prior["interpreter"])
    check((ROOT / interpreter).resolve() == Path(sys.executable).resolve(), "Python binary differs")
    modules = {name.split(".")[0] for name in prior["success"]}
    discovered = {Path(k).stem for k in prior["files"]
                  if Path(k).parent == APP / "tests" and Path(k).match("test*.py")}
    check(discovered == modules, "Frozen test modules changed")
    check(all(sha(ROOT / k) == pin for k, pin in files.items()) and new_sources() == added,
          "Portal inputs changed during preflight")
    version = dict(tool=sha(HERE), original_tool=sha(BASE), stage=matrix["stages"][-1],
                   guide=GUIDE_PIN, tests=digest(prior["success"]), mapping=digest(request),
                   frozen_files=digest(historical), files=files, changed=changed, added=added)
    return matrix, prior, version, counts


EXTRA = r"""
import unittest,json,sys,pathlib,subprocess,re
app = pathlib.Path.cwd()
extra = app.parents[1] / '专项' / app.relative_to(app.parents[1]) / 'tests'
sys.path[:0] = [str(app), str(extra), str(app/'tests')]
names = sorted(p.stem for p in extra.glob("test*.py"))
assert set(names) >= {'test_control_readiness','test_control_proofs','test_portal_desk','test_delivery_matrix',
                      'test_portal_catalogue','test_portal_quality','test_acceptance_business_review',
                      'test_control_proofs_audit','test_control_job_review'},names
names = [name for name in names if name not in ('test_portal_quality','test_portal_catalogue')]
watch = unittest.defaultTestLoader.loadTestsFromName('check_research_watch_v3')
count = watch.countTestCases()
suite = unittest.TestSuite([watch] + [unittest.defaultTestLoader.loadTestsFromName(name) for name in names])
def ids(s):
    for t in s:
        if isinstance(t,unittest.TestSuite):
            yield from ids(t)
        else:
            yield t.id()
tests = list(ids(suite))
result=unittest.TextTestRunner(verbosity=0).run(suite)
assert result.wasSuccessful() and result.testsRun==len(tests) and not result.skipped and not result.expectedFailures
scripts=sorted((app/'apps/web/research').glob('*.test.cjs'))
assert len(scripts)>=7
node=subprocess.run(['node','--test','--test-reporter=tap',*scripts],capture_output=True,text=True,timeout=60)
if node.returncode:
    print(node.stdout,node.stderr,file=sys.stderr)
    raise RuntimeError('Node test failed')
metrics=dict(re.findall(r'^# (tests|pass|fail|skipped|cancelled|todo) ([0-9]+)$',node.stdout,re.M))
assert int(metrics['tests'])==int(metrics['pass'])>0 and all(metrics[k]=='0' for k in ('fail','skipped','cancelled','todo'))
from domains.acceptance.delivery import COLLECTORS, verify_steps
import importlib
observations={}
for module,keys in COLLECTORS.items():
    name='test_portal_desk_'+module
    assert name in names and any(t.startswith(name+'.') for t in tests)
    package=importlib.import_module(name)
    assert pathlib.Path(package.__file__).resolve() == extra/(name+'.py')
    steps=package.collect()
    assert set(steps)==set(keys) and not observations.keys() & steps.keys()
    observations.update(steps)
verify_steps(observations)
print(json.dumps(dict(tests=len(tests),watch=count,success=tests,node=metrics,
                      scripts=[p.name for p in scripts],observations=observations)))
"""


def execute(tree, evidence, baseline, prior, version, counts):
    stage, files = version["stage"], version["files"]
    expected, interpreter = prior["success"], Path(prior["interpreter"])
    evidence.update(copy_status=counts, sandbox=old.restrictions(), before=old.release_status())
    # Keep new standalone tests outside unittest discovery, but hash and copy them too.
    copies = {}
    for name, pin in files.items():
        standalone = name in version["added"] and Path(name).parent == APP / "tests"
        dest = tree / "专项" / name if standalone else tree / name
        old.copy_checked(ROOT / name, dest, pin)
        copies[name] = dest
    evidence["standalone"] = [k for k, path in copies.items() if path != tree / k]
    evidence["runtime"] = old.prepare_runtime(tree, interpreter)
    work = tree / APP
    env = old.guard.calculation_environment(old.TEMP)

    def child(name, *args, python=sys.executable, timeout=150, stdin=None):
        cmd = ["/usr/bin/sandbox-exec", "-p", evidence["sandbox"], str(python), "-I", "-B", *args]
        proc = subprocess.run(cmd, cwd=work, capture_output=True, text=True, timeout=timeout, env=env, input=stdin)
        if proc.returncode:
            evidence["failure"] = dict(step=name, code=proc.returncode, stdout=proc.stdout, stderr=proc.stderr)
            raise RuntimeError(f"{name}: {proc.stderr[-800:]}")
        evidence[name] = json.loads(proc.stdout)
        return evidence[name]

    files_to_deny = [ROOT / "README.md", Path(stage["path"])]
    check(all(p.is_file() and p.stat().st_size > 0 for p in files_to_deny), "Missing isolation control")
    child("denials", "-c", old.PROBE, *map(str, files_to_deny))
    lib = child("duckdb", "-c", "import json,duckdb,_duckdb;print(json.dumps([duckdb.__version__,"
                "duckdb.__file__,_duckdb.__file__]))", python=tree / interpreter)
    check(all(Path(p).resolve().is_relative_to(tree) for p in lib[1:]), "External DuckDB")
    check(sha(Path(lib[2])) == evidence["runtime"]["library"]["_duckdb.abi3.so"], "Unexpected shared library")
    # These two test modules intentionally verify the pinned real metadata.
    # Run from the copied code before the sealed suite. Do not change the sealed suite's access.
    metadata = """
import pathlib,sys,unittest,json
app=pathlib.Path.cwd()
extra=app.parents[1]/'专项'/app.relative_to(app.parents[1])/'tests'
sys.path[:0]=[str(app),str(extra)]
allowed={'test_portal_quality','test_portal_catalogue'}
suite=unittest.defaultTestLoader.loadTestsFromNames(sorted(allowed))
names=[t.id() for group in suite for case in group for t in case]
result=unittest.TextTestRunner(verbosity=0).run(suite)
assert result.wasSuccessful() and len(names)==result.testsRun==8 and not result.skipped
print(json.dumps(dict(tests=result.testsRun,success=names)))
"""
    real = subprocess.run([sys.executable, "-IB", "-c", metadata], cwd=work, capture_output=True,
                          env=env, text=True, timeout=90)
    check(real.returncode==0, "Read-only source verification: "+real.stderr[-1000:])
    evidence["metadata"]=json.loads(real.stdout)
    extensions = child("extensions", "-c", EXTRA)
    check(extensions["success"] and extensions["watch"] == 27, "Standalone regression failed")
    print("Supplemental tests:", extensions["tests"], "Node:", extensions["node"], flush=True)
    portal = child("portal", str(tree / old.CHECK), timeout=300)
    check(len(portal["pages"]) == 15 and portal["read_only"], "Incomplete Portal check")
    print("Portal verified. Starting isolated tests.", flush=True)
    result = child("suite", "-c", old.SUITE, timeout=1200)
    check(result["passed"] and not result["skipped"] and result["tests"] == len(expected)
          and result["success"] == expected, "Test list mismatch")
    old.verify_calls(result)
    check(all(result["children"].get(k) for k in ("node", "python", "diskutil")), "Missing child process")
    check(set(result["executed"]) <= files.keys(), "Executed an unregistered Python file")
    for name in ("history", "performance"):
        source = f"05_数据与运行支撑/项目地图/V1.2并行分派/portal/{name}.py"
        check(result["imports"].get(name) == source and source in result["executed"], f"Wrong {name} module")
    check(result["imports"].get("datetime") == "stdlib/datetime.py", "Unexpected datetime module")
    run = digest([stage, evidence["version"], evidence["started"], result["success"]])
    started = old.now()
    packets = child("packets", "-c", old.REPLAY, timeout=420, stdin=json.dumps(old.replay_request(baseline, run)))
    end = old.now()
    evidence["intake"] = dict(run=run, started=started, as_of=end)
    summary = old.receive_technical(packets, matrix=baseline, files=files, successes=result["success"],
                                    **evidence["intake"])
    evidence["technical"] = summary
    check(summary["status"] == "isolated_pass" and not summary["duplicates"], "Incomplete technical intake")
    check(all(sha(copies[k]) == v == sha(ROOT / k) for k, v in files.items()), "Input drift")
    check(preflight() == (baseline, prior, version, counts), "Baseline or current Portal changed")
    evidence["after"] = old.release_status()
    check(evidence["before"] == evidence["after"], "Release changed during replay")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--preflight", action="store_true", help="verify inputs only (default)")
    modes.add_argument("--run", action="store_true", help="run full isolated regression and write a new receipt")
    parser.add_argument("--expect", help="require the version digest printed by preflight")
    args = parser.parse_args()
    old.guard.require_external_output(old.TEMP, old.OUTPUT)
    check(Path(os.environ.get("TMPDIR", "")).resolve() == old.TEMP and sys.dont_write_bytecode,
          "Use tools/quant_results_volume.py and python3 -B")
    report = dict(started=old.now(), passed=False, business="unverified", execution_eligible=False,
                  scope="主台新版本隔离复验。冻结用例及新增专项。浏览器、真实研究和正式业务分开核验。")
    target = old.OUTPUT / (datetime.now().strftime("%Y%m%d_%H%M%S_%f") + "_主台新版本隔离复验.json")
    try:
        matrix, prior, version, counts = preflight()
        report.update(version=digest(version), **version)
        print(json.dumps(dict(version=report["version"], files=len(version["files"]),
                              changed=version["changed"], added=version["added"],
                              tests=len(prior["success"]), cases=len(matrix["cases"]),
                              features=len(matrix["features"])), ensure_ascii=False), flush=True)
        check(args.expect is None or report["version"] == args.expect, "Unexpected Portal version")
        if not args.run:
            print("Preflight only. No tests executed.")
            return
        with tempfile.TemporaryDirectory(dir=old.TEMP, prefix="portal-recheck-") as folder:
            execute(Path(folder), report, matrix, prior, version, counts)
        check(not Path(folder).exists(), "Temporary directory not removed")
        report["passed"] = True
    except Exception as error:
        report["error"] = str(error)
        raise
    finally:
        if args.run:
            old.guard.require_external_output(target)
            report["ended"] = old.now()
            with target.open("x") as stream:
                json.dump(report, stream, ensure_ascii=False, indent=2)
            check(json.loads(target.read_bytes()) == report, "Receipt readback failed")
            print(target, sha(target), report["passed"])


if __name__ == "__main__":
    main()
