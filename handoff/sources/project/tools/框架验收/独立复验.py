"""Recheck the accepted tree on T7 without opening the original project during tests."""
import base64
import csv
from collections import Counter
from graphlib import TopologicalSorter
import io
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


PROJECT = Path(__file__).resolve().parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
sys.path.insert(0, str(PORTAL))
from domains.acceptance.acceptance import _digest, _fields, _index, _require, _time
from domains.acceptance.matrix import read_matrix, verify_calls
from domains.control.storage import guard
from domains.data_support.releases import release_status

TEMP = guard.ROOT / ".临时计算"
OUTPUT = guard.ROOT / "05_数据与运行支撑/第八阶段独立验收"
CHECK = Path(__file__).with_name("工作台回读.py").relative_to(PROJECT)
CHART = PORTAL.relative_to(PROJECT) / "apps/web/vendor/echarts-6.1.0/echarts.common.min.js"
RECORD_SHA = "c7c0d62aa946c2d10a0cd45c84bf998728932ac740445ef6dee70e90ce69e612"


def check(ok, why):
    if not ok:
        raise RuntimeError(why)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def now():
    return datetime.now(timezone.utc).isoformat()


def read(path, expected):
    check(path.resolve() == path and path.is_relative_to(OUTPUT), "Invalid evidence path")
    data = path.read_bytes()
    check(hashlib.sha256(data).hexdigest() == expected, f"Changed evidence: {path.name}")
    return json.loads(data)


def copy_status(rows):
    """Check catalog labels without opening obsolete files during the isolated run."""
    counts = Counter(r["SHA256"] for r in rows)
    core = {r["SHA256"] for r in rows if r["处置分组"] == "核心"}
    identities = {(r["根目录"], r["相对路径"]) for r in rows}
    check(len(identities) == len(rows), "Duplicate catalog path")
    summary = Counter()
    for row in rows:
        digest, kind = row["SHA256"], row["静态分类"]
        if kind == "同正式候选逐字相同":
            check(digest in core, "Stale core copy label: " + row["相对路径"])
        if row["处置分组"] != "比对":
            continue
        if digest in core:
            expected, status = "同正式候选逐字相同", "与核心文件相同，待核对实际用途"
        elif counts[digest] > 1:
            expected, status = "其他程序同内容", "仅与非核心文件相同，待核对实际用途"
        else:
            expected, status = "独有版本待核", "清单内无相同副本，保留核查"
        check(kind in (expected, "嵌套副本") and row["处置状态"] == status,
              "Stale comparison: " + row["相对路径"])
        summary[expected] += 1
    return dict(summary)


def catalog(matrix):
    path = PORTAL.parent / "项目地图/2026-12-05/制作规格/程序与配置处置清单.tsv"
    raw = path.read_bytes()
    check(hashlib.sha256(raw).hexdigest() == matrix["pins"][str(path)], "Catalog changed")
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), delimiter="\t"))
    summary = copy_status(rows)
    return {r["相对路径"]: r for r in rows if r["根目录"] == "项目"}, summary


def inputs(summary=None):
    matrix = read_matrix()
    stage = matrix["stages"][-1]
    receipt = read(Path(stage["path"]), stage["sha256"])
    past = receipt["isolated_full"]
    prior = read(Path(past["path"]), past["sha256"])
    expected = sorted(receipt["success"])
    check(len(expected) == matrix["regression"] and expected == prior["success"], "Test manifest changed")
    files = dict(prior["files"])
    files[str(CHART)] = receipt["regression_source"][str(CHART)]
    files[str(CHECK)] = sha(PROJECT / CHECK)
    rows, counts = catalog(matrix)
    if summary is not None:
        summary.update(counts)
    for name, pin in files.items():
        source = PROJECT / name
        check(not Path(name).is_absolute() and ".." not in Path(name).parts, "Non-local input")
        if name in rows:
            check(rows[name]["处置分组"] == "核心" and rows[name]["SHA256"] == pin, "Non-core file: " + name)
        check(sha(source) == pin, "Input changed: " + name)
    return stage, files, expected, Path(prior["interpreter"])


def copy_checked(source, target, pin):
    check(source.is_file() and any(source.resolve().is_relative_to(root) for root in (PROJECT, guard.ROOT)),
          'Unexpected input')
    check(target.is_relative_to(TEMP) and target.resolve() == target, "Unexpected destination")
    target.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as inp, target.open("xb") as out:
        shutil.copyfileobj(inp, out)
    check(sha(target) == pin == sha(source), f"Copy mismatch: {target.name}")


def prepare_runtime(tree, interpreter):
    # Preserve the test's relative executable name. Bring only the installed library,
    # no data, site hooks, bytecode or additional virtual environment packages.
    check(not interpreter.is_absolute() and ".." not in interpreter.parts, "Invalid interpreter")
    python = PROJECT / interpreter
    check(python.resolve() == Path(sys.executable).resolve(), "Python binary differs")
    env = python.parents[1]
    lib = env / "lib/python3.12/site-packages"
    record, = lib.glob("duckdb-*.dist-info/RECORD")
    check(sha(record) == RECORD_SHA, "DuckDB installation changed, verify the new release first")
    files = {}
    with record.open() as entries:
        for name, checksum, size in csv.reader(entries):
            if not (name == "_duckdb.abi3.so" or name.startswith("duckdb/") and name.endswith(".py")
                    or name in {record.parent.name + "/" + f for f in ("METADATA", "WHEEL", "top_level.txt")}):
                continue
            src = lib / name
            check(src.resolve() == src and src.stat().st_size == int(size), "Unexpected package file")
            digest = sha(src)
            check(checksum == "sha256=" + base64.urlsafe_b64encode(bytes.fromhex(digest)).decode().rstrip("="),
                  "DuckDB wheel digest mismatch")
            copy_checked(src, tree / src.relative_to(PROJECT), digest)
            files[name] = digest
    cfg = env / "pyvenv.cfg"
    check("include-system-site-packages = false" in cfg.read_text(), "Non-isolated package path")
    dest = tree / interpreter
    dest.parent.mkdir(parents=True)
    copy_checked(cfg, dest.parents[1] / cfg.name, sha(cfg))
    dest.symlink_to(python.resolve())
    return dict(binary=str(python.resolve()), config=sha(cfg), library=files, record=sha(record))


def restrictions():
    for path in (PROJECT, TEMP):
        check(not any(c in str(path) for c in '"\\\n'), "Unexpected path character")
    return (f'(version 1)(allow default)(deny file-read-data file-write-data (subpath "{PROJECT}") '
            f'(require-all (subpath "{guard.ROOT}") (require-not (literal "{guard.ROOT}")) '
            f'(require-not (subpath "{TEMP}"))))')


# Validate inheritance first. A missing file or unsuccessful command is not proof of denial.
PROBE = """
import json, subprocess, sys
for path in sys.argv[1:]:
    try:
        with open(path, 'rb') as f: f.read(1)
    except PermissionError:
        pass
    else:
        raise RuntimeError('Original data still readable')
    for cmd in (['/bin/cat'], ['node', '-e', 'require("node:fs").readFileSync(process.argv[1])']):
        r = subprocess.run(cmd + [path], capture_output=True, timeout=10)
        if not r.returncode or not any(s in r.stderr for s in (b'EPERM', b'Operation not permitted', b'Permission denied')):
            raise RuntimeError('Child process is not isolated')
print(json.dumps({'python':2, 'node':2, 'cat':2}))
"""

SUITE = """
from collections import Counter
import json, pathlib, sys, unittest
p = pathlib.Path.cwd()
tree = p.parents[1]
sys.path[:0] = [str(p), str(p / 'tests')]
children = Counter()
code = set()
def observe(event, args):
    if event == 'subprocess.Popen':
        children[pathlib.Path(args[0]).name] += 1
    elif event == 'exec':
        filename = args[0].co_filename
        if filename.endswith('.py') and filename.startswith(str(tree) + '/'):
            code.add(str(pathlib.Path(filename).relative_to(tree)))
sys.addaudithook(observe)
names = sorted(f.stem for f in (p / 'tests').glob('test*.py'))
tests = unittest.defaultTestLoader.loadTestsFromNames(names)
success = []
from domains.acceptance.matrix import transfer_targets
targets = transfer_targets()
observed = {}
class Run(unittest.TextTestResult):
    def startTest(self, test):
        super().startTest(test)
        if test.id() in targets:
            module, name = targets[test.id()].rsplit('.', 1)
            target = getattr(sys.modules[module], name)
            expected_path = p / (module.replace('.', '/') + '.py')
            if pathlib.Path(target.__code__.co_filename).resolve() != expected_path:
                raise RuntimeError("Wrong transfer origin: " + test.id())
            def observe_call(frame, event, arg):
                if event == 'call' and frame.f_code is target.__code__:
                    observed[test.id()] = targets[test.id()]
            self.previous = sys.getprofile()
            sys.setprofile(observe_call)
    def stopTest(self, test):
        if test.id() in targets:
            sys.setprofile(self.previous)
        super().stopTest(test)
    def addSuccess(self, test):
        success.append(test.id())
        super().addSuccess(test)
result = unittest.TextTestRunner(resultclass=Run, verbosity=0).run(tests)
origins = {}
for name, module in tuple(sys.modules.items()):
    source = getattr(module, '__file__', None)
    if source and source.endswith('.py'):
        path = pathlib.Path(source).resolve()
        if path.is_relative_to(tree):
            origins[name] = str(path.relative_to(tree))
        elif name in sys.stdlib_module_names and path.is_relative_to(sys.base_prefix):
            origins[name] = 'stdlib/' + path.name
print(json.dumps(dict(tests=result.testsRun, success=sorted(success), children=children, transfer_calls=observed,
                      executed=sorted(code), imports=origins,
                      skipped=len(result.skipped), passed=result.wasSuccessful())))
if not result.wasSuccessful() or result.skipped:
    sys.exit(1)
"""


REPLAY = r"""
import contextlib
from datetime import datetime, timezone
from graphlib import TopologicalSorter
import hashlib
import io
import json
from pathlib import Path
import sys
import unittest

root = Path.cwd().parents[1]
sys.path[:0] = [str(Path.cwd()), str(Path.cwd() / "tests")]
request = json.load(sys.stdin)
cases = request["cases"]


def digest(value):
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()


class UpstreamInterrupted(RuntimeError):
    pass


class Watch(unittest.TestResult):
    def __init__(self, interrupt):
        super().__init__()
        self.interrupt = interrupt
        self.seen = {}

    def startTest(self, test):
        super().startTest(test)
        self.key = test.id()
        if self.key not in cases or self.key in self.seen:
            raise RuntimeError("Unexpected or repeated test: " + self.key)
        self.row = self.seen[self.key] = dict(ok=False, errors=[], interrupted=False, call=None)
        test_path = str(root / cases[self.key]["test_file"])
        owner = str(root / cases[self.key]["source"])

        def trace(frame, event, arg):
            code = frame.f_code
            if event == "call" and code.co_filename == test_path and code.co_name == self.key.rsplit(".", 1)[1]:
                sys.settrace(capture)
                return stop

        def stop(frame, event, arg):
            if event == "return":
                sys.settrace(None)
            return stop

        def capture(frame, event, arg):
            code = frame.f_code
            if event == "call" and code.co_filename == owner and not code.co_name.startswith("<"):
                sys.settrace(None)
                self.row["call"] = [code.co_qualname, frame.f_lineno]
                if self.interrupt:
                    raise UpstreamInterrupted(self.key)

        sys.settrace(trace)

    def stopTest(self, test):
        sys.settrace(None)
        super().stopTest(test)

    def addSuccess(self, test):
        self.row["ok"] = True
        super().addSuccess(test)

    def record(self, error):
        exc, visited = error[1], set()
        while exc is not None and id(exc) not in visited:
            visited.add(id(exc))
            self.row["errors"].append(type(exc).__name__)
            if type(exc) is UpstreamInterrupted and exc.args == (self.key,):
                self.row["interrupted"] = True
            exc = exc.__cause__ or exc.__context__

    def addError(self, test, error):
        self.record(error)
        super().addError(test, error)

    def addFailure(self, test, error):
        self.record(error)
        super().addFailure(test, error)

    def addSubTest(self, test, subtest, error):
        if error:
            self.record(error)
        super().addSubTest(test, subtest, error)


def run(interrupt):
    result = Watch(interrupt)
    suite = unittest.defaultTestLoader.loadTestsFromNames(sorted(cases, reverse=interrupt))
    suite.run(result)
    if result.testsRun != len(cases) or result.skipped or result.expectedFailures or result.unexpectedSuccesses:
        raise RuntimeError("Incomplete replay")
    return result.seen


with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
    before, cut, restored = run(False), run(True), run(False)
graph = request["graph"]
by_feature = {key: [] for key in graph}
for test, spec in cases.items():
    item = dict(spec, test=test, before=before[test], cut=cut[test], restored=restored[test])
    for field in ("source", "test_file"):
        item[field + "_sha256"] = hashlib.sha256((root / item[field]).read_bytes()).hexdigest()
    by_feature[spec["feature"]].append(item)
packets = {}
for key in TopologicalSorter(graph).static_order():
    packets[key] = dict(feature=key, run=request["run"], verified_at=datetime.now(timezone.utc).isoformat(),
                        scope="isolated", business="unverified", cases=by_feature[key],
                        parents={p: digest(packets[p]) for p in graph[key]})
print(json.dumps(list(packets.values()), ensure_ascii=False))
"""


def replay_request(matrix, run):
    cases = {}
    graph = {}
    for feature, item in matrix["features"].items():
        graph[feature] = item["dependencies"]
        check(len(item["cases"]) == 3, "Missing prescribed cases: " + feature)
        for name in item["cases"]:
            case = matrix["cases"][name]
            check(case["feature"] == feature and case["test"] not in cases, "Ambiguous case: " + name)
            cases[case["test"]] = dict(feature=feature, name=name, input_digest=case["input_digest"],
                                       source=case["source"], expected=case["expected"],
                                       test_file=str(Path(case["test_file"]).relative_to(PROJECT)))
    check(len(graph) == 148 and len(cases) == 444 and sum(map(len, graph.values())) == 313
          and len(graph["D00-12"]) == 38 and set().union(*graph.values()) == graph.keys() - {"D00-12"},
          "Incomplete acceptance graph")
    return dict(run=run, cases=cases, graph=graph)


def check_observation(case, spec, files, successes):
    _fields(case, set(spec) | {"test", "before", "cut", "restored", "source_sha256", "test_file_sha256"})
    _require(case["test"] in successes and all(case[k] == v for k, v in spec.items()), "CASE_BINDING")
    for name in ("source", "test_file"):
        _require(case[name + "_sha256"] == files[spec[name]], "FILE_VERSION")
    first, cut, last = case["before"], case["cut"], case["restored"]
    _fields(first, "ok interrupted call errors")
    _fields(cut, "ok interrupted call errors")
    call = first["call"]
    _require(type(call) is list and len(call) == 2 and type(call[0]) is str and call[0]
             and type(call[1]) is int and call[1] > 0, "OWNER_NOT_CALLED")
    _require(first["ok"] is True and first["errors"] == [] and first["interrupted"] is False,
             "BASELINE_FAILED")
    _require(cut["ok"] is False and cut["interrupted"] is True and
             type(cut["errors"]) is list and "UpstreamInterrupted" in cut["errors"]
             and _digest(cut["call"]) == _digest(call), "INTERRUPTION_NOT_OBSERVED")
    _require(_digest(first) == _digest(last), "RESTORE_MISMATCH")


def receive_technical(rows, *, matrix, files, successes, run, started, as_of):
    """Consume the isolated child's evidence against the host's checked inputs.

    Parent hashes describe evidence dependencies, never trading or data approvals.
    """
    baseline = replay_request(matrix, run)
    graph, cases = baseline["graph"], baseline["cases"]
    start, cutoff = _time(started), _time(as_of)
    check(start <= cutoff and type(rows) is list, "Invalid receipt batch")
    successes = set(successes)
    issues = []
    packets, duplicates = _index(rows, "feature", graph, issues)
    conflicts = {i["stage"] for i in issues}
    accepted = {}
    for key in TopologicalSorter(graph).static_order():
        if key in conflicts:
            continue
        row = packets.get(key)
        if row is None:
            issues.append(dict(stage=key, status="unverified", reason="MISSING_FEATURE"))
            continue
        try:
            _fields(row, "feature run verified_at scope business cases parents")
            _require(row["run"] == run and row["scope"] == "isolated" and row["business"] == "unverified",
                     "WRONG_RUN_OR_SCOPE")
            when = _time(row["verified_at"])
            _require(start <= when <= cutoff, "OUTSIDE_RUN")
            _require(type(row["cases"]) is list and len(row["cases"]) == 3, "CASE_COUNT")
            names = matrix["features"][key]["cases"]
            for name, observation in zip(names, row["cases"], strict=True):
                test = matrix["cases"][name]["test"]
                _require(type(observation) is dict and observation.get("test") == test, "CASE_ID")
                check_observation(observation, cases[test], files, successes)
            _fields(row["parents"], graph[key])
            for parent in graph[key]:
                if parent in accepted:
                    _require(row["parents"][parent] == accepted[parent], "PARENT_MISMATCH")
                    _require(_time(packets[parent]["verified_at"]) <= when, "PARENT_TIME")
        except (KeyError, ValueError) as exc:
            issues.append(dict(stage=key, status="failed", reason=str(exc)))
            continue
        missing = [parent for parent in graph[key] if parent not in accepted]
        if missing:
            issues.append(dict(stage=key, status="unverified", reason="BLOCKED_BY", parents=missing))
        else:
            accepted[key] = _digest(row)
    status = "isolated_pass"
    if any(i["status"] == "failed" for i in issues):
        status = "failed"
    elif issues:
        status = "partial" if accepted else "unverified"
    return dict(status=status, required=len(graph), accepted=accepted, issues=issues, duplicates=duplicates,
                business_passed=0, business_unverified=len(graph), execution_eligible=False)


def execute(tree, evidence):
    counts = {}
    stage, files, expected, interpreter = inputs(counts)
    baseline = read_matrix()
    check(stage == baseline["stages"][-1] and evidence["tool"] == baseline["pins"][str(Path(__file__).resolve())],
          "Unregistered tool or changed stage")
    evidence.update(copy_status=counts)
    evidence.update(stage=stage, files=files, sandbox=restrictions(), before=release_status())
    for name, pin in files.items():
        copy_checked(PROJECT / name, tree / name, pin)
    evidence["runtime"] = prepare_runtime(tree, interpreter)
    work = tree / PORTAL.relative_to(PROJECT)
    env = guard.calculation_environment(TEMP)

    def child(name, *args, python=sys.executable, timeout=150, stdin=None):
        cmd = ["/usr/bin/sandbox-exec", "-p", evidence["sandbox"], str(python), "-I", "-B", *args]
        proc = subprocess.run(cmd, cwd=work, capture_output=True, text=True, timeout=timeout, env=env, input=stdin)
        if proc.returncode:
            evidence["failure"] = dict(step=name, code=proc.returncode, stdout=proc.stdout, stderr=proc.stderr)
            raise RuntimeError(f"{name}: {proc.stderr[-800:]}")
        evidence[name] = json.loads(proc.stdout)
        return evidence[name]

    files_to_deny = [PROJECT / "README.md", Path(stage["path"])]
    check(all(p.is_file() and p.stat().st_size > 0 for p in files_to_deny), "Missing isolation control")
    child("denials", "-c", PROBE, *map(str, files_to_deny))
    lib = child("duckdb", "-c", "import json,duckdb,_duckdb;print(json.dumps([duckdb.__version__,"
                "duckdb.__file__,_duckdb.__file__]))", python=tree / interpreter)
    check(all(Path(p).resolve().is_relative_to(tree) for p in lib[1:]), "External DuckDB")
    check(sha(Path(lib[2])) == evidence["runtime"]["library"]["_duckdb.abi3.so"], "Unexpected shared library")
    portal = child("portal", str(tree / CHECK), timeout=300)
    check(len(portal["pages"]) == 15 and portal["read_only"], "Incomplete Portal check")
    print("Portal verified. Starting isolated tests.", flush=True)
    result = child("suite", "-c", SUITE, timeout=1200)
    check(result["passed"] and not result["skipped"] and result["tests"] == len(expected)
          and result["success"] == expected, "Test list mismatch")
    verify_calls(result)
    check(all(result["children"].get(k) for k in ("node", "python", "diskutil")), "Missing child process")
    check(set(result["executed"]) <= files.keys(), "Executed an unregistered Python file")
    for name in ("history", "performance"):
        source = f"05_数据与运行支撑/项目地图/V1.2并行分派/portal/{name}.py"
        check(result["imports"].get(name) == source and source in result["executed"], f"Wrong {name} module")
    check(result["imports"].get("datetime") == "stdlib/datetime.py", "Unexpected datetime module")
    run = _digest([stage, evidence["tool"], evidence["started"], result["success"]])
    started = now()
    packets = child("packets", "-c", REPLAY, timeout=420, stdin=json.dumps(replay_request(baseline, run)))
    end = now()
    evidence["intake"] = dict(run=run, started=started, as_of=end)
    summary = receive_technical(packets, matrix=baseline, files=files, successes=result["success"],
                                **evidence["intake"])
    evidence["technical"] = summary
    check(summary["status"] == "isolated_pass" and not summary["duplicates"], "Incomplete technical intake")
    check(all(sha(tree / k) == v == sha(PROJECT / k) for k, v in files.items()), "Input drift")
    latest = read_matrix()
    check(baseline == latest and catalog(latest)[1] == counts, "Baseline changed")
    evidence["after"] = release_status()
    check(evidence["before"] == evidence["after"], "Release changed during replay")


def main():
    guard.require_external_output(TEMP, OUTPUT)
    check(Path(os.environ.get("TMPDIR", "")).resolve() == TEMP, "Use tools/quant_results_volume.py")
    report = dict(started=now(), tool=sha(Path(__file__)), passed=False, business="unverified",
                  scope="隔离程序、前端资源、只读接口与子进程复验。未验浏览器呈现、正式数据或策略效果。")
    target = OUTPUT / (datetime.now().strftime("%Y%m%d_%H%M%S_%f") + "_隔离运行全量联查.json")
    try:
        with tempfile.TemporaryDirectory(prefix="framework-", dir=TEMP) as name:
            execute(Path(name), report)
        check(not Path(name).exists(), "Temporary directory not removed")
        report["passed"] = True
    except Exception as error:
        report["error"] = str(error)
        raise
    finally:
        guard.require_external_output(target)
        report["ended"] = now()
        with target.open("x") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)
        check(json.loads(target.read_text()) == report, "Receipt readback failed")
        print(target, sha(target), report["passed"])


if __name__ == "__main__":
    main()
