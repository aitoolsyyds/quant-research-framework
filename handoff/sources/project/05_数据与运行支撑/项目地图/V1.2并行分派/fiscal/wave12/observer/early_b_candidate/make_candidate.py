"""Build an opt-in patch for the existing two-month runner and verify it applies exactly."""
import ast
from difflib import unified_diff
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent
BASE = HERE.parents[1]
READBACK = "fiscal_wave12_readback.py"


def replace_once(source, old, new):
    assert source.count(old) == 1, old[:120]
    return source.replace(old, new)


def runner_patch(source):
    source = replace_once(source, 'LOCAL_READBACK = HOME / "fiscal_wave12_readback.py"',
        'LOCAL_READBACK = HOME / "fiscal_wave12_readback.py"\nEARLY_B_SOURCE = HOME / "early_b.py"')
    source = replace_once(source, 'readback_module=A.pin(LOCAL_READBACK), shared_lock=lock_ref(),',
                         'readback_module=A.pin(LOCAL_READBACK), early_b_code=A.pin(EARLY_B_SOURCE), shared_lock=lock_ref(),')
    lo = source.index("@cache\ndef previous_launcher():")
    hi = source.index("def child(", lo)
    source = source[:lo]+'''@cache
def load_early_b(path, sha):
    assert Path(path) == EARLY_B_SOURCE and A.pin(EARLY_B_SOURCE)["sha256"] == sha
    spec = spec_from_file_location("_fiscal_pinned_early_b", EARLY_B_SOURCE)
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def early_b(stage):
    ref = stage["early_b_code"]
    return load_early_b(ref["path"], ref["sha256"])


def compare_frozen_month(period, saved, commits):
    import pyarrow as pa

    checker = frozen.check_fiscal
    assert Path(checker.__file__).resolve() == A.checked(saved["independent_adapter"])
    policy_ref, policy, _, controls = frozen_controls()
    assert policy_ref == saved["policy"]
    expected = saved["expected"][period]
    assert controls["independent_ready"][period] == expected["ready"]
    plan = controls["calculation_plan"]["months"][period]
    assert plan["decision_at"] == saved["calendar"][period]["decision_at"]
    A.checked(expected["expected_rows"])
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    return checker.compare_month(checker.comparator(policy), period, OUT / f"period={period}",
                                 plan, expected["ready"], commits)


def check(saved):
    terminal, attempt, ready = [A.read(path) for path in
        (RUN / "compute.exit.json", OUT / "attempt.json", OUT / "RESULT_READY.json")]
    assert terminal["exit_code"] == 0 and terminal["pid"] == attempt["pid"]
    assert ready["native_scope"] == SCOPE and attempt["plan"] == attempt["release"] == ready["policy"] == saved["policy"]
    body = A.read(A.checked(ready["result"]))
    assert body["keys"] == KEYS and body["original_inputs"] == body["independent_answer_reads"] == 0
    probe = early_b(saved)
    results, selections = {}, {}
    for p in PERIODS:
        manifest = ready["commits"][p]
        assert not manifest["pending"] and not manifest["uncommitted"] and len(manifest["commits"]) == 64
        commits = {int(k): v for k, v in manifest["commits"].items()}
        results[p], selections[p] = probe.select(sys.modules[__name__], p, ready,
                                                  lambda: compare_frozen_month(p, saved, commits))
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    assert rss <= 2 * 2**30
    A.save(RUN / "independent_comparison.json", dict(at=A.now(), scope=SCOPE, pid=os.getpid(),
           results=results, policy=saved["policy"], code=saved["comparator"], result=ready["result"],
           ready=A.pin(OUT / "RESULT_READY.json"), expected=saved["expected"], peak_rss_bytes=rss,
           early_b_selection=selections, official_posted=False, all_keys_independent_arithmetic=False))


'''+source[hi:]

    launch_source = (BASE.parent/"wave8/run_pair.py").read_text()
    launch_lo = launch_source.index("def launch(phase, shared, sha):")
    launch_hi = launch_source.index("def run(", launch_lo)
    launch = launch_source[launch_lo:launch_hi]
    launch = replace_once(launch, "def launch(phase, shared, sha):", "def launch(phase, shared, sha, stage):")
    launch = replace_once(launch, '''        status = proc.wait()
    A.save(RUN / f"{phase}.exit.json"''','''        optional = None
        if phase == "compute":
            early = early_b(stage)
            status, optional = early.wait_with_first_month(sys.modules[__name__], proc, sha, fd, env)
        else:
            status = proc.wait()
    actual_result_ready = A.pin(OUT / "RESULT_READY.json") if phase == "compute" and status == 0 else None
    A.save(RUN / f"{phase}.exit.json"''')
    launch = replace_once(launch, '''           source="OWN_SUBPROCESS_WAIT", sqlite_written=False))''',
        '''           source="OWN_SUBPROCESS_WAIT", sqlite_written=False, result_ready=actual_result_ready))
    if optional is not None:
        try:
            optional.finish(sys.modules[__name__])
        except early.REJECT as exc:
            print(f"EARLY_B_FALLBACK {type(exc).__name__}: {exc}", flush=True)''')
    source = replace_once(source, "def run(sha, release=None):", launch+"def run(sha, release=None):")
    source = replace_once(source, '''        launch = previous_launcher()
        for phase in ("compute", "check"):
            if launch(phase, shared, sha):''', '''        for phase in ("compute", "check"):
            if launch(phase, shared, sha, saved):''')
    return source


def readback_patch(source):
    return replace_once(source, '''    assert report["code"] == stage["comparator"] and report["official_posted"] is False
''','''    assert report["code"] == stage["comparator"] and report["official_posted"] is False
    if "early_b_code" in stage:
        r.early_b(stage).readback(r, report)
''')


def main():
    changes = {"run_pair.py": runner_patch, READBACK: readback_patch}
    bundle = HERE/"candidate"
    bundle.mkdir()
    diff = []
    for name, change in changes.items():
        source = BASE/name
        before = source.read_text()
        after = change(before)
        ast.parse(after, filename=name)
        (bundle/name).write_text(before)
        diff.extend(unified_diff(before.splitlines(keepends=True), after.splitlines(keepends=True),
                                 fromfile=f"a/{name}", tofile=f"b/{name}"))
    patch = HERE/"integration.patch"
    with patch.open("x") as f:
        f.writelines(diff)
    for args in (["--dry-run"], []):
        checked = subprocess.run(["/usr/bin/patch", "-p1", "-i", str(patch), *args],
                                 cwd=bundle, capture_output=True, check=True, text=True)
        print(checked.stdout, end="")
    for name, change in changes.items():
        assert (bundle/name).read_text() == change((BASE/name).read_text())
    print("CANDIDATE_APPLIES_AND_EXACTLY_RECONSTRUCTS_BOTH_SOURCES")


if __name__ == "__main__":
    main()
