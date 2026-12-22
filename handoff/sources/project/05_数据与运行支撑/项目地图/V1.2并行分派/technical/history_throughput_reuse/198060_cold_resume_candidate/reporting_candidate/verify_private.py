"""Check live pending and isolated true-shape acceptance with the existing rollup loop."""
import ast
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cold_198060 as adapt

REPORT = adapt.PROJECT / "因子研究与量化选股/技术265进度统计"
CURRENT = REPORT / "技术265进度_当前.json"


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def publication(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False) + "\n")
    return pin(path)


def original_rollup(selected):
    code = (REPORT / "统计技术265进度.py").read_text()
    run = next(node for node in ast.parse(code).body if isinstance(node, ast.FunctionDef) and node.name == "run")
    loop = next(node for node in run.body if isinstance(node, ast.For) and
                ast.unparse(node.iter) == "selected.items()")
    metric = next(node for node in run.body if isinstance(node, ast.FunctionDef) and node.name == "metric")
    sandbox = {"selected": selected, "computed": [], "accepted": [], "structure_only": [], "partial": [], "total": 3243359220}
    exec(compile(ast.Module(body=[loop, metric], type_ignores=[]), str(REPORT / "统计技术265进度.py"), "exec"), sandbox)
    ans = {name: sandbox["metric"](sandbox[name])["keys"] for name in ("computed", "accepted", "structure_only")}
    ans["sample_count"] = sum(v.get("samples", 0) for v in sandbox["accepted"])
    ans["partial_keys"] = sum(v["max_committed_keys"] for v in sandbox["partial"])
    return ans


def fixture(home, base, *, failed=None, wrong_scope=False, drift=False):
    output = home / "old_owner"
    board, attempt = home / "moderator_follow", home / "attempt-001"
    attempt.mkdir(parents=True)
    for name in ("PREFLIGHT.json", "managed.py", "recover.py"):
        shutil.copyfile(adapt.HOME / name, home / name)
    (attempt / "recover.py").write_text("# Test fixture worker proof only\n")
    frozen = json.loads((home / "PREFLIGHT.json").read_bytes())
    ancestors = {Path(r["path"]).parent.name: r for r in frozen["old_ancestor_refs"] if r["path"].endswith("/COMMIT.json")}
    blocks = [ancestors[f"block_{n:03}"] for n in frozen["old_blocks"]]
    for off in frozen["missing_offsets"]:
        blocks.append(publication(output / f"198060/block_{off:03}/COMMIT.json", {"fixture": True, "offset": off}))
    count = {"keys": adapt.KEYS, "states": {"FINITE": adapt.KEYS-1, "SOURCE_NULL": 1}, "binding": frozen["native_binding"]}
    member = publication(output / "198060/READY.json", count | {"blocks": blocks})
    ready = publication(output / "READY.json", count | {"natives": [member], "effects": False})
    now = datetime.now(timezone.utc)
    stamp = lambda seconds: (now+timedelta(seconds=seconds)).isoformat()
    lock = {"device": 3377, "inode": 198060, "path": str(home / "private-fixture-lock")}
    slot = publication(home / "COORDINATOR_SLOT.json", {"scope": adapt.SCOPE, "native": 198060, "attempt": str(attempt),
                       "old_output": str(output), "shared_lock": lock, "preflight": pin(home/"PREFLIGHT.json"),
                       "candidate_code": [pin(home/n) for n in ("managed.py", "recover.py")],
                       "phase_stops": {"A-001": [37, 49], "A-002": [49, 61], "A-003": [61, 63], "B-001": [63, 63]},
                       "start_at": stamp(1), "end_at": stamp(20)})
    parent = 918060
    dispatch_ref = publication(attempt / "DISPATCH.json", {"source": "ORIGINAL_COORDINATOR_LEASE_AND_PHASE_SUPERVISION",
                       "pid": parent, "slot": slot, "shared_lock": lock, "first_prefix_blocks": 37, "at": stamp(3),
                       "worker": pin(attempt/"recover.py")})
    phases = []
    for j, (name, (published, body_blocks)) in enumerate(adapt.PHASES.items(), 1):
        mode = "check" if name == "B-001" else "compute"
        folder = attempt / "native" / name
        pid = parent+j
        identity = [pid, f"fixture-{pid}"]
        la = publication(folder / f"{mode}.launch.json", {"pid": pid, "identity": identity, "shared_lock": lock["path"],
                         "lock_fd_inherited": True, "rss_cap": 1 << 30,
                         "argv": [str(adapt.PYTHON), "-I", "-B", "-u", str(attempt/"recover.py"), mode, name]})
        wa = publication(folder / f"{mode}.exit.json", {"source": "OWN_SUBPROCESS_WAIT", "pid": pid,
                         "identity": identity, "native_exit": 7 if failed == name else False if failed == "false:"+name else 0, "reason": None})
        result = {"published": published, "keys": body_blocks*1264, "complete": body_blocks == 63, "opens": []}
        if name == "A-003":
            result |= {"resumed": 61, "ready": ready}
        if name == "B-001":
            result = {"counts": {"structure": {"mode": "full", "checked": 79632, "expected": 79632, "differences": 0},
                                 "numeric": {"mode": "prespecified_sample", "checked": 0, "expected": 0, "differences": 0}},
                      "ready": ready, "frozen_b_samples": 0, "formal_credit": 0}
        doc = publication(attempt / f"{name}.json", {"pid": pid, "parent": parent, "phase": name, "mode": mode,
                          "scope": adapt.SCOPE, "result": result, "formal_credit": 0})
        phases.append({"phase": name, "mode": mode, "launch": la, "wait": wa, "report": doc})
    results = publication(attempt / "RESULT.json", {"status": "RECOVERED_198060_RETAINED_37_AND_ORIGINAL_B_PASSED",
                          "scope": "tech265.44.2010/198188" if wrong_scope else adapt.SCOPE, "old_blocks": 37, "new_blocks": 26,
                          "total_keys": 79632, "frozen_b_samples": 0, "native_phases": phases, "dispatch": dispatch_ref,
                          "shared_lock": lock, "descriptor_closed": True, "ready": ready, "formal_credit": 0})
    predecessor = {"lock": lock, "fixture": True}
    launch = publication(board / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": parent, "at": stamp(2),
                         "command": [str(adapt.PYTHON), "-I", "-B", "-u", str(home/"managed.py"), "dispatch",
                                     "--slot-sha256", slot["sha256"]], "binding": predecessor, "slot": slot})
    out = publication(board / "native.stdout", results)
    (board / "native.stderr").touch()
    wait = publication(board / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": parent, "launch": launch,
                       "native_exit": 7 if failed == "parent" else 0, "at": stamp(5),
                       "stdout": out, "stderr": pin(board/"native.stderr")})
    publication(board / "READBACK.json", {"status": "198060_ACTUAL_COLD_CONTINUATION_INDEPENDENT_READBACK",
                 "frozen_keys": 79632, "previous_keys_retained": 46768, "new_keys": 32864, "fixed_numeric_samples": 0,
                 "formal_credit": 0, "parent_wait": wait, "receipt": results, "predecessor": predecessor, "at": stamp(6)})
    if drift:
        (attempt / "A-002.json").write_text("{}\n")
    return output, base | {"output": str(output), "complete_READY": True, "committed_keys": 79632, "blocks": 63, "ready": ready}


def tests():
    r0 = pin(CURRENT)
    report = json.loads(CURRENT.read_bytes())
    snap = json.loads(Path(report["snapshot"]).read_bytes())
    live, = [row for row in snap["records"] if (row["native"], row["year"]) == adapt.KEY and row["group"] == "mapped44_2010"]
    current = {adapt.KEY: [deepcopy(live)]}
    before = original_rollup(current)
    pending = adapt.apply_198060(current)
    assert pending["status"] == "WAITING_FOR_ACTUAL_198060_FOLLOW_READBACK" and before == original_rollup(current)
    assert before == {"computed": 0, "accepted": 0, "structure_only": 0, "sample_count": 0, "partial_keys": 46768}
    with TemporaryDirectory(dir=Path(__file__).resolve().parent, prefix="private-cold-report-") as tmp:
        d = Path(tmp)
        home = d / "passed"
        output, new = fixture(home, live)
        anticipated = {adapt.KEY: [deepcopy(new)]}
        passed = adapt.apply_198060(anticipated, home, output)
        assert passed["credited_keys"] == 79632 and passed["computed_delta_keys"] == 0 and passed["frozen_samples"] == 0
        assert original_rollup(anticipated) == {"computed": 79632, "accepted": 0, "structure_only": 79632,
                                                "sample_count": 0, "partial_keys": 0}
        repeat = adapt.apply_198060(anticipated, home, output)
        assert repeat["credited_keys"] == repeat["computed_delta_keys"] == 0
        already = {adapt.KEY: [deepcopy(new), new | {"group": "independently_passed", "output": str(d / "other"),
                                 "complete_checked": True, "samples": 0, "check_proof": {"fixture_existing": True}}]}
        reread = adapt.apply_198060(already, home, output)
        assert reread["credited_keys"] == reread["computed_delta_keys"] == 0 and already[adapt.KEY][1]["check_proof"]["fixture_existing"]
        assert original_rollup(already) == original_rollup(anticipated)
        waiting = {adapt.KEY: [deepcopy(new)]}
        wait = adapt.apply_198060(waiting, d / "no-real-parent-yet", output)
        observed_a = {"computed": 79632, "accepted": 0, "structure_only": 0, "sample_count": 0, "partial_keys": 0}
        assert wait["credited_keys"] == 0 and original_rollup(waiting) == observed_a
        progress = {adapt.KEY: [deepcopy(live) | {"committed_keys": 61936, "blocks": 49}]}
        assert adapt.apply_198060(progress, d / "no-real-parent-yet")["credited_keys"] == 0
        assert original_rollup(progress) == before | {"partial_keys": 61936}
        bad = {}
        for label, options in {"wrong_scope": {"wrong_scope": True}, "A_exit7": {"failed": "A-002"}, "B_exit7": {"failed": "B-001"},
                              "parent_exit7": {"failed": "parent"}, "boolean_exit": {"failed": "false:B-001"}, "receipt_sha_drift": {"drift": True}}.items():
            test = d / label
            old, test_row = fixture(test, live, **options)
            data = {adapt.KEY: [test_row]}
            result = adapt.apply_198060(data, test, old)
            assert result["status"] == "REFUSED_198060_PRESERVE_EXISTING_COVERAGE" and original_rollup(data) == observed_a, result
            bad[label] = result["reason"]
    assert r0 == pin(CURRENT)
    return {"status": "PASS_198060_REPORTING_CANDIDATE", "live_report": r0, "live_pending": pending,
            "live_no_delta": before, "fixtures_same_original_aggregation": original_rollup(anticipated),
            "prior_accepted_preserved": True, "full_A_without_real_B": observed_a, "partial_progress_preserved_keys": 61936,
            "repeat_no_delta": True, "refusals": bad, "formal_credit": 0, "shared_report_changed": False}


if __name__ == "__main__":
    print(json.dumps(tests(), ensure_ascii=False, indent=2))
