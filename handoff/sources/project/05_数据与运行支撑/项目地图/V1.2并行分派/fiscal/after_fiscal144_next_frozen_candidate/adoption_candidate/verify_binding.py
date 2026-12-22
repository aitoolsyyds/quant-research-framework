"""Compile the genuine adoption path and validate signed scope with a body-open fence."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
import ast
import json
import os
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import adopt


def fence(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        assert path != adopt.managed.staged_source.LOCK and path.suffix not in {".parquet", ".gz", ".npz", ".zst"}
        assert not args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_APPEND | os.O_TRUNC)
    if event == "subprocess.Popen":
        command = args[1]
        assert Path(command[0]).name == "ps" or command in (
            ["lsof", "-Fp", str(adopt.managed.staged_source.LOCK)],
            ["/usr/sbin/sysctl", "-n", "hw.memsize"],
            ["/usr/bin/memory_pressure", "-Q"],
        ), command
    assert not event.startswith(("socket.", "fcntl."))
    assert event not in {"os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink"}


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    sys.addaudithook(fence)
    stage, stage_ref, order_ref, launch_ref = adopt.stage_contract()
    source = adopt.adapted_source(adopt.source_engine())
    tree = ast.parse(source)
    compile(tree, str(adopt.DRIVER), "exec")
    functions = {node.name for node in tree.body if isinstance(node, ast.FunctionDef)}
    assert {"input_evidence", "terminal", "adapter_for", "post", "review", "read_baseline"} <= functions
    assert 'len(compute["argv"]) == 9 and compute["argv"][7].isdigit()' in source
    assert 'compute["argv"][7], STAGE_SHA]' in source and source.count('[str(A.PYTHON), "-I", "-B", "-u", str(w.CODE)') == 2
    assert 'event["added_keys"] == 1_029_672' in source and "FISCAL_144_MONTH_BASELINE_MOVED" in source
    assert "WAVE35_FISCAL146_READBACK" in adopt.final_readback.__code__.co_consts
    assert "wave31_scope" in adopt.base_native_custody.__code__.co_consts
    assert 'current = w.terminal_readback()' in source and 'prior.shared.real_source_recheck(adapter, context, state, record)' in source
    launch_path = adopt.managed.RUN / "compute.launch.json"
    argv = adopt.read(launch_path)["argv"]
    other_period, wrong_structure, wrong_samples = (deepcopy(stage) for _ in range(3))
    other_period["periods"] = ["202111", "202112"]
    wrong_structure["calendar"]["202201"]["keys"] -= 162
    wrong_samples["expected"]["202202"]["frozen_sample_count"] -= 1
    wrong_year = deepcopy(stage)
    wrong_year["expected"]["202201"]["year"] = 2021
    rejected = {}
    for label, call in {
        "real_202111_12_scope_in_wrong_stage": lambda: adopt.verify_staged_predecessors(other_period),
        "wrong_202201_structural_keys": lambda: adopt.verify_staged_predecessors(wrong_structure),
        "wrong_202202_fixed_samples": lambda: adopt.verify_staged_predecessors(wrong_samples),
        "2021_oracle_year_for_202201": lambda: adopt.verify_staged_predecessors(wrong_year),
        "actual_A_argv_claimed_as_B": lambda: adopt.phase_argv("check", argv),
        "wrong_inherited_fd": lambda: adopt.phase_argv("compute", argv[:7] + ["2", argv[8]]),
        "missing_isolation_flag": lambda: adopt.phase_argv("compute", argv[:1] + argv[2:]),
    }.items():
        try:
            call()
        except ValueError as issue:
            rejected[label] = str(issue)
        else:
            raise AssertionError("UNEXPECTED_PRIVATE_ACCEPTANCE:" + label)
    readback = adopt.signed_readback()
    return {"status": "PASS_WAVE35_ORIGINAL_ADOPTION_COMPILED_AND_SIGNED_SCOPE_VERIFIED",
            "stage": stage_ref, "order": order_ref, "launch": launch_ref, "compute_launch": readback["compute_launch"],
            "adapted_original_source_sha256": sha256(source.encode()).hexdigest(),
            "periods": adopt.PERIOD_KEYS, "fixed_samples": adopt.SAMPLES,
            "before": adopt.BEFORE, "after": adopt.AFTER,
            "wrong_scope_refusals": rejected, "financial_body_opened": False,
            "formal_written": False, "production_lock_opened": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
