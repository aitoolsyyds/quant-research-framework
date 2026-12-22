"""Compile the original accepted adoption template against the exact Retry003 binding."""

from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import ast
import json
import os
import sys


HERE = Path(__file__).resolve().parent


def main():
    path = HERE / "adopt.py"
    spec = spec_from_file_location("_wave31_verify_adopt_private", path)
    adopt = module_from_spec(spec)
    sys.modules[spec.name] = adopt
    spec.loader.exec_module(adopt)

    def fence(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            name = Path(os.fsdecode(args[0])).resolve()
            assert name.suffix not in {".parquet", ".gz", ".npz", ".zst"} and name.name != "v12-heavy.lock"
            assert not (args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_APPEND | os.O_TRUNC))
        if event == "subprocess.Popen":
            argv = args[1]
            assert Path(argv[0]).name in {"ps", "lsof"} or argv in (
                ["/usr/sbin/sysctl", "-n", "hw.memsize"], ["/usr/bin/memory_pressure", "-Q"]
            ), argv
        assert not event.startswith(("fcntl.", "socket."))
        assert event not in {"os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink"}

    sys.addaudithook(fence)
    stage, stage_ref, order_ref, launch_ref = adopt.stage_contract()
    source = adopt.source_engine()
    body = adopt.adapted_source(source)
    tree = ast.parse(body)
    compiled = compile(tree, str(adopt.DRIVER), "exec")
    functions = sorted(node.name for node in tree.body if isinstance(node, ast.FunctionDef))
    required_names = {"input_evidence", "terminal", "adapter_for", "post", "review", "read_baseline"}
    assert required_names <= set(functions)
    assert body.count('[str(A.PYTHON), "-I", "-B", "-u", str(w.CODE)') == 2
    assert 'event["added_keys"] == 910_116' in body and 'FISCAL_136_MONTH_BASELINE_MOVED' in body
    assert 'stage["predecessors"]["retry003_failed_predecessor"]["witness"]' in body
    assert stage["scope"] == adopt.SCOPE and list(adopt.PERIOD_KEYS) == stage["periods"]
    assert adopt.FINAL == HERE / "FINAL_READBACK.json" and "WAVE31_FISCAL138_READBACK" in adopt.final_readback.__code__.co_consts
    print(json.dumps({"status": "WAVE31_ORIGINAL_ADOPTION_TEMPLATE_COMPILED_FOR_RETRY003",
                      "signed_stage": stage_ref, "signed_order": order_ref, "actual_parent_launch": launch_ref,
                      "expectations": [adopt.BEFORE, adopt.AFTER], "expected_monthly_keys": adopt.PERIOD_KEYS,
                      "binding_source_sha256": sha256(body.encode()).hexdigest(), "compiled_filename": compiled.co_filename,
                      "template_functions_verified": sorted(required_names), "publication_schema": "WAVE31_FISCAL138_READBACK",
                      "market_body_opened": False, "production_lock_opened": False, "formal_written": False},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
