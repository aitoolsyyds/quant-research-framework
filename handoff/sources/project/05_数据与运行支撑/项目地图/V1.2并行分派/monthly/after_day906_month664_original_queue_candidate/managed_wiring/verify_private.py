"""Exercise refused authority, immutable metadata and exact predecessor boundaries."""
from pathlib import Path
from importlib.util import module_from_spec, spec_from_file_location
from tempfile import TemporaryDirectory
from unittest.mock import patch
import json
import os
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import contract
import fiscal_gate as gate
import native_sequence as native
import prepare_pair as prepare
import scope_preview as scope


def rejects(action, substring):
    try:
        action()
    except ValueError as error:
        assert substring in str(error), str(error)
        return str(error)
    raise AssertionError("Expected refusal " + substring)


def read(path):
    return json.loads(Path(path).read_bytes())


def run(action, script, *args, expected, reason):
    runtime = [sys.executable, "-I", "-B", str(HERE / script), *args]
    env = {key: value for key, value in os.environ.items() if key != "CODEX_THREAD_ID"}
    child = subprocess.run(runtime, text=True, timeout=25, capture_output=True, check=False, env=env)
    assert child.returncode == expected and not child.stderr, (action, child.returncode, child.stdout, child.stderr)
    result = json.loads(child.stdout)
    assert reason in result.get("reason", result.get("status", "")), result
    return result


def main():
    seal = contract.pin(HERE / native.RELEASE_NAME)["sha256"]
    protected = {key: contract.pin(gate.CONTROL / key) for key in gate.NAMES}
    frozen = scope.frozen()
    assert frozen["pair"] == contract.PAIR and frozen["keys"] == [61818, 25010]
    result = {
        "actual_frozen_metadata": frozen,
        "actual_stage_without_original_chat": run("no_controller_stage", "controller.py", "stage", expected=2,
                                                   reason="MAIN_CONTROLLER_CHAT_ONLY_TO_STAGE"),
        "actual_run_without_original_chat": run("no_controller_run", "native_sequence.py", "run", "--release-sha256", seal,
                                                 expected=2, reason="ONLY_ORIGINAL_CONTROLLER_MAY_DISPATCH_NATIVE_PAIR"),
        "actual_wrong_release": run("wrong_release", "native_sequence.py", "verify", "--release-sha256", "0"*64,
                                    expected=2, reason="EXACT_NATIVE_WIRING_RELEASE_REQUIRED"),
    }
    queue = read(HERE.parent / "QUEUE_SCAN.json")
    bad = queue | {"monthly": queue["monthly"] | {"unowned_in_frozen_order": ["month61.36.2018"]}}
    result["wrong_scope"] = rejects(lambda: prepare.queue_shape(bad, queue["formal_three_books"]), "EXACT_FRESH_DAILY04_MONTH43")
    cross_previous = gate.CROSS.with_name("wave19_2017_00_032_040_after_month29_candidate") / "attempt-001"
    prior_terminal = read(cross_previous / "NATIVE_TERMINAL_READBACK.json")
    assert prior_terminal["status"] == "ACTUAL_CROSS26_2017_00_032_040_PARENT_AND_AB_SAME_INODE_CLOSED"
    result["genuine_previous_cross_release"] = gate.same_released_inode(read(cross_previous / "SAME_INODE_RELEASE.json"),
                                                                        frozen["shared_lock"])
    assert result["genuine_previous_cross_release"]
    result["cannot_reuse_genuine_previous_cross"] = rejects(
        lambda: gate.validate_cross(prior_terminal, {}, frozen["shared_lock"]), "CROSS048_056_WRONG_RESULT_OR_WAVE29_SCOPE")
    with TemporaryDirectory(prefix="private-no-production-", dir=HERE) as temp:
        copy = Path(temp)
        simulated = read(HERE/native.RELEASE_NAME)
        for name in simulated["members"]:
            shutil.copyfile(HERE/name, copy/name)
        simulated["members"] = {name:contract.pin(copy/name) for name in simulated["members"]}
        (copy/native.RELEASE_NAME).write_text(json.dumps(simulated))
        own_label = contract.pin(copy/native.RELEASE_NAME)["sha256"]
        with patch.object(native, "HERE", copy):
            assert native.verify_release(own_label)["sha256"] == own_label
            (copy/"controller.py").write_bytes((copy/"controller.py").read_bytes()+b"\n")
            result["modified_source"] = rejects(lambda: native.verify_release(own_label), "NATIVE_WIRING_SOURCE_CHANGED:controller.py")
        manifest = read(HERE.parent/"DAILY_PREFLIGHT.json")
        manifest["scope"] = "other39-daily6.03.2024"
        (copy/"DAILY_PREFLIGHT.json").write_text(json.dumps(manifest))
        with patch.object(scope, "BASE", copy):
            result["resaved_wrong_pinned_target"] = rejects(lambda: scope.checked_input("DAILY_PREFLIGHT.json"),
                                                            "DAY04_MONTH43_FROZEN_SOURCE_CHANGED:DAILY_PREFLIGHT.json")
    assert protected == {key: contract.pin(gate.CONTROL / key) for key in gate.NAMES}
    assert not any((HERE/path).exists() for path in ("PAIR_ISSUED.json", "PAIR_INPUTS.json", "PREDECESSORS.json",
                                                    "controller_after_cross_run_001", "controller_runs"))
    result |= {"status": "EXPECTED_NATIVE_PENDING_AND_NEGATIVE_BOUNDARIES_PASSED", "official_books_unchanged": True,
               "production_lock_opened": False, "production_started": False, "formal_written": False}
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
