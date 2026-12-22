"""Run the sealed stage itself only in temporary, write-confined owners."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

import stage_gate as gate


P, original = gate.P, gate.original
prepare = original.prepare


@contextmanager
def audit_private(root):
    enabled = True
    def audit(event, args):
        if not enabled:
            return
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            assert path != P.LOCK, "PRODUCTION_LOCK_ACCESS_IN_PRIVATE_STAGE_TEST"
            if (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root), ("OUTSIDE_PRIVATE_STAGE_TEST", path)
        elif event in ("os.mkdir", "os.rmdir", "os.remove", "os.link", "os.rename", "os.symlink"):
            names = args[:2] if event in ("os.link", "os.rename", "os.symlink") else args[:1]
            assert all(Path(name).resolve().is_relative_to(root) for name in names), args
    sys.addaudithook(audit)
    try:
        yield
    finally:
        enabled = False


@contextmanager
def shadow(root):
    paths = dict(WORK=root, PRECHECK=root / "FROZEN_PRECHECK.json",
                 PLAN=root / "SUPPLEMENTAL_SCOPE.json", RESULT=root / "NATIVE_STAGING.json")
    with (patch.multiple(prepare, **paths), patch.multiple(prepare.original, **paths),
          patch.object(original.launch.upstream, "WORK", root)):
        yield


def reject(action, expected):
    try:
        action()
    except (AssertionError, OSError, ValueError) as error:
        message = f"{type(error).__name__}: {error}"
        assert expected in message, message
        return message
    raise AssertionError("EXPECTED_REFUSAL:" + expected)


def manifests(state):
    return {
        native: {name: ref["sha256"] for name, ref in data["files"].items()
                 if name != "PREFLIGHT.json"}
        for native, data in state["owners"].items()
    }


def real_private_stage():
    with TemporaryDirectory(prefix="private_stage_", dir=gate.HOME) as work, audit_private(Path(work)):
        root = Path(work) / "owner"
        root.mkdir()
        with shadow(root):
            assert gate.stage_state(root)["status"] == "FRESH"
            start = time.monotonic()
            first = prepare.stage()
            elapsed = time.monotonic() - start
            completed = gate.stage_state(root)
            assert completed["status"] == "PUBLISHED_REQUIRES_ORIGINAL_VERIFY"
            start = time.monotonic()
            repeated = prepare.stage()
            repeat_elapsed = time.monotonic() - start
            assert first == repeated and gate.stage_state(root) == completed
            assert [row["native"] for row in first["candidates"]] == list(gate.PAIR)
            assert all((row["keys"], row["dates"], row["blocks"], row["formula_calls"]) == (79632, 252, 63, 0)
                       and Path(row["owner"]).parent == root for row in first["candidates"])
            staged = manifests(completed)
            bindings = tuple(P.read(Path(row["manifest"]["path"]))["production_binding"] for row in first["candidates"])
            body = root / f"2010_03_{gate.PAIR[1]}" / "TARGETS.json"
            body.write_bytes(body.read_bytes() + b" ")
            corrupted = gate.stage_state(root)
            drift = reject(prepare.stage, "AssertionError")
            assert gate.stage_state(root) == corrupted
            return dict(staging_seconds=elapsed, idempotent_revalidation_seconds=repeat_elapsed,
                        repeated_byte_identical=True, drift_refusal=drift, pinned_scope_files=staged,
                        private_bindings=bindings,
                        exact_candidate_summary=[{k: row[k] for k in ("native", "keys", "dates", "blocks", "formula_calls")}
                                                 for row in first["candidates"]])


def interrupted_stages(reference):
    results = {}
    for case in ("precheck_only", "first_owner_complete", "both_owners_no_publication", "owner_only"):
        with TemporaryDirectory(prefix="private_interruption_", dir=gate.HOME) as work, audit_private(Path(work)):
            root = Path(work) / "owner"
            root.mkdir()
            write, stage = P.write, original.launch.stage
            with shadow(root):
                # Raise at the precise next write. The preceding work uses the real frozen stage functions.
                def cut_write(path, value):
                    if (case == "precheck_only" and path == prepare.PLAN
                            or case == "both_owners_no_publication" and path == prepare.RESULT):
                        raise ValueError("PRIVATE_TEST_INTERRUPTED_AT_" + path.name)
                    return write(path, value)

                def cut_owner(native, item, context):
                    if case == "first_owner_complete" and native == gate.PAIR[1]:
                        raise ValueError("PRIVATE_TEST_INTERRUPTED_BEFORE_SECOND_OWNER")
                    return stage(native, item, context)

                if case == "owner_only":
                    item, context, _ = prepare.frozen_metadata()
                    stage(gate.PAIR[0], item, context)
                else:
                    with patch.object(P, "write", side_effect=cut_write), patch.object(
                        original.launch, "stage", side_effect=cut_owner
                    ):
                        reject(prepare.stage, "PRIVATE_TEST_INTERRUPTED")
                before = gate.stage_state(root)
                assert before["status"] == "PARTIAL_STAGE_PRESERVED_NO_AUTORETRY"
                expected = "PRESERVE_PRIOR_OWNER_ATTEMPT" if case == "owner_only" else "FileNotFoundError"
                rejected = reject(prepare.stage, expected)
                assert gate.stage_state(root) == before
                assert all(value == reference["pinned_scope_files"][native]
                           for native, value in manifests(before).items())
                isolated_owner_rechecks = [prepare.candidate_manifest(int(native))["keys"]
                                           for native in before["owners"]]
                results[case] = dict(partial_material=sorted(before["controls"]),
                                     exact_owners=list(before["owners"]), original_retry_refused=rejected,
                                     preserved_byte_identical=True, reusable_private_owner_keys=isolated_owner_rechecks)
    return results


def provenance_rejections():
    original_plan = P.read(gate.WAVE19 / "FROZEN_PRECHECK.json")
    targets = {int(k): v for k, v in original.launch.E.original.doc(original_plan["frozen_targets"])["targets"].items()}
    retained = P.read(gate.PARTITION)
    other = gate.OWNER.with_name("wave18_next_coverage")
    with TemporaryDirectory(prefix="private_receipts_", dir=gate.HOME) as work, audit_private(Path(work)):
        root = Path(work)
        adjacent = reject(lambda: gate.frozen_order(targets, retained, original_plan, (196419, 196483)),
                          "NEXT_ADJACENT_FROZEN_PAIR_REQUIRED")
        old_sequence = original_plan | {"candidates": [{"native": 195267}, {"native": 195523}]}
        wrong_pair = reject(lambda: gate.frozen_order(targets, retained, old_sequence, gate.PAIR),
                            "EXACT_WAVE19_FIRST_TWO_REQUIRED")
        old = P.pin(other / "MODERATOR_NATIVE_STAGING.json")
        old_ref = reject(lambda: gate.exact_terminal_refs({"wait": old}), "FOREIGN_OR_TEMPORARY_WAVE19_RECEIPT")
        fake = root / "WAIT.json"
        fake.write_text(json.dumps({"source": "ACTUAL_PARENT_WAIT", "native_exit": 0}))
        private_ref = reject(lambda: gate.exact_terminal_refs({"wait": P.pin(fake)}),
                             "FOREIGN_OR_TEMPORARY_WAVE19_RECEIPT")
        linked = root / "NATIVE_WAIT.json"
        linked.symlink_to(fake)
        with patch.object(gate, "WAVE19", root):
            alias = reject(lambda: gate.actual_terminal(), "NONCANONICAL_STAGE_OR_RECEIPT")
        return dict(wrong_adjacent_pair=adjacent, old_wave18_pair=wrong_pair, old_wave18_file=old_ref,
                    temporary_fake_wait=private_ref, symlinked_wait=alias)


def live_preflight():
    started = time.monotonic()
    actual = subprocess.run([sys.executable, "-B", str(gate.HOME / "stage_gate.py"), "preflight"],
                            capture_output=True, text=True, check=False, timeout=45)
    measured = time.monotonic() - started
    status = json.loads(actual.stdout)
    assert (actual.returncode == 75 and status["reason"] in {"WAVE19_ACTUAL_WAIT_PENDING", "WAVE19_SUPPLEMENT_TERMINAL_PENDING"}
            or actual.returncode == 0 and status["status"] in {"READY_FOR_ORIGINAL_STAGE", "STAGED_ORIGINAL_VERIFIED"}), (
                actual.returncode, actual.stdout, actual.stderr)
    return dict(exit=actual.returncode, detail=status, seconds=measured)


def staged_dispatch_boundary():
    with TemporaryDirectory(prefix="private_stage_gate_", dir=gate.HOME) as work, audit_private(Path(work)):
        root = Path(work)
        before = dict(wait=dict(path=str(root / "fixture_WAIT.json")))
        verification = dict(staging={"fixture": True}, candidates=list(gate.PAIR))
        ready = dict(status="READY_FOR_ORIGINAL_STAGE", predecessor=before)
        with (patch.object(gate, "HOME", root),
              patch.dict(os.environ, {"CODEX_THREAD_ID": original.COORDINATOR}),
              patch.object(gate.subprocess, "run") as child):
            for reason in ("WAVE19_ACTUAL_WAIT_PENDING", "WAVE19_SUPPLEMENT_TERMINAL_PENDING"):
                with patch.object(gate, "probe", side_effect=original.Pending(reason)):
                    try:
                        gate.stage_when_ready(0, 1)
                    except original.Pending as error:
                        assert str(error) == reason
                    else:
                        raise AssertionError("PENDING_BOUNDARY_MUST_REMAIN_PENDING")
            with patch.object(gate, "probe", side_effect=ValueError("PARTIAL_STAGE_PRESERVED_NO_AUTORETRY")):
                reject(lambda: gate.stage_when_ready(0, 1), "PARTIAL_STAGE_PRESERVED_NO_AUTORETRY")
            with patch.object(gate, "probe", return_value=dict(status="STAGED_ORIGINAL_VERIFIED")):
                assert gate.stage_when_ready(0, 1)["stage_invoked"] is False
            child.assert_not_called()
            child.return_value = subprocess.CompletedProcess(gate.CMD, 0, json.dumps(verification), "")
            with (patch.object(gate, "probe", return_value=ready), patch.object(gate, "actual_terminal", return_value=before),
                  patch.object(gate, "stage_state", side_effect=[dict(status="FRESH"),
                                                                 dict(status="PUBLISHED_REQUIRES_ORIGINAL_VERIFY")]),
                  patch.object(original.prepare, "verify", return_value=verification)):
                observed = gate.stage_when_ready(0, 1)
            assert observed["stage_invoked"] is True
            child.assert_called_once_with(gate.CMD, cwd=P.ROOT, capture_output=True, text=True,
                                          check=False, timeout=120)
        journal = [json.loads(row) for row in (root / "STAGE_INVOCATIONS.jsonl").read_text().splitlines()]
        assert [row["event"] for row in journal] == ["ORIGINAL_STAGE_INVOCATION", "ORIGINAL_STAGE_RETURN"]
        assert journal[0]["argv"] == gate.CMD and journal[1]["exit"] == 0
        return dict(simulated_dispatch_only=True, no_call_while_waiting_or_partial_or_already_staged=True,
                    only_allowed_argv=gate.CMD, call_attempts=1, timeout_seconds=120, stage_shadow_claim_only=True)


if __name__ == "__main__":
    assert __debug__ and not sys.argv[1:]
    baseline = gate.stage_state(gate.OWNER)
    frozen = gate.check_plan()
    good = real_private_stage()
    cases = interrupted_stages(good)
    rejected = provenance_rejections()
    dispatch = staged_dispatch_boundary()
    actual = live_preflight()
    assert gate.stage_state(gate.OWNER) == baseline
    print(json.dumps(dict(status="PASS_PRIVATE_ONLY_NEXT_PAIR_STAGE_GATE", frozen=frozen,
                          original_private_stage=good, interruptions=cases, provenance_rejections=rejected,
                          live_preflight=actual, dispatch_boundary=dispatch,
                          actual_candidate_state_unchanged=True, actual_stage_invoked=False,
                          production_lock_opened=False, production_slot_written=False, factor_started=False),
                     ensure_ascii=False, indent=2))
