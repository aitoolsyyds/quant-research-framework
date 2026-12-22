"""Exercise the existing 195180 original A adapter preview without computing or opening any payload."""
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from read_partial import HISTORY, checked, guard, metadata, need, read


def load(path, digest, label):
    need(metadata(path)[0]["sha256"] == digest, "EXACT_PREVIOUS_CANDIDATE_SOURCE_CHANGED:" + str(path))
    spec = spec_from_file_location(label, path)
    module = module_from_spec(spec)
    sys.modules[label] = module
    spec.loader.exec_module(module)
    return module


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "USE_ORIGINAL_ISOLATED_RUNTIME")
    sys.addaudithook(guard)
    source = HISTORY / "195180_2013_original_witness_candidate"
    known_wiring, report = read(source / "WIRING_READBACK.json")
    need(known_wiring["sha256"] == "772ffe95c78ed4ad2966ea473461a65effa2518a740169594fa107b1efc47db2",
         "PRIOR_ACTUAL_WIRING_RECEIPT_CHANGED")
    wrapper = load(source / "resume_adapter.py", "e56982d8be747a2215f6a1e9c67967ab2f0acea699b23efe2bc43ba4ef346ec3",
                   "_prior_195180_adapter_preview")
    scope, binding, plan, measured = wrapper.bundle()
    authority = wrapper.current_authority(scope, binding)
    waiting = checked(report["actual_wait"])
    need(waiting["source"] == "ACTUAL_PARENT_WAIT" and waiting["native_exit"] == 0 and
         report["scope"] == plan["scope"] and report["formal_credit"] == 0, "EXACT_ORIGINAL_WITNESS_WAIT_CHANGED")
    adapter = load(Path(report["source"]["path"]), report["source"]["sha256"], "_original_2013_A_preview")
    events = []
    configured = wrapper.wired_A(adapter, authority, events, preview=True)
    need(callable(configured.compute) and not events and (plan["missing_offsets"], plan["missing_keys"]) ==
         ([12, 8, 4, 0], 5056), "ORIGINAL_A_PREVIEW_ATTEMPTED_CALCULATION_OR_BOUNDARY_CHANGED")
    print(json.dumps({"status": "ACTUAL_ORIGINAL_195180_A_WIRING_RECHECKED_WITHOUT_PAYLOAD",
                      "scope": plan["scope"], "retained_old_blocks": len(plan["old_offsets"]),
                      "retained_old_keys": plan["old_keys"], "missing_offsets": plan["missing_offsets"],
                      "remaining_new_keys": plan["missing_keys"], "existing_authority": authority,
                      "previous_actual_witness_wait": report["actual_wait"], "original_adapter": report["source"],
                      "frozen_yearly_B_keys": plan["frozen_observation_keys"], "frozen_numeric_B_samples": plan["original_b_fixed_samples"],
                      "production_authorized_here": False, "production_lock_opened": False, "production_started": False,
                      "formal_credit": 0}, ensure_ascii=False, indent=2))
