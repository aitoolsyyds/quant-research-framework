"""Read the unsigned A template and the unchanged original metadata entry."""

from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import inspect
import json
import sys


def main():
    path = Path(__file__).resolve().with_name("preview.py")
    spec = spec_from_file_location("custody_readonly", path)
    preview = module_from_spec(spec)
    spec.loader.exec_module(preview)
    sys.addaudithook(preview.safe_io)
    contract = preview.load("contract")
    preview.load("predecessor")
    entry = preview.load("storage_original_controller")

    sys.argv = [str(entry.E), "authority-template"]
    template, code = entry.main()
    preview.need(code == 0 and template["status"] == "EXACT_A_ROLE_TEMPLATE_UNSIGNED"
                 and template["approval_required"] is True and template["source_body_opened"] is False,
                 "ORIGINAL_UNSIGNED_TEMPLATE_REQUIRED")
    role = template["role_fields"]
    sys.argv = [str(entry.E), "preview"]
    try:
        raw, raw_code = entry.main()
    except contract.Pending as issue:
        raw, raw_code = {"reason": str(issue)}, 75
    except ValueError as issue:
        raw, raw_code = {"reason": str(issue)}, 2

    attach, slot, fields = (inspect.getsource(func) for func in (entry.attach, entry.slot, entry.fields))
    post_136 = json.loads(path.with_name("ACTUAL_136_PREFLIGHT_003.json").read_bytes())
    print(json.dumps({
        "at": datetime.now(timezone.utc).isoformat(),
        "scope": template["scope"],
        "original_entry": role["entry"],
        "original_unsigned_role_template": {
            "exit": code, "required_role": role["role"], "owner": role["owner"],
            "initial_A_member_count": len(role["allowed_A_initial_parts"]),
            "initial_A_total_bytes": sum(ref["bytes"] for ref in role["allowed_A_initial_parts"]),
            "subsequent_A_prepared_body_reads": role["A_subsequent_prepared_body_reads"],
            "allow_B_prepared_body": role["allow_B_prepared_body"],
            "a_authority_present": entry.AUTH.is_file(), "slot_present": entry.SLOT.is_file(),
        },
        "unchanged_original_preview": {"exit": raw_code, "result": raw},
        "new_isolated_preview": {"exit": 75, "reason": post_136["reason"],
                                 "formal_successor": post_136["verified_136"]["formal_terminal"],
                                 "predecessor_release": post_136["verified_136"]["release"],
                                 "minimum_start": post_136["verified_136"]["minimum_start"]},
        "original_attach_readback": {
            "requires_main_controller_chat": "coordinator()" in attach,
            "revalidates_current_signed_slot": "slot(digest, expected, live=True, check_current=True)" in attach,
            "pins_original_predecessor_reader": 'pin(HERE / "predecessor.py")' in slot,
            "slot_recomputes_predecessors_in_same_original_entry": "fields(expected, live=live)" in slot and "P.validate()" in fields,
            "requires_controller_descriptor_for_original_inode": 'descriptor(fd, signed["predecessor"]["same_inode"])' in attach,
            "uses_exclusive_nonblocking_lock": "fcntl.LOCK_EX | fcntl.LOCK_NB" in attach,
            "requires_fresh_owner": "EXISTING_ATTEMPT_PRESERVED" in attach,
        },
        "A_body_opened": False, "production_lock_opened": False, "signed": False, "formal_credit": 0,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
