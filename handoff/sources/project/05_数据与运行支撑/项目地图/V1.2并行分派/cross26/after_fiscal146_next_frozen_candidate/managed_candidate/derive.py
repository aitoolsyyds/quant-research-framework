"""Derive the segment 144/152 supervisor from the sealed segment 128/136 source."""

import ast
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "after_fiscal144_next_frozen_candidate/managed_candidate"
PINS = {
    "gate.py": "3bb2a548ab2493b684f5f248250512b31bddd5ccc42229ff82f08956c610d93c",
    "managed.py": "84e76bd1f6db017c22edc125d09062f89114c608ea9715d13dd8cc30a0765b1d",
    "terminal_readback.py": "5e8e159805fc3dccb5ec354eda31de7948041100e83ae4b6dfbdde6ca8359584",
    "verify_private.py": "57555780ba57f6d98c6659cdf46c6de39428fe080a94a8b08d855de7672332b0",
}


def pin(path):
    payload = path.read_bytes()
    return {"path": str(path), "bytes": len(payload), "sha256": sha256(payload).hexdigest()}


def preserved(path, value):
    if path.exists():
        if path.read_text() != value:
            raise ValueError("PRESERVE_EXISTING_CANDIDATE:" + str(path))
    else:
        with path.open("x") as stream:
            stream.write(value)


def derive(name, replacements):
    path = DONOR / name
    if pin(path)["sha256"] != PINS[name]:
        raise ValueError("ORIGINAL_CROSS128_SOURCE_DRIFT:" + name)
    source = path.read_text()
    for old, new in replacements:
        if old not in source:
            raise ValueError("EXACT_CROSS144_REBIND_SITE_CHANGED:" + name + ":" + old)
        source = source.replace(old, new)
    ast.parse(source, filename=name)
    preserved(HERE / name, source)


INERT_TERMINAL = """def check_terminal_scope():
    home = HERE / "_inert_output"
    attempt = HERE / "_inert_attempt"
    completed, proof, comparator = home / "COMPLETED.json", home / "proof.json", home / "validation_output/PARTIAL_CHECK.json"
    phase = attempt / "native" / M.TASK
    protected = {"launch": {"path": str(phase / "compute.launch.json")},
                 "exit": {"path": str(phase / "compute.exit.json")}, "keys": 15392,
                 "offsets": [144, 152], "partial_check": {"path": str(comparator)}}
    fixed = {"independent_samples": 16, "states": {"HELD": 15392}, "differences": 0, "complete": False}
    docs = {completed: {"validated_group": {"proof": {"path": str(proof)},
                                            "check_launch": {"path": str(phase / "check.launch.json")},
                                            "check_exit": {"path": str(phase / "check.exit.json")}}},
            proof: protected, comparator: fixed}
    fake = SimpleNamespace(pin=lambda path: {"path": str(path)},
                           read=lambda ref, expected=None: docs[Path(ref["path"])])
    original = SimpleNamespace(actual_job=lambda *args: None)
    live = M.verify_completed
    replay = FunctionType(live.__code__, live.__globals__ | {"C": fake, "M": original})
    _, refs = replay(None, None, None, completed, attempt)
    G.need(refs["original_partial_check"] == protected["partial_check"], "INERT_TENTH_SEGMENT_TERMINAL_SHAPE")
    fixed["independent_samples"] = 10
    return {"previous_B_count_in_tenth_terminal": refuse(
        lambda: replay(None, None, None, completed, attempt), "EXACT_FIRST_2017_STATE_AND_SAMPLE_SCOPE_REQUIRED")}


"""

def main():
    derive("gate.py", (
        ("read-only ninth segment", "read-only tenth segment"),
        ("1611c984ffced28dff844df452566cb2b705d1d49d8534c5f9bdf0cbdb164659", pin(HERE.parent / "preflight.py")["sha256"]),
        ("EXACT_CROSS128_PREFLIGHT_CHANGED", "EXACT_CROSS144_PREFLIGHT_CHANGED"),
        ("_exact_cross128_preflight", "_exact_cross144_preflight"),
        ('format(part=P.PRE.SEGMENT)\nFUTURE_OWNER', 'format(part=P.PRE.PRE.SEGMENT)\nNINTH_OWNER = P.PRE.OWNER\nFUTURE_OWNER'),
        ("b3db8729f3c6d147077e3f06ca9067354a2cdf6fc52de66a2e90c83a5e530a48", "1286c8e3414f765a4637f20e645bd43e825e3a50e3a13c211f987e0342f77f8e"),
        ("actual_fiscal144_predecessor", "actual_fiscal146_predecessor"),
        ("actual_day09_month36", "actual_day10_month43"),
        ("actual_fiscal55_running", "actual_fiscal56_running"),
        ('"fiscal144": authority', '"fiscal146": authority'),
        ('"day09_month36": pair', '"day10_month43": pair'),
        ("wave34_priority_predecessors", "wave35_priority_predecessors"),
    ))
    gate = pin(HERE / "gate.py")
    release_file = HERE / "PREFLIGHT_RELEASE.json"
    release = {"scope": "cross26.00.2017", "segment": "144_152",
               "status": "SEALED_ORIGINAL_CROSS144_READONLY_GATE", "entry": gate}
    preserved(release_file, json.dumps(release, indent=2) + "\n")
    derive("managed.py", (
        (PINS["gate.py"], gate["sha256"]),
        ("ef45ff97485be635c5351a037123f0fc1b360aee6c1208f74810e9de1e6f3d0a", pin(release_file)["sha256"]),
        ("128_136", "144_152"),
        ('job = queue["jobs"][8]', 'job = queue["jobs"][9]'),
        ("15028, [128, 136], 10,", "15392, [144, 152], 16,"),
        ("[128, 136]", "[144, 152]"),
        ("15028, 10", "15392, 16"),
        ('"fixed_HELD_samples": 10', '"fixed_HELD_samples": 16'),
        ('["independent_samples"] == 10', '["independent_samples"] == 16'),
        ('"HELD": 15028', '"HELD": 15392'),
        ('"keys": 15028', '"keys": 15392'),
        ('"2017-07-07", "2017-07-28"', '"2017-07-31", "2017-08-21"'),
        ('"080_088", "096_104", "112_120", SEGMENT]', '"080_088", "096_104", "112_120", "128_136", SEGMENT]'),
        ('    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)',
         '    retained_ninth = slot["prior_cross26"]["ninth_segment"]["completion"]\n'
         '    ninth_job = M.actual_job(orig, queue, queue["jobs"][8], retained_ninth, P.NINTH_OWNER)\n'
         '    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)'),
        ('seventh_job, eighth_job, job]', 'seventh_job, eighth_job, ninth_job, job]'),
        ('len(result["validated_groups"]) == 9', 'len(result["validated_groups"]) == 10'),
        ("wave34_priority_predecessors", "wave35_priority_predecessors"),
        ("ORIGINAL_WAVE34_FORMAL144_AND_EIGHT_CROSS_RELEASES_VERIFIED", "ORIGINAL_WAVE35_FORMAL146_AND_NINE_CROSS_RELEASES_VERIFIED"),
        ("WAIT_FOR_REAL_WAVE34_FORMAL144_AND_RELEASE", "WAIT_FOR_REAL_WAVE35_FORMAL146_AND_RELEASE"),
    ))
    derive("terminal_readback.py", (
        ("128_136", "144_152"),
        ("15028,10,False,0", "15392,16,False,0"),
        ('"structure_keys":15028,"fixed_HELD_samples":10', '"structure_keys":15392,"fixed_HELD_samples":16'),
        ('["refs"]["fiscal144"]', '["refs"]["fiscal146"]'),
        ("WAVE34_FISCAL144_READBACK", "WAVE35_FISCAL146_READBACK"),
        ("wave34_fiscal_", "wave35_fiscal_"),
    ))
    derive("verify_private.py", (
        ("Cross128", "Cross144"),
        ("128_136", "144_152"),
        ('queue["jobs"][:8]', 'queue["jobs"][:9]'),
        ("15028, 10, [128, 136]", "15392, 16, [144, 152]"),
        ("NINTH_FROZEN_ROW_CHANGED", "TENTH_FROZEN_ROW_CHANGED"),
        ("queue['jobs'][7], retained_eighth, P.EIGHTH_OWNER", "queue['jobs'][8], retained_ninth, P.NINTH_OWNER"),
        ("len(result['validated_groups']) == 9", "len(result['validated_groups']) == 10"),
        ("CROSS128_NO_NUMERIC_BODY", "CROSS144_NO_NUMERIC_BODY"),
        ("wave34_priority_predecessors", "wave35_priority_predecessors"),
        ("pending_formal144", "pending_formal146"),
        ("WAIT_FOR_REAL_WAVE34_FORMAL144_AND_RELEASE", "WAIT_FOR_REAL_WAVE35_FORMAL146_AND_RELEASE"),
        ("actual_fiscal55_running", "actual_fiscal56_running"),
        ('        eighth = report["actual_cross26_previous"]["eighth_segment"]\n        seventh = report["actual_cross26_previous"]["seventh_segment"]',
         '        ninth = report["actual_cross26_previous"]["ninth_segment"]\n        eighth = report["actual_cross26_previous"]["eighth_segment"]'),
        ('wrong_scope = eighth | {"native_terminal": seventh["native_terminal"]}', 'wrong_scope = ninth | {"native_terminal": eighth["native_terminal"]}'),
        ("replace_cross112_by_cross096", "replace_cross128_by_cross112"),
        ("actual_day09_month36", "actual_day10_month43"),
        ("WAVE34_SELECTED_REAL_PARENT_ADMISSION_OR_ANCESTRY_CHANGED", "WAVE35_SELECTED_REAL_PARENT_ADMISSION_OR_ANCESTRY_CHANGED"),
        ("from types import SimpleNamespace", "from types import FunctionType, SimpleNamespace"),
        ('def main():', INERT_TERMINAL + 'def main():'),
        ('    terminal, terminal_status = T.readback()', '    cases.update(check_terminal_scope())\n    terminal, terminal_status = T.readback()'),
        ("ORIGINAL_CROSS128_ARCHIVE_AND_INERT_SUPERVISOR_VERIFIED", "ORIGINAL_CROSS144_ARCHIVE_AND_INERT_SUPERVISOR_VERIFIED"),
    ))


if __name__ == "__main__":
    main()
