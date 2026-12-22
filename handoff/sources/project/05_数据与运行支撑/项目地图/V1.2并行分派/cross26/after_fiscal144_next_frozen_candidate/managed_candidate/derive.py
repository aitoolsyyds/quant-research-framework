"""Derive the next exact scope from the actual Cross112 supervisor and terminal reader."""
import ast
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "after_fiscal142_next_frozen_candidate/managed_candidate"
SCOPE, SEGMENT = "cross26.00.2017", "128_136"
PINS = {"managed.py": "e1b23fb33112bfb66c140b62d5c8fb99d737732d0aece45d329f715aea3aa0b1",
        "terminal_readback.py": "fe68b50270db7ce37d37d91629573e99581b9e03b3b324711548f4153676db2c"}


def pin(path):
    body = path.read_bytes()
    return {"path": str(path), "bytes": len(body), "sha256": sha256(body).hexdigest()}


def preserve(path, text):
    if path.exists():
        if path.read_text() != text:
            raise ValueError("PRESERVE_EXISTING_CANDIDATE:" + path.name)
    else:
        with path.open("x") as stream:
            stream.write(text)


def main():
    gate = pin(HERE / "gate.py")
    release = {"scope": SCOPE, "segment": SEGMENT, "status": "SEALED_ORIGINAL_CROSS128_READONLY_GATE", "entry": gate}
    release_path = HERE / "PREFLIGHT_RELEASE.json"
    preserve(release_path, json.dumps(release, indent=2) + "\n")
    replacements = {
        "managed.py": (
            ("112_120", SEGMENT, 4),
            ("a47138ae8a50fd151ad1f60289971e454c8dde965c6503d8d2e3b344d9bfc25a", gate["sha256"], 1),
            ("f9771393216e65513c87006ae54742ed782a7a2b09602f5ae95ce2436944b287", pin(release_path)["sha256"], 1),
            ('job = queue["jobs"][7]', 'job = queue["jobs"][8]', 1),
            ("[112, 120]", "[128, 136]", 2),
            (', 18', ', 10', 3),
            ('"fixed_HELD_samples": 18', '"fixed_HELD_samples": 10', 2),
            ('["independent_samples"] == 18', '["independent_samples"] == 10', 1),
            ('"2017-06-14", "2017-07-06"', '"2017-07-07", "2017-07-28"', 1),
            ('"080_088", "096_104", SEGMENT]', '"080_088", "096_104", "112_120", SEGMENT]', 1),
            ('    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)',
             '    retained_eighth = slot["prior_cross26"]["eighth_segment"]["completion"]\n'
             '    eighth_job = M.actual_job(orig, queue, queue["jobs"][7], retained_eighth, P.EIGHTH_OWNER)\n'
             '    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)', 1),
            ('seventh_job, job]', 'seventh_job, eighth_job, job]', 1),
            ('len(result["validated_groups"]) == 8', 'len(result["validated_groups"]) == 9', 1),
            ("wave33_priority_predecessors", "wave34_priority_predecessors", 2),
            ("ORIGINAL_WAVE33_FORMAL142_AND_SEVEN_CROSS_RELEASES_VERIFIED", "ORIGINAL_WAVE34_FORMAL144_AND_EIGHT_CROSS_RELEASES_VERIFIED", 1),
            ("WAIT_FOR_REAL_WAVE33_FORMAL142_AND_RELEASE", "WAIT_FOR_REAL_WAVE34_FORMAL144_AND_RELEASE", 1),
        ),
        "terminal_readback.py": (
            ("112_120", SEGMENT, 6),
            ("15028,18,False,0", "15028,10,False,0", 1),
            ('"structure_keys":15028,"fixed_HELD_samples":18', '"structure_keys":15028,"fixed_HELD_samples":10', 1),
            ('["refs"]["fiscal142"]', '["refs"]["fiscal144"]', 1),
            ("WAVE33_FISCAL142_READBACK", "WAVE34_FISCAL144_READBACK", 1),
            ("wave33_fiscal_", "wave34_fiscal_", 2),
        ),
    }
    for name, edits in replacements.items():
        original = DONOR / name
        if pin(original)["sha256"] != PINS[name]:
            raise ValueError("EXACT_CROSS112_SOURCE_DRIFT:" + name)
        body = original.read_text()
        for before, after, count in edits:
            if body.count(before) != count:
                raise ValueError(f"EXACT_CROSS128_REBIND_SITE_CHANGED:{name}:{before}:{body.count(before)}/{count}")
            body = body.replace(before, after)
        ast.parse(body, filename=name)
        preserve(HERE / name, body)


if __name__ == "__main__":
    main()
