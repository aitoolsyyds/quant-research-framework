"""Retarget the exact accepted Cross096 scheduler and independent terminal reader."""
import ast
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
OLD = HERE.parents[1] / "wave23_2017_00_096_104_readonly_candidate/managed_candidate"
PINS = {
    "managed.py": "91de0ef14432e26ddc26a9595dc649f6c3bd6566591f647036d0f2033ea1d3eb",
    "terminal_readback.py": "7aff1319b0959289d3c55d4f4919bdc8c69a9718ca989bec0dc2d55af7974210",
    "donor.py": "90df86d04a3b1d8aef8382648c07b51ebda3549572d4cb0c8b8dda45a4054c08",
}
GATE_SHA = "a47138ae8a50fd151ad1f60289971e454c8dde965c6503d8d2e3b344d9bfc25a"
RELEASE_SHA = "f9771393216e65513c87006ae54742ed782a7a2b09602f5ae95ce2436944b287"
EDITS = {
    "managed.py": (
        ("096_104", "112_120", 4),
        ("7253b3789e8c2ca81b158d6ac94b7ba337d05b4c799b3dbfa72af076f69d4ba4", GATE_SHA, 1),
        ("e198ca6da64399f3bc14a84b19aa740e738d920afa9d3a8f7d11f81044a6e321", RELEASE_SHA, 1),
        ('job = queue["jobs"][6]', 'job = queue["jobs"][7]', 1),
        ("[96, 104]", "[112, 120]", 2),
        ('"2017-05-22", "2017-06-13"', '"2017-06-14", "2017-07-06"', 1),
        ("15392", "15028", 7),
        ('"048_056", "064_072", "080_088", SEGMENT]', '"048_056", "064_072", "080_088", "096_104", SEGMENT]', 1),
        ('[prefix, middle, previous_job, fourth_job, fifth_job, sixth_job, job]',
         '[prefix, middle, previous_job, fourth_job, fifth_job, sixth_job, seventh_job, job]', 1),
        ('    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)',
         '    retained_seventh = slot["prior_cross26"]["seventh_segment"]["completion"]\n'
         '    seventh_job = M.actual_job(orig, queue, queue["jobs"][6], retained_seventh, P.SEVENTH_OWNER)\n'
         '    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)', 1),
        ('len(result["validated_groups"]) == 7', 'len(result["validated_groups"]) == 8', 1),
        ("wave32_priority_predecessors", "wave33_priority_predecessors", 2),
        ("ORIGINAL_WAVE32_FORMAL140_AND_SIX_CROSS_RELEASES_VERIFIED", "ORIGINAL_WAVE33_FORMAL142_AND_SEVEN_CROSS_RELEASES_VERIFIED", 1),
        ("WAIT_FOR_REAL_WAVE32_FORMAL140_AND_RELEASE", "WAIT_FOR_REAL_WAVE33_FORMAL142_AND_RELEASE", 1),
    ),
    "terminal_readback.py": (
        ("096_104", "112_120", 6),
        ("15392,18,False,0", "15028,18,False,0", 1),
        ('"structure_keys":15392,"fixed_HELD_samples":18', '"structure_keys":15028,"fixed_HELD_samples":18', 1),
        ('["refs"]["fiscal140"]', '["refs"]["fiscal142"]', 1),
        ("WAVE32_FISCAL140_READBACK", "WAVE33_FISCAL142_READBACK", 1),
        ("wave32_fiscal_", "wave33_fiscal_", 2),
    ),
}


def exact(path):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != PINS[path.name]:
        raise ValueError("ORIGINAL_CROSS096_SOURCE_CHANGED:" + path.name)
    return raw


def expanded_original(filename):
    path = OLD / filename
    variable = "_code" if filename == "managed.py" else "_CODE"
    tree = ast.parse(exact(path))
    final = tree.body.pop()
    expected = f"exec(compile({variable}, __file__, 'exec'), globals())"
    if not isinstance(final, ast.Expr) or ast.unparse(final.value) != expected:
        raise ValueError("ORIGINAL_CROSS096_WRAPPER_SHAPE_CHANGED:" + filename)
    exact(OLD / "donor.py")
    scope = {"__file__": str(path)}
    exec(compile(tree, str(path), "exec"), scope)
    return scope[variable]


if __name__ == "__main__":
    for name, edits in EDITS.items():
        text = expanded_original(name)
        for before, after, count in edits:
            hits = text.count(before)
            if hits != count:
                raise ValueError(f"EXACT_CROSS112_REBIND_SITE_CHANGED:{name}:{before}:{hits}/{count}")
            text = text.replace(before, after)
        ast.parse(text, filename=name)
        target = HERE / name
        if target.is_file():
            if target.read_text() != text:
                raise ValueError("PRESERVE_EXISTING_CANDIDATE:" + name)
        else:
            with target.open("x") as stream:
                stream.write(text)
