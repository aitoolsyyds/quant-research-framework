"""Materialize the scope changes against the last accepted joint controller, without running it."""
import ast
from hashlib import sha256
from pathlib import Path
from types import ModuleType

HERE = Path(__file__).resolve().parent
PRIOR = HERE.parents[2] / "after_day906_month664_original_queue_candidate/managed_wiring"
SEALED = "6ac62fe023617ef7c03c9186f93da631cd30e1389214fe1671ef563d524880be"


def checked(path, expected):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != expected:
        raise ValueError("ORIGINAL_DAILY04_MONTH43_SOURCE_CHANGED:" + str(path))
    return raw


def replace(raw, before, after, count=1):
    if raw.count(before) != count:
        raise ValueError("ORIGINAL_PAIR_SCOPE_ADAPTATION_SITE_CHANGED:" + before)
    return raw.replace(before, after)


def sources():
    import json
    release = json.loads(checked(PRIOR / "NATIVE_WIRING_RELEASE.json", SEALED))

    def source(name):
        return checked(PRIOR / name, release["members"][name]["sha256"]).decode()

    loader = ModuleType("_original_joint_scope_expander")
    loader.__file__ = str(PRIOR / "borrow.py")
    exec(compile(source("borrow.py"), loader.__file__, "exec"), vars(loader))

    def old(name):
        full = loader.source(name)
        call, = [row.value for row in ast.parse(source(name)).body if isinstance(row, ast.Expr)
                 and isinstance(row.value, ast.Call) and getattr(row.value.func, "id", None) == "bind"]
        for before, after in ast.literal_eval(call.args[2]) if len(call.args) > 2 else ():
            full = replace(full, before, after)
        return full

    contract = old("contract.py")
    for before, after, count in (
        ("MONTHLY = HERE.parents[1]", "MONTHLY = HERE.parents[2]", 1),
        ('"other39-daily6.04.2024", "month61.43.2018"', '"other39-daily6.05.2024", "month61.29.2019"', 1),
        ("202101.202102", "202103.202104", 1),
        ('["202101", "202102"]', '["202103", "202104"]', 1),
        ("fiscal/wave29_next_frozen_candidate", "fiscal/wave30_202103_202104_readonly_candidate", 1),
        ('ROOT / "因子研究与量化选股/V1.2全量验收/daily6_after_cross048_04_2024_run_001"', "BRANCHES / DAY", 1),
        ("61818", "59868", 2), ("1298", "1233", 1), ("25010", "26169", 1),
        ('"borrow.py"', '"build_sources.py"', 1),
        ("wave27_launcher", "wave30_launcher", 3),
        ("EXACT_DAY04_MONTH43_PAIR_INPUTS", "EXACT_DAY05_MONTH29_PAIR_INPUTS", 1),
    ):
        contract = replace(contract, before, after, count)

    controller = old("controller.py")
    for before, after, count in (
        ("RUN_DAILY04_2024_AND_MONTH43_2018_AFTER_FISCAL134", "RUN_DAILY05_2024_AND_MONTH29_2019_AFTER_FISCAL136_AND_CROSS064_072", 1),
        ("wave27_handoff", "wave30_handoff", 1), ("fiscal134", "fiscal136", 1),
    ):
        controller = replace(controller, before, after, count)
    controller = replace(controller, '    need(re.fullmatch(r"[A-Za-z0-9_-]{1,55}", name) is not None, "EXACT_JOB_NAME")',
                                     '    need(name == "day05-month29-after-cross064-072", "EXACT_JOB_NAME")')
    # Every production route keeps the inherited parent/slot checks. Preflight can run before any staged file exists.
    native = replace(old("native.py"), "FROZEN, DAY, 61818, 72", "FROZEN, DAY, 59868, 72")
    native = replace(native, "SCOPE=MONTH, YEAR=2018, BUCKET=43", "SCOPE=MONTH, YEAR=2019, BUCKET=29")
    release_source = source("release.py")
    for before, after, count in (
        ("61818, 72", "59868, 72", 1), ("25010, 1464", "26169, 1464", 1),
        ("ACTUAL_PAIR_DAY04_MONTH43_RELEASED", "ACTUAL_PAIR_DAY05_MONTH29_RELEASED", 1),
        ("wave27_handoff", "wave30_handoff", 2),
    ):
        release_source = replace(release_source, before, after, count)

    prepare = source("prepare_pair.py")
    for before, after, count in (
        ('== 201', '== 202', 1), ("DAY04_MONTH43", "DAY05_MONTH29", 1),
        ("fiscal134", "fiscal136", 1), ("WAVE27", "WAVE30", 2), ("wave27_launcher", "wave30_launcher", 1),
    ):
        prepare = replace(prepare, before, after, count)

    gate = source("fiscal_gate.py")
    gate = replace(gate,
        'HERE.parent.parent / "daily_month_next_after_cross032_040_candidate/adoption_candidate/FINAL_READBACK.json"',
        'HERE.parents[2] / "after_day906_month664_original_queue_candidate/managed_wiring/adoption_candidate/FINAL_READBACK.json"')
    gate = replace(gate, 'PREVIOUS_SHA = "519f9febb3f95ff86a46acab1acd7d3e6e428788f819e622ac4156f0f51f92ea"',
                        'PREVIOUS_SHA = "84b2a83bb462546cea123bea7105039f9e86626b7a6873427387d08b17a50b96"')
    start, end = gate.index("CROSS = "), gate.index("FISCAL_FINAL = ")
    gate = gate[:start] + '''CROSS = LANES / "cross26/wave21_2017_00_064_072_readonly_candidate/managed_candidate"
CROSS_BOARD = CROSS / "attempt-001"
CROSS_CODE = {
    "terminal_readback_v2.py": "6ab309d860c440d1ffdc830f8d3cb3457227abe3d41c82b27485d1e9c55aab81",
    "managed.py": "acb483fd573fe54248a9cb22cccf7fae7d2dea9aec44faee4db94fdbc33ed40b",
    "preflight.py": "d5ced7e9704848a3f0a4bff76174767228b3b5cb9d088970db80723fef7af6b3",
}
FISCAL_FINAL_SHA = "645f1ecea777262b47e29b5821170cda88153013495c3c543282c58ea2f785bc"
''' + gate[end:]
    gate = replace(gate, 'BASE = {DAILY: [906, 54092922], MONTHLY: [664, 19121914]}',
                        'BASE = {DAILY: [907, 54154740], MONTHLY: [665, 19146924]}')
    gate = replace(gate, 'PROJECTION = {DAILY: [907, 54154740], MONTHLY: [665, 19146924]}',
                        'PROJECTION = {DAILY: [908, 54214608], MONTHLY: [666, 19173093]}')
    gate = replace(gate, 'other39-daily6.03.2024", "month61.36.2018', 'other39-daily6.04.2024", "month61.43.2018')
    gate = gate.replace("WAVE29", "WAVE30").replace("Wave29", "Wave30").replace("wave29_", "wave30_")
    gate = gate.replace("CROSS048_056", "CROSS064_072").replace("CROSS048", "CROSS064").replace('"048_056"', '"064_072"')
    gate = gate.replace("DAILY04_MONTH43", "DAILY05_MONTH29").replace("FORMAL134", "FORMAL136").replace("FISCAL134", "FISCAL136")
    gate = gate.replace("fiscal134", "fiscal136").replace("wave27_handoff", "wave30_handoff")
    gate = gate.replace("202101", "202103").replace("202102", "202104").replace("861516", "910116").replace("16224", "15808")
    gate = replace(gate, "FISCAL_COUNTS = (134, 51782490)", "FISCAL_COUNTS = (136, 52692606)")
    gate = replace(gate, "(132, 50920974)", "(134, 51782490)")
    gate = replace(gate, 'need(final["status"] == "WAVE30_FISCAL136_READBACK"', 'need(formal_ref["sha256"] == FISCAL_FINAL_SHA and final["status"] == "WAVE30_FISCAL136_READBACK"')
    gate = replace(gate, "EXACT_WAVE30_FORMAL_134_REQUIRED", "EXACT_WAVE30_FORMAL_136_REQUIRED")
    gate = replace(gate, "CROSS26_2017_00_048_056", "CROSS26_2017_00_064_072")
    start, end = gate.index('    command = [sys.executable'), gate.index('\n\ndef custody(')
    gate = gate[:start] + '''    completed = CROSS_BOARD / "NATIVE_TERMINAL_READBACK.json"
    if not completed.is_file():
        wait_path = CROSS_BOARD / "WAIT.json"
        if wait_path.is_file():
            wait = read_pin(pin(wait_path))
            need(wait["scope"] == "cross26.00.2017" and wait["segment"] == "064_072"
                 and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]),
                 "CROSS064_072_ACTUAL_NONZERO_OR_FOREIGN_PARENT_PRESERVE")
        raise Pending("WAIT_ACTUAL_CROSS064_072_PARENT_A_B_AND_SAME_INODE_RELEASE")
    proof_path = CROSS / "controller_after_fiscal136_001/INDEPENDENT_TERMINAL_READBACK_V2.json"
    if not proof_path.is_file():
        raise Pending("WAIT_ACTUAL_CROSS064_INDEPENDENT_V2_READBACK")
    proof = pin(proof_path)
    need(proof["sha256"] == "cdcd6c007b7971188c1eb5efaceb51ce2409d0d56d0c1faff72f36509202f5d8",
         "CROSS064_072_INDEPENDENT_V2_READBACK_CHANGED")
    report = exact(proof_path, proof)
    return validate_cross(report, upstream, lock) | {
        "reader": sources["terminal_readback_v2.py"], "independent_readback": proof}
''' + gate[end:]
    gate = replace(gate, 'and terminal["native_phases"] == report["actual_original_AB"]',
        '''and terminal["native_phases"] == report["actual_original_AB"]
         and (terminal["keys"], terminal["fixed_HELD_samples"], terminal["full_bucket_year"], terminal["formal_credit"])
         == (15808, 15, False, 0)
         and release["parent_wait"] == terminal["native_wait"] and release["result"] == terminal["result"]
         and same_released_inode(release, lock)''')

    return {"contract.py": contract, "controller.py": controller, "native.py": native,
            "month_adapter.py": old("month_adapter.py"), "release.py": release_source,
            "prepare_pair.py": prepare, "fiscal_gate.py": gate}


if __name__ == "__main__":
    for name, content in sources().items():
        ast.parse(content, filename=name)
        output = HERE / name
        if output.exists():
            if output.read_text() != content:
                raise ValueError("PRESERVE_DIFFERENT_CANDIDATE:" + name)
        else:
            with output.open("x") as stream:
                stream.write(content)
