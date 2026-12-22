"""Read-only Cross26 2017/00 ninth frozen segment and actual predecessor custody."""
import argparse
import ast
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shutil
import sys
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PRIOR = HERE.with_name("after_fiscal142_next_frozen_candidate")
PREVIOUS = PRIOR / "managed_candidate"
PAIR = LANES / "monthly/after_day910_month668_cross112_candidate"
PAIR_RUN = PAIR / "managed_candidate/controller_runs/day09-month36-after-cross112-120"
PAIR_FINAL = PAIR / "adoption_candidate/FINAL_READBACK.json"
FISCAL = LANES / "fiscal/after_fiscal142_next_frozen_candidate"
ATTEMPT = FISCAL / "managed_candidate/attempt-001"
FISCAL_BOARD, FISCAL_RUN = ATTEMPT / "controller_launch", ATTEMPT / "run-001"
DRIVER = ATTEMPT.parent / "managed.py"
FINAL = FISCAL / "adoption_candidate/FINAL_READBACK.json"
PUBLISHER = FINAL.with_name("adopt.py")
QUEUED_SCOPE, SEGMENT = "cross26.00.2017", "128_136"
PLAN_SHA = "dc13b52278e998d67a92f39cc21ab43b72da728213d4e589875a53c412358f59"
INDEPENDENT = PREVIOUS / "controller_after_fiscal142_001/INDEPENDENT_TERMINAL_READBACK.json"
INDEPENDENT_SHA = "25e96f552c141338038ed42daf5168a2d3133f3a9e90c896ba7c7da4e9e12fd4"
FISCAL_SCOPE, PERIODS = "fiscal162.202111.202112", ["202111", "202112"]
FISCAL_TOTAL = (144, 56_659_500)
FISCAL_KEYS, FISCAL_SAMPLES = 1_029_672, 5_832
PAIR_SCOPES = ["other39-daily6.09.2024", "month61.36.2019"]
PAIR_AXES = ((911, 54_396_804), (669, 19_252_637))
WAITING = "WAIT_ACTUAL_WAVE34_FISCAL144_TERMINALS_AND_FORMAL"
FISCAL_OK = "ORIGINAL_WAVE34_FORMAL144_AND_EIGHT_CROSS_RELEASES_VERIFIED"


def load(path, digest, name):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("EXACT_ACCEPTED_CODE_DRIFT:" + path.name)
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


PRE = load(PRIOR / "preflight.py", "093deb4c5f79b074abdf67e9ce316807687743ea6f06a07d49fc336f6583a354",
           "_approved_cross112_preflight")
OLD = load(PRE.HISTORICAL / "gate.py", PRE.OLD_GATE_SHA, "_approved_cross096_archive")
PREFIX = [*PRE.PREFIX, PRE.SEGMENT]
OWNER = OLD.R.R.OWNER_ROOT / OLD.R.R.OWNER_PATTERN.format(part=SEGMENT)
NEED, PIN, READ, SEALED = OLD.need, OLD.pin, OLD.exact, OLD.sealed


def fence(event, args):
    if event == "open" and not isinstance(args[0], int):
        suffix = Path(os.fsdecode(args[0])).suffix.lower()
        NEED(suffix not in {".npz", ".npy", ".parquet", ".gz", ".zip", ".zst", ".arrow", ".csv"},
             "CROSS128_NO_NUMERIC_BODY")
    OLD.fence(event, args)


def frozen_manifest():
    manifest = PRE.pin_source_function(OLD.original_manifest, (
        ('[*PREFIX, SEGMENT, "112_120"]', '[*PREFIX, SEGMENT, "144_152"]', 1),
        ('"next_segment": "112_120"', '"next_segment": "144_152"', 1),
        ("[96, 104]", "[128, 136]", 2),
        ("15392, 18", "15028, 10", 2),
        ('"2017-05-22", "2017-06-13", 18', '"2017-07-07", "2017-07-28", 10', 1),
        ("len(witnesses) == 18", "len(witnesses) == 10", 1),
        ("plans[5]", "plans[7]", 2),
        ('"96": days[:8], "104": days[8:]', '"128": days[:8], "136": days[8:]', 1),
        ('"ordinal": 7', '"ordinal": 9', 1),
        ("SEVENTH_QUEUE", "NINTH_QUEUE", 1),
        ("ORIGINAL_096", "ORIGINAL_128", 3),
    ), SEGMENT=SEGMENT, PREFIX=PREFIX, PLAN_SHA=PLAN_SHA, FUTURE_OWNER=OWNER)()
    days = manifest["exact_segment"]["exact_dates"]
    original_plan = READ(manifest["original_plan"])
    request = READ(original_plan["request"])
    calendar = READ(request["input"]["calendar"])["calendar"]
    endpoints = [row["period_id"] for row in calendar if request["scope"]["first"] <= row["period_id"] <= request["scope"]["last"]]
    NEED(len(endpoints) == 251 and endpoints[128:144] == days,
         "EXACT_ORIGINAL_XNAS_OFFSET_AND_DATES_REQUIRED")
    manifest["original_calendar"] = request["input"]["calendar"]
    manifest["offset_interval"] = [128, 144]
    manifest["preceding_calendar_day"] = endpoints[127]
    manifest["fixed_samples_by_offset"] = [sum(row["key"][0] in block for row in manifest["fixed_original_HELD_samples"])
                                          for block in manifest["exact_segment"]["date_blocks"].values()]
    return manifest


def retained_prefix(frozen, inode):
    previous = PRE.retained_prefix(OLD, inode, frozen)
    final = SEALED(PRE.FINAL, "a9a42e69387c17fdc6ad89f0f1217e8e10f0fea6072ff406aa31bfc3c0324121")
    formal = READ(final)
    fiscal = {"formal": final, "same_inode_release": formal["same_inode_release"], "formal_at": formal["at"]}
    path = PAIR / "custody.py"
    SEALED(path, "e272819bb2aad0b3aeb11e8733474a6a78d794a072c0ab3b6d319d2b825536e6")
    source = path.read_text()
    reader = next(n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == "terminal_reader")
    binding = {"PRIOR": PAIR.with_name("next_after_day909_month667_candidate"), "ATTEMPT": PREVIOUS / "attempt-001",
               "CROSS": PREVIOUS, "READER_SHA": "fe68b50270db7ce37d37d91629573e99581b9e03b3b324711548f4153676db2c",
               "OLD_RECEIVER_SHA": "4251a395de72ded20d567dfda8fd972bacbc24240e07bac9ce0de74a83d10ece",
               "ast": ast, "Path": Path}
    exec(compile(ast.get_source_segment(source, reader), str(path), "exec"), binding)
    gate = SimpleNamespace(**(vars(OLD) | {"SEGMENT": PRE.SEGMENT}))
    eighth, code = binding["terminal_reader"](SEALED)(gate, fiscal, inode, INDEPENDENT, INDEPENDENT_SHA)
    terminal_ref = SEALED(PREVIOUS / "attempt-001/NATIVE_TERMINAL_READBACK.json",
                          "61bfbd683ec1c9616c01d236f5516e648a5111b2d908dd8e7db32c74eec8cec3")
    terminal = READ(terminal_ref)
    owner = OLD.R.R.OWNER_ROOT / OLD.R.R.OWNER_PATTERN.format(part=PRE.SEGMENT)
    done = OLD.at_path(terminal["completion"], owner / "COMPLETED.json")
    partial = OLD.at_path(eighth["actual_AB"]["original_partial_check"], owner / "validation_output/PARTIAL_CHECK.json")
    NEED(code == 0 and eighth["native_terminal"] == terminal_ref and terminal["completion"] == READ(eighth["same_inode_release"])["completion"]
         and done["validated_group"]["proof"]["path"].startswith(str(owner) + "/")
         and partial["complete"] is False and partial["differences"] == 0
         and (partial["full_keys"], partial["independent_samples"], partial["states"]) == (15028, 18, {"HELD": 15028}),
         "EXACT_EIGHTH_ORIGINAL_PARTIAL_AND_RELEASE_MISMATCH")
    OLD.O.timestamps(previous["seventh_segment"]["closed_at"], eighth["closed_at"])
    return previous | {"eighth_segment": eighth | {"completion": terminal["completion"]}}, fiscal


def pair_receipts(inode, eighth, fiscal):
    terminal = SEALED(PAIR_RUN / "NATIVE_TERMINAL_READBACK.json",
                      "7c57606bff90e178beedc154456b7d4cb6af98f661d71c2e4ecb226af727ac20")
    checked = SEALED(PAIR_RUN / "controller_terminal_watch_001/CONTROLLER_ACTUAL_PHYSICAL_READBACK.json",
                     "d9f63b8598fefab7018083bf2c2f0358b5f8a8a3b68795d610d2fe804cb4e84e")
    body, review = READ(terminal), READ(checked)
    wait = OLD.at_path(body["actual_parent_wait"], PAIR_RUN / "WAIT.json")
    launch = OLD.at_path(wait["launch"], PAIR_RUN / "LAUNCH.json")
    release = OLD.at_path(body["same_inode_release"], PAIR_RUN / "SAME_INODE_RELEASE.json")
    slot = READ(PIN(PAIR_RUN / "JOINT_SLOT.json"))
    original_handoff = slot["wave33_handoff"]
    OLD.O.parent(wait)
    NEED(body["status"] == "ACTUAL_PAIR_DAY09_MONTH36_RELEASED" and body["pair"] == slot["pair"] == PAIR_SCOPES
         and review["terminal"] == terminal and review["status"] == "CONTROLLER_ACTUAL_PHYSICAL_PAIR_READBACK_PASSED"
         and release["parent_actual_wait"] == body["actual_parent_wait"] and release["pair_result"] == body["original_result"]
         and wait["controller_result"] == body["original_result"]
         and wait["pid"] == launch["pid"] == slot["controller_pid"] == 14423
         and OLD.O.closure(release, inode) and slot["shared_lock"] == inode
         and slot["fiscal_formal"] == fiscal["formal"] == original_handoff["final"]
         and {k: eighth[k] for k in original_handoff["cross_if_preceded"]} == original_handoff["cross_if_preceded"]
         and [(review[k]["keys"], review[k]["samples"]) for k in ("daily", "month")] == [(63150, 72), (28304, 1464)],
         "EXACT_JOINT_DAY09_MONTH36_ACTUAL_CUSTODY_REQUIRED")
    OLD.O.timestamps(eighth["closed_at"], launch["at"], wait["at"], release["closed_at"], review["checked_at"])
    for phases in body["original_A_B_phases"].values():
        READ(phases["receipt"])
        for stage, reference in phases["exits"].items():
            exit_receipt = READ(reference)
            NEED(exit_receipt["phase"] == stage and OLD.zero(exit_receipt["native_exit"])
                 and OLD.zero(exit_receipt["supervisor_exit"]), "ACTUAL_PAIR_NONZERO_PHASE_EXIT")
    proofs = {"terminal": terminal, "independent": checked, "native_wait": body["actual_parent_wait"],
              "same_inode_release": body["same_inode_release"], "released_at": release["closed_at"]}
    if not PAIR_FINAL.is_file():
        return proofs
    formal = PIN(PAIR_FINAL)
    result = READ(formal)
    posted, posted_wait = (READ(result[key]) for key in ("formal_post", "post_wait"))
    READ(result["formal_grant"])
    OLD.O.parent(posted_wait)
    expected_counts = dict(zip(("OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"), map(list, PAIR_AXES)))
    NEED(result["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and result["scope"] == PAIR_SCOPES
         and result["same_inode_release"] == posted["same_inode_release"] == proofs["same_inode_release"]
         and result["native_wait"] == proofs["native_wait"] and result["native_readback"] == terminal
         and result["native_result"] == body["original_result"] and result["fiscal_final"] == fiscal["formal"]
         and result["cross_predecessor"] == original_handoff["cross_if_preceded"]
         and result["counts"] == posted["counts"] == expected_counts and result["repeat_added"] == 0
         and (result["key_total_this_pair"], result["sample_total_this_pair"]) == (91454, 1536),
         "EXACT_FORMAL_DAY09_MONTH36_REQUIRED")
    OLD.O.timestamps(proofs["released_at"], posted_wait["at"], result["at"])
    return proofs | {"formal": formal, "books": result["formal_books"], "formal_wait": result["post_wait"],
                     "formal_at": result["at"]}


def fiscal_running(inode, eighth, pair):
    # Use the actual signed stage to identify immutable launch and executable bytes.
    staged, order, launch = (PIN(p) for p in (ATTEMPT / "STAGING.json", ATTEMPT / "CONTROLLER_ORDER.json",
                                               FISCAL_BOARD / "LAUNCH.json"))
    stage, issued = READ(staged), READ(order)
    driver = PIN(DRIVER)
    NEED(stage["implementation"] == driver and issued["staging"] == staged
         and issued["schema"] == "WAVE34_FISCAL_CONTROLLER_ORDER_V1",
         "EXACT_FISCAL55_STAGE_AND_CONTROLLER_ORDER_REQUIRED")
    action = PRE.pin_source_function(OLD.fiscal_running, (
        ("fbf72a583f3aa356f4233590a34adb03c53792a3a9ceacff1ef3e1632e16304d", driver["sha256"], 1),
        ("e9fd9b31d4419820df4cff378ba8fc10612943803ffd4e9046f9dc5b9354ad95", staged["sha256"], 1),
        ("108d4b37f36d30cb6e2ff419143d771523e62ed3668693408b1e0473745780fb", order["sha256"], 1),
        ("f31f3170e6542bacd39a7718ed82060998c344fb35c8bd89f8e5b0ff6d66c444", launch["sha256"], 1),
        ('pred["day06_month31_formal"]', 'pred["day09_month36_formal"]', 1),
        ('CROSS.parent / "monthly/next_after_day908_month666_candidate/managed_day06_month31_candidate/adoption_candidate/FINAL_READBACK.json"', "PAIR_FINAL", 1),
        ("0abff7ff4402d0228d8a6705b5646fcc68569b888f6f2179e4728735af5d91e2", pair["formal"]["sha256"], 1),
        ('pred["cross080"]["terminal"]', 'pred["cross112"]["native_terminal"]', 1),
        ('pred["cross080"]["release"]', 'pred["cross112"]["same_inode_release"]', 1),
        ("WAVE32_", "WAVE34_", 5),
    ), DRIVER=DRIVER, FISCAL_BOARD=FISCAL_BOARD, FISCAL_RUN=FISCAL_RUN, PAIR_FINAL=PAIR_FINAL,
       FISCAL_SCOPE=FISCAL_SCOPE, FISCAL_KEYS=FISCAL_KEYS, FISCAL_SAMPLES=FISCAL_SAMPLES, PERIODS=PERIODS)
    actual = action(inode, eighth)
    ancestry = stage["predecessors"]
    NEED(actual["baseline_formal"] == pair["formal"] and actual["baseline_books"] == pair["books"]
         and ancestry["latest_release"] == pair["same_inode_release"]
         and ancestry["day09_month36_actual_native"] == pair["terminal"]
         and ancestry["day09_month36_actual_native_wait"] == pair["native_wait"]
         and ancestry["day09_month36_actual_formal_wait"] == pair["formal_wait"]
         and ancestry["cross112"] == {k: eighth[k] for k in ancestry["cross112"]}
         and ancestry["cross112"]["independent_readback"] == eighth["independent_readback"]
         and ancestry["cross_release_at"] == pair["formal_at"],
         "FISCAL55_MUST_FOLLOW_ACTUAL_PAIR_RELEASE_AND_FORMAL")
    return actual


def fiscal_final(before, inode, books):
    publisher = PIN(PUBLISHER)
    verify = PRE.pin_source_function(OLD.fiscal_final_custody, (
        ('"WAVE32_FISCAL140_READBACK"', '"WAVE34_FISCAL144_READBACK"', 1),
        ('"PASS_FISCAL_202107_202108_OFFICIAL"', '"PASS_FISCAL_202111_202112_OFFICIAL"', 1),
    ), FISCAL_BOARD=FISCAL_BOARD, FISCAL_FINAL=FINAL, FISCAL_COUNTS=FISCAL_TOTAL,
       FISCAL_PUBLISHER=PUBLISHER, FISCAL_PUBLISHER_SHA=publisher["sha256"], PERIODS=PERIODS,
       FISCAL_KEYS=FISCAL_KEYS, FISCAL_SAMPLES=FISCAL_SAMPLES, FISCAL_SCOPE=FISCAL_SCOPE)
    return verify(before, inode, books)


def axes(books):
    progress = READ(books[OLD.C.PROGRESS])
    out = tuple((progress[name]["accepted_bucket_years"], progress[name]["accepted_keys"]) for name in
                ("OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"))
    return out


def main(live=False):
    sys.addaudithook(fence)
    frozen = frozen_manifest()
    inode = OLD.O.same_inode()
    retained, prior_fiscal = retained_prefix(frozen, inode)
    inventory = PRE.pin_source_function(PRE.owner_inventory, (("len(retained) >= 7", "sum(key.endswith('_segment') for key in retained) == 8", 1),),
                                        PREFIX=PREFIX, SEGMENT=SEGMENT)(OLD, frozen, retained)
    _, pins, current = OLD.R.R.formal_books(inode)
    books = {Path(ref["path"]).name: ref for ref in pins.values()}
    axis = current["fiscal_axis_at_observation"]
    pair = pair_receipts(inode, retained["eighth_segment"], prior_fiscal)
    cap = frozen["original_caps"]
    free = shutil.disk_usage(OWNER.parent).free
    disk_floor = cap["disk_floor"] + cap["output_bytes"]
    paths = {"stage": ATTEMPT / "STAGING.json", "order": ATTEMPT / "CONTROLLER_ORDER.json", "parent_launch": FISCAL_BOARD / "LAUNCH.json",
             "A_launch": FISCAL_RUN / "compute.launch.json", "A_identity": FISCAL_RUN / "compute.identity.json",
             "admission": FISCAL_RUN / "admission.json", "parent_wait": FISCAL_BOARD / "WAIT.json",
             "native_terminal": FISCAL_BOARD / "NATIVE_TERMINAL_READBACK.json", "same_inode_release": FISCAL_BOARD / "SAME_INODE_RELEASE.json",
             "formal144": FINAL, "publisher": PUBLISHER}
    missing = {name: str(path) for name, path in paths.items() if not path.is_file()}
    if "formal" not in pair:
        missing["joint_day09_month36_formal"] = str(PAIR_FINAL)
    report = {"scope": QUEUED_SCOPE, "segment": SEGMENT, "status": WAITING, "manifest": frozen,
              "actual_cross26_previous": retained, "actual_day09_month36": pair, "formal_axis": axis,
              "current_day_month_axes": axes(books), "owner_check": inventory, "missing_actual_receipts": missing,
              "current_books": books, "production_inode_metadata": inode,
              "capacity": {"free_bytes": free, "minimum_bytes": disk_floor},
              "raw_or_prepared_numeric_body_opened": False, "production_lock_opened": False,
              "formal_write": False, "production_started": False, "issued": False, "formal_credit": 0}
    if paths["parent_wait"].is_file():
        OLD.O.parent(READ(PIN(paths["parent_wait"])))
    if "formal" in pair and not set(list(paths)[:6]).intersection(missing):
        early = fiscal_running(inode, retained["eighth_segment"], pair)
        report["actual_fiscal55_running"] = early
    if missing:
        return report, 75
    NEED((axis["accepted_months"], axis["accepted_keys"]) == FISCAL_TOTAL
         and axes(books) == PAIR_AXES, "EXACT_CURRENT_FISCAL144_DAILY911_MONTH669_AXES_REQUIRED")
    final = fiscal_final(early, inode, books)
    OLD.O.timestamps(pair["formal_at"], READ(early["original_parent"])["at"], final["released_at"], final["formal_at"])
    pids = OLD.G.G.G.P.observe(inode) if live else []
    status = OLD.READY if live and not pids else ("WAIT_OTHER_PRODUCTION_INODE_OPENERS" if pids else "WAIT_CONTROLLER_LIVE_PREVIEW")
    if OLD.ACTIVE_JOURNAL.exists():
        status = "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE"
    if free < disk_floor:
        status = "WAIT_ORIGINAL_DISK_FLOOR"
    NEED(books == {name: PIN(Path(ref["path"])) for name, ref in books.items()} and OLD.O.same_inode() == inode,
         "CURRENT_BOOKS_OR_INODE_MOVED_DURING_READBACK")
    return report | {"status": status, "actual_fiscal144_predecessor": final, "observed_openers": pids}, 0 if status == OLD.READY else 75


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controller-live", action="store_true")
    args = parser.parse_args()
    NEED(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_READ_ONLY_RUNTIME_REQUIRED")
    try:
        answer, rc = main(args.controller_live)
    except (ValueError, KeyError, IndexError, TypeError, OSError, AssertionError, AttributeError) as failure:
        answer, rc = {"status": "REFUSED_READ_ONLY_PRESERVE", "reason": str(failure)}, 2
    print(json.dumps(answer, ensure_ascii=False, indent=2))
    raise SystemExit(rc)
