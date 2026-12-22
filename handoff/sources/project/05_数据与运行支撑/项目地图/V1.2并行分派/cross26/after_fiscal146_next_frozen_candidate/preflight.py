"""Verify Cross26 2017/00 segment ten and the real Fiscal146 predecessor."""

import argparse
import json
import os
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PRIOR = HERE.with_name("after_fiscal144_next_frozen_candidate")
PREVIOUS = PRIOR / "managed_candidate"
PAIR = LANES / "monthly/after_day911_month669_cross128_candidate"
PAIR_FINAL = PAIR / "adoption_candidate/FINAL_READBACK.json"
FISCAL = LANES / "fiscal/after_fiscal144_next_frozen_candidate"
ATTEMPT = FISCAL / "managed_candidate/attempt-001"
FISCAL_BOARD, FISCAL_RUN = ATTEMPT / "controller_launch", ATTEMPT / "run-001"
DRIVER = ATTEMPT.parent / "managed_v2.py"
FINAL = FISCAL / "adoption_candidate/FINAL_READBACK.json"
PUBLISHER = FINAL.with_name("adopt.py")
QUEUED_SCOPE, SEGMENT = "cross26.00.2017", "144_152"
PLAN_SHA = "740ebab81f2dd8d27ef92a962f1b9913347dbf4bc478e2234ee78d83f056986a"
INDEPENDENT = PREVIOUS / "controller_after_fiscal144_001/INDEPENDENT_TERMINAL_READBACK.json"
INDEPENDENT_SHA = "2cfbd0c7ebfef8e8fffe8181b514b6e1c5f67626ca59d5dd011493f2280b09fc"
FISCAL_SCOPE, PERIODS = "fiscal162.202201.202202", ["202201", "202202"]
FISCAL_TOTAL, FISCAL_KEYS, FISCAL_SAMPLES = (146, 57_716_226), 1_056_726, 5_832
PAIR_SCOPES = ["other39-daily6.10.2024", "month61.43.2019"]
PAIR_AXES = ((912, 54_457_836), (670, 19_277_952))
WAITING = "WAIT_ACTUAL_WAVE35_FISCAL146_TERMINALS_AND_FORMAL"
FISCAL_OK = "ORIGINAL_WAVE35_FORMAL146_AND_NINE_CROSS_RELEASES_VERIFIED"
PAIR_SHA = "a3006fa8225ae6835196c19fab305f9d18df5534c5a6718c1c5140b646ad953e"
FROZEN_SHA = "91984e15821955eb6164e4badcb5bc088a16e6a4413bb5092a92134106c0d2d2"
PUBLISHER_SHA = "ce37aac4622fb7e119ea3dfc14ab05cbceb47a9cdaeec9276e97981b58c19bef"


def prior_module():
    from hashlib import sha256
    from importlib.util import module_from_spec, spec_from_file_location
    path = PRIOR / "preflight.py"
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != "1611c984ffced28dff844df452566cb2b705d1d49d8534c5f9bdf0cbdb164659":
        raise ValueError("EXACT_PREVIOUS_PRECHECK_CHANGED")
    spec = spec_from_file_location("_approved_cross128_preflight", path)
    result = module_from_spec(spec)
    sys.modules[spec.name] = result
    exec(compile(raw, str(path), "exec"), vars(result))
    return result


PRE = prior_module()
OLD = PRE.OLD
NEED, PIN, READ, SEALED = OLD.need, OLD.pin, OLD.exact, OLD.sealed
PREFIX = [*PRE.PREFIX, PRE.SEGMENT]
OWNER = OLD.R.R.OWNER_ROOT / OLD.R.R.OWNER_PATTERN.format(part=SEGMENT)
FISCAL_CHAIN = PRE.load(ATTEMPT.parent / "chain_v2.py", "3f26ff61a67f567661ff2152fb00c418da0af4ff2bd2db2654139fe05fd5ebf1",
                        "_actual_fiscal56_day10_month43_chain")


def fence(event, args):
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0]))
        NEED(path.suffix.lower() not in {".npz", ".npy", ".parquet", ".gz", ".zip", ".zst", ".arrow", ".csv"}
             and all(not part.lower().startswith("d74") for part in path.parts), "CROSS144_NO_NUMERIC_BODY")
    OLD.fence(event, args)


def frozen_manifest():
    root = READ(SEALED(HERE / "CONTROLLER_METADATA_PREFLIGHT_001.json", FROZEN_SHA))
    manifest = PRE.PRE.pin_source_function(OLD.original_manifest, (
        ('[*PREFIX, SEGMENT, "112_120"]', '[*PREFIX, SEGMENT, "160_168"]', 1),
        ('"next_segment": "112_120"', '"next_segment": "160_168"', 1),
        ("[96, 104]", "[144, 152]", 2),
        ("15392, 18", "15392, 16", 2),
        ('"2017-05-22", "2017-06-13", 18', '"2017-07-31", "2017-08-21", 16', 1),
        ("len(witnesses) == 18", "len(witnesses) == 16", 1),
        ("plans[5]", "plans[8]", 2),
        ('"96": days[:8], "104": days[8:]', '"144": days[:8], "152": days[8:]', 1),
        ('"ordinal": 7', '"ordinal": 10', 1),
        ("SEVENTH_QUEUE", "TENTH_QUEUE", 1),
        ("ORIGINAL_096", "ORIGINAL_144", 3),
    ), SEGMENT=SEGMENT, PREFIX=PREFIX, PLAN_SHA=PLAN_SHA, FUTURE_OWNER=OWNER)()
    days = manifest["exact_segment"]["exact_dates"]
    original_plan = READ(manifest["original_plan"])
    request = READ(original_plan["request"])
    calendar = READ(request["input"]["calendar"])["calendar"]
    endpoints = [r["period_id"] for r in calendar if request["scope"]["first"] <= r["period_id"] <= request["scope"]["last"]]
    samples = {key: sum(row["key"][0] in block for row in manifest["fixed_original_HELD_samples"])
               for key, block in manifest["exact_segment"]["date_blocks"].items()}
    NEED(all(manifest[key] == root["manifest"][key] for key in manifest)
         and root["actual_cross128_independent"] == SEALED(INDEPENDENT, INDEPENDENT_SHA)
         and root["formal_bucket_credit"] == 0 and root["numeric_body_opened"] is False
         and len(endpoints) == 251 and endpoints[144:160] == days
         and root["previous_endpoint"] == endpoints[143] == "2017-07-28"
         and root["offset_interval"] == [144, 160] and root["samples_by_offset"] == samples,
         "CONTROLLER_SEALED_METADATA_OR_ORIGINAL_XNAS_SCOPE_MOVED")
    return manifest | {"original_calendar": request["input"]["calendar"], "offset_interval": [144, 160],
                       "preceding_calendar_day": endpoints[143], "fixed_samples_by_offset": list(samples.values())}


def retained_prefix(frozen, inode):
    earlier, _ = PRE.retained_prefix(frozen, inode)
    pair = READ(SEALED(PAIR_FINAL, PAIR_SHA))
    fiscal_ref = SEALED(PRE.FINAL, "934359481765a3fc37c068ca861039e96942352adf6ae6831f4098cc8a3ae8fc")
    fiscal = READ(fiscal_ref)
    before = {"formal": fiscal_ref, "same_inode_release": fiscal["same_inode_release"], "formal_at": fiscal["at"]}
    stage = READ(SEALED(PAIR / "managed_candidate/PREDECESSORS.json",
                       "31a1c9fe12c4ed96892770c2cb9e23145b439658f54e298e19f04afac9982780"))
    ninth, released = FISCAL_CHAIN.cross_ready(stage, before, inode)
    terminal = READ(ninth["native_terminal"])
    owner = PRE.OWNER
    partial = OLD.at_path(ninth["actual_AB"]["original_partial_check"], owner / "validation_output/PARTIAL_CHECK.json")
    done = OLD.at_path(terminal["completion"], owner / "COMPLETED.json")
    NEED(ninth["independent_readback"] == SEALED(INDEPENDENT, INDEPENDENT_SHA)
         and terminal["completion"] == released["completion"]
         and done["validated_group"]["proof"]["path"].startswith(str(owner) + "/")
         and (partial["full_keys"], partial["independent_samples"], partial["states"], partial["differences"], partial["complete"]) ==
         (15028, 10, {"HELD": 15028}, 0, False), "CROSS128_NINTH_ACTUAL_COMPLETION_OR_RELEASE_DRIFT")
    OLD.O.timestamps(earlier["eighth_segment"]["closed_at"], ninth["closed_at"])
    sealed_pair, _ = FISCAL_CHAIN.pair_ready(SEALED(PAIR_FINAL, PAIR_SHA), stage, before, ninth, inode, released, pair["formal_books"])
    grant = READ(pair["formal_grant"])
    NEED(grant["pair"] == PAIR_SCOPES and pair["scope"] == PAIR_SCOPES
         and sealed_pair["formal_books"] == pair["formal_books"], "EXACT_DAY10_MONTH43_FORMAL_AUTHORITY_REQUIRED")
    pair_evidence = {"formal": sealed_pair["formal"], "books": sealed_pair["formal_books"],
                     "terminal": sealed_pair["actual_native"], "native_wait": sealed_pair["actual_native_wait"],
                     "same_inode_release": sealed_pair["actual_same_inode_release"],
                     "formal_wait": sealed_pair["post_wait"], "formal_at": sealed_pair["formal_at"]}
    return earlier | {"ninth_segment": ninth | {"completion": terminal["completion"]}}, pair_evidence


def fiscal_running(inode, ninth, pair):
    driver = SEALED(DRIVER, "0dc9ced80cb2539e76b4f6fa1d95b084f971b8cab8835043d34dec3abb09c062")
    staged = SEALED(ATTEMPT / "STAGING.json", "4ca7723221fd739f8ad11761850f24eaee9cfbaee4bf411f5c32db020d0ed333")
    order = SEALED(ATTEMPT / "CONTROLLER_ORDER.json", "88c5d5bc29354496e7dfbece943dd41e37d79548bbd863c21c0dc9c553c7b9d6")
    launch = SEALED(FISCAL_BOARD / "LAUNCH.json", "05c2859fea246c4b4d5b33f202c758a6f859611bc3378035b828f92fd19ad7f6")
    stage, issued = READ(staged), READ(order)
    NEED(stage["implementation"] == driver and issued["staging"] == staged
         and issued["schema"] == "WAVE35_FISCAL_CONTROLLER_ORDER_V1"
         and all(row["year"] == 2022 and Path(row["ready"]["path"]).name == "expected_2022.json" for row in stage["expected"].values()),
         "EXACT_FISCAL56_STAGE_ORDER_AND_2022_B_REQUIRED")
    action = PRE.PRE.pin_source_function(OLD.fiscal_running, (
        ("fbf72a583f3aa356f4233590a34adb03c53792a3a9ceacff1ef3e1632e16304d", driver["sha256"], 1),
        ("e9fd9b31d4419820df4cff378ba8fc10612943803ffd4e9046f9dc5b9354ad95", staged["sha256"], 1),
        ("108d4b37f36d30cb6e2ff419143d771523e62ed3668693408b1e0473745780fb", order["sha256"], 1),
        ("f31f3170e6542bacd39a7718ed82060998c344fb35c8bd89f8e5b0ff6d66c444", launch["sha256"], 1),
        ('pred["day06_month31_formal"]', 'pred["day10_month43_formal"]', 1),
        ('CROSS.parent / "monthly/next_after_day908_month666_candidate/managed_day06_month31_candidate/adoption_candidate/FINAL_READBACK.json"', "PAIR_FINAL", 1),
        ("0abff7ff4402d0228d8a6705b5646fcc68569b888f6f2179e4728735af5d91e2", PAIR_SHA, 1),
        ('pred["cross080"]["terminal"]', 'pred["cross128"]["native_terminal"]', 1),
        ('pred["cross080"]["release"]', 'pred["cross128"]["same_inode_release"]', 1),
        ("WAVE32_", "WAVE35_", 5),
    ), DRIVER=DRIVER, FISCAL_BOARD=FISCAL_BOARD, FISCAL_RUN=FISCAL_RUN, PAIR_FINAL=PAIR_FINAL,
       FISCAL_SCOPE=FISCAL_SCOPE, FISCAL_KEYS=FISCAL_KEYS, FISCAL_SAMPLES=FISCAL_SAMPLES, PERIODS=PERIODS)
    actual = action(inode, ninth)
    ancestry = stage["predecessors"]
    NEED(actual["baseline_formal"] == pair["formal"] and actual["baseline_books"] == pair["books"]
         and ancestry["latest_release"] == pair["same_inode_release"]
         and ancestry["day10_month43_actual_native"] == pair["terminal"]
         and ancestry["day10_month43_actual_native_wait"] == pair["native_wait"]
         and ancestry["day10_month43_actual_formal_wait"] == pair["formal_wait"]
         and ancestry["cross128"] == {k: ninth[k] for k in ancestry["cross128"]}
         and ancestry["cross128"]["independent_readback"] == ninth["independent_readback"]
         and ancestry["cross_release_at"] == pair["formal_at"],
         "FISCAL56_MUST_FOLLOW_ACTUAL_PAIR_RELEASE_AND_FORMAL")
    return actual


def fiscal_final(before, inode, books):
    publisher = SEALED(PUBLISHER, PUBLISHER_SHA)
    verify = PRE.PRE.pin_source_function(OLD.fiscal_final_custody, (
        ('"WAVE32_FISCAL140_READBACK"', '"WAVE35_FISCAL146_READBACK"', 1),
        ('"PASS_FISCAL_202107_202108_OFFICIAL"', '"PASS_FISCAL_202201_202202_OFFICIAL"', 1),
    ), FISCAL_BOARD=FISCAL_BOARD, FISCAL_FINAL=FINAL, FISCAL_COUNTS=FISCAL_TOTAL,
       FISCAL_PUBLISHER=PUBLISHER, FISCAL_PUBLISHER_SHA=publisher["sha256"], PERIODS=PERIODS,
       FISCAL_KEYS=FISCAL_KEYS, FISCAL_SAMPLES=FISCAL_SAMPLES, FISCAL_SCOPE=FISCAL_SCOPE)
    return verify(before, inode, books)


def main(live=False):
    sys.addaudithook(fence)
    frozen = frozen_manifest()
    inode = OLD.O.same_inode()
    retained, pair = retained_prefix(frozen, inode)
    inventory = PRE.PRE.pin_source_function(PRE.PRE.owner_inventory, (
        ("len(retained) >= 7", "sum(key.endswith('_segment') for key in retained) == 9", 1),
    ), PREFIX=PREFIX, SEGMENT=SEGMENT)(OLD, frozen, retained)
    _, pins, current = OLD.R.R.formal_books(inode)
    books = {Path(ref["path"]).name: ref for ref in pins.values()}
    axis = current["fiscal_axis_at_observation"]
    cap = frozen["original_caps"]
    free = shutil.disk_usage(OWNER.parent).free
    disk_floor = cap["disk_floor"] + cap["output_bytes"]
    paths = {"parent_wait": FISCAL_BOARD / "WAIT.json", "native_terminal": FISCAL_BOARD / "NATIVE_TERMINAL_READBACK.json",
             "same_inode_release": FISCAL_BOARD / "SAME_INODE_RELEASE.json", "formal146": FINAL, "publisher": PUBLISHER}
    missing = {name: str(path) for name, path in paths.items() if not path.is_file()}
    early = fiscal_running(inode, retained["ninth_segment"], pair)
    report = {"scope": QUEUED_SCOPE, "segment": SEGMENT, "status": WAITING, "manifest": frozen,
              "actual_cross26_previous": retained, "actual_day10_month43": pair, "actual_fiscal56_running": early,
              "formal_axis": axis, "current_day_month_axes": PRE.axes(books), "owner_check": inventory,
              "missing_actual_receipts": missing, "current_books": books, "production_inode_metadata": inode,
              "capacity": {"free_bytes": free, "minimum_bytes": disk_floor},
              "raw_or_prepared_numeric_body_opened": False, "production_lock_opened": False,
              "formal_write": False, "production_started": False, "issued": False, "formal_credit": 0}
    if paths["parent_wait"].is_file():
        OLD.O.parent(READ(PIN(paths["parent_wait"])))
    if missing:
        NEED(PRE.axes(books) == PAIR_AXES and (axis["accepted_months"], axis["accepted_keys"]) in {
            (144, 56_659_500), FISCAL_TOTAL}, "UNKNOWN_LIVE_AXES_WHILE_WAITING_FOR_FISCAL56_FORMAL_RECEIPTS")
        return report, 75
    NEED((axis["accepted_months"], axis["accepted_keys"]) == FISCAL_TOTAL
         and PRE.axes(books) == PAIR_AXES, "EXACT_CURRENT_FISCAL146_DAILY912_MONTH670_AXES_REQUIRED")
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
    return report | {"status": status, "actual_fiscal146_predecessor": final, "observed_openers": pids}, 0 if status == OLD.READY else 75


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
