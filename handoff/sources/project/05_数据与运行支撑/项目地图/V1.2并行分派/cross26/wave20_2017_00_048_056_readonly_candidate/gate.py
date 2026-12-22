"""Read the frozen Cross26 row and its actual Wave29 formal predecessor."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import sys
from types import CodeType, FunctionType

HERE = Path(__file__).resolve().parent
READONLY_SHA = "66753f642f41ff6d2c8d80d9746d0b46d0bca688d122c61cff9ced6941e38b99"
FROZEN_SHA = "4ed7ad49d9e8ce0efdad0282e7c55fa4c3c7623b70593739073a5343dc24eaae"
PLAN_SHA = "5d4457336be445723e6ddc5a8a868dd8637c45c46bc92507955eb33457101fa1"


def load_exact(path, digest, name):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("WAVE20_SEALED_SOURCE_CHANGED:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


R = load_exact(HERE / "preflight.py", READONLY_SHA, "_wave20_original_readonly")
O = R.O
P = R.P.P
need, pin, exact, zero = O.need, O.pin, O.exact, O.zero
SCOPE, PROJECT, YEAR_QUEUE, QUEUE_SHA, LOCK, ACTIVE_JOURNAL = (
    O.SCOPE, O.PROJECT, O.YEAR_QUEUE, O.QUEUE_SHA, O.LOCK, O.ACTIVE_JOURNAL)
SEGMENT, OFFSETS = "048_056", [48, 56]
FUTURE_OWNER = R.OWNER_ROOT / R.OWNER_PATTERN.format(part=SEGMENT)
SECOND_OWNER = R.OWNER_ROOT / R.OWNER_PATTERN.format(part="016_024")
THIRD_OWNER = R.OWNER_ROOT / R.OWNER_PATTERN.format(part="032_040")
READY = "ORIGINAL_FROZEN_SEGMENT_SCOPE_READY_FOR_COORDINATOR"
FISCAL_READY = "ORIGINAL_WAVE29_FORMAL134_AND_THREE_CROSS_RELEASES_VERIFIED"
PENDING = "WAIT_ACTUAL_WAVE29_FORMAL134_AND_SAME_INODE_RELEASE"
FISCAL = O.LANES / "fiscal/wave29_next_frozen_candidate"
ADOPT = FISCAL / "adoption_candidate"
BOARD = FISCAL / "managed_candidate/attempt-001/controller_launch"
FORMAL = ADOPT / "FINAL_READBACK.json"
FISCAL_SCOPE = "fiscal162.202101.202102"
FISCAL_COUNTS = (134, 51_782_490)
BOOKS = P.BOOKS


def adapt_fiscal(value):
    if isinstance(value, CodeType):
        return value.replace(co_consts=adapt_fiscal(value.co_consts))
    if isinstance(value, tuple):
        if value == (128, 49_305_672):
            return (132, 50_920_974)
        return tuple(map(adapt_fiscal, value))
    if type(value) is int and value == 797040:
        return 861516
    if isinstance(value, str):
        return (value.replace("WAVE18_", "WAVE20_").replace("WAVE27", "WAVE29").replace("Wave27", "Wave29")
                .replace("FISCAL130", "FISCAL134").replace("27_130", "29_134")
                .replace("202008", "202101").replace("202009", "202102"))
    return value


def fiscal_reader():
    original = P.fiscal_custody
    context = original.__globals__ | {
        "FISCAL_ADOPT": ADOPT, "FISCAL_BOARD": BOARD, "FISCAL_SCOPE": FISCAL_SCOPE,
        "FISCAL_COUNTS": FISCAL_COUNTS, "PREDECESSOR_PENDING": PENDING,
    }
    return FunctionType(adapt_fiscal(original.__code__), context, original.__name__)


def frozen_report():
    ref = pin(HERE / "ACTUAL_PREFLIGHT.json")
    need(ref["sha256"] == FROZEN_SHA, "WAVE20_FROZEN_ARCHIVAL_ATTESTATION_CHANGED")
    report = exact(ref)
    frozen = report["next"]
    need(report["status"] == "FROZEN_CROSS048_056_PREFLIGHT_PASSED_ONLY"
         and report["next_original_plan"]["sha256"] == PLAN_SHA
         and (frozen["id"], frozen["offsets"], frozen["keys"], frozen["fixed_HELD_samples"]) ==
         (SEGMENT, OFFSETS, 16224, 15) and frozen["key_domain_overlap_with_previous"] == 0
         and report["year_total"]["formal_credit_added"] == report["year_total"]["finite_arithmetic_samples"] == 0
         and not report["year_total"]["strict_PIT"], "WAVE20_WRONG_FROZEN_SCOPE")
    return report


def prior_segments(sealed, inode):
    first, second, third = (sealed["partial_verified_segments"][part] for part in ("000_008", "016_024", "032_040"))
    terminal = exact(third["original_terminal"])
    need(terminal["native_phases"] == third["actual_AB"] and terminal["same_inode_release"] == third["same_inode_release"]
         and (terminal["keys"], terminal["fixed_HELD_samples"], terminal["full_bucket_year"], terminal["formal_credit"])
         == (16224, 13, False, 0), "WAVE20_WRONG_032_040_ORIGINAL_TERMINAL")
    rows = (
        ("000_008", first["completion"], first["actual_native_parent"], first["same_inode_release"], first["original_phases"], 16484, 46),
        ("016_024", second["completion"], second["parent"], second["release"], second["phases"], 16224, 15),
        ("032_040", terminal["completion"], terminal["native_wait"], third["same_inode_release"], third["actual_AB"], 16224, 13),
    )
    closed = []
    for part, completion, parent, release, phases, keys, samples in rows:
        expected_owner = R.OWNER_ROOT / R.OWNER_PATTERN.format(part=part)
        done = O.at_path(completion, expected_owner / "COMPLETED.json")
        wait = exact(parent)
        released = exact(release)
        partial = O.at_path(phases["original_partial_check"], expected_owner / "validation_output/PARTIAL_CHECK.json")
        need(O.closure(released, inode) and released["parent_wait"] == parent and released["completion"] == completion
             and wait["segment"] == part and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
             and done["validated_group"]["proof"]["path"].startswith(str(expected_owner) + "/")
             and partial["status"] == "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE"
             and partial["complete"] is False and partial["differences"] == 0
             and (partial["full_keys"], partial["independent_samples"], partial["states"]) ==
             (keys, samples, {"HELD": keys}), "WAVE20_RETAINED_PARENT_RELEASE_OR_PARTIAL_CHANGED:" + part)
        for role in ("compute", "check"):
            launch, ended = (exact(phases[role + suffix]) for suffix in ("_launch", "_exit"))
            need(launch["pid"] == ended["pid"] and zero(ended["native_exit"]),
                 "WAVE20_RETAINED_A_OR_B_CHANGED:" + part + ":" + role)
        closed.append(released["closed_at"])
    O.timestamps(*closed)
    return {"first_segment": first, "second_segment": second,
            "third_segment": third | {"completion": terminal["completion"]}}


def fiscal_terminal(progress, events, index, refs, lock, prior):
    result = fiscal_reader()(progress, events, index, refs, lock)
    if result.get("status") == PENDING:
        return result
    final = exact(result["formal"])
    native = exact(result["native_terminal"])
    stage = exact(native["staging"])
    review = exact(final["independent_review"])
    release = exact(result["same_inode_release"])
    cross = stage["predecessors"]["cross26"]
    previous_pair = stage["predecessors"]["daily_month"]
    need(final["formal_books"] == {Path(item["path"]).name: item for item in refs.values()}
         and stage["periods"] == ["202101", "202102"] and native["keys"] == 861516 and native["fixed_samples"] == 5832
         and review["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE29_EVIDENCE"
         and tuple(review["before"]) == (132, 50_920_974) and tuple(review["after"]) == FISCAL_COUNTS
         and cross["terminal"] == prior["original_terminal"] and cross["same_inode_release"] == prior["same_inode_release"]
         and previous_pair["release"]["path"].endswith("/day03-month36-after-cross032-040/SAME_INODE_RELEASE.json"),
         "WAVE20_WRONG_EXACT_WAVE29_THREE_BOOKS_CHAIN")
    wait = exact(result["native_wait"])
    O.timestamps(prior["closed_at"], previous_pair["minimum_next_slot"],
                 wait["at"], release["closed_at"], result["formal_at"], final["at"])
    return result | {"status": FISCAL_READY, "final_at": final["at"]}


def assessment():
    sealed = frozen_report()
    inode = O.same_inode()
    files, refs, formal = R.formal_books(inode)
    progress = exact(refs["progress"])
    index = exact(refs["fiscal_index"])
    events = [json.loads(line) for line in files["events"].read_bytes().splitlines()]
    prior = prior_segments(sealed, inode)
    fiscal = fiscal_terminal(progress, events, index, refs, inode, prior["third_segment"])
    pids = P.observe(inode)
    free = shutil.disk_usage(FUTURE_OWNER.parent).free
    capacity = {"free_bytes": free, "minimum_bytes": sealed["resource_metadata"]["original_minimum_free_bytes"]}
    roots = (R.OWNER_ROOT, O.GOAL, O.FACTOR / "本地自动流水线_2026-12-03/other39_cross26")
    owners = sorted(str(item) for root in roots for item in root.glob("*2017*00*048*056*")
                    if item.is_dir())
    owners_present = FUTURE_OWNER.exists() or FUTURE_OWNER.is_symlink()
    report = {"scope": SCOPE, "segment": SEGMENT, "exact_segment": sealed["next"], "production_inode_metadata": inode,
              "original_queue": sealed["original_queue"], "original_release": sealed["original_release"],
              "native_template": sealed["exact_original_native_reference_only"], "current_bookkeeping": refs,
              "actual_cross26_previous": formal["readback"] | prior, "historical_owners": {
                  "suspect": owners, "future_owner_exists": owners_present}, "capacity": capacity,
              "observed_open_pids": pids, "issued": False, "production_started": False,
              "production_lock_opened": False, "formal_write": False, "formal_credit": 0}
    if fiscal["status"] == PENDING:
        status = PENDING
        predecessor = fiscal | {"observed_open_pids": pids}
    else:
        _, queue_ref, release, plans, grid, authority, _, _ = R.frozen()
        need(queue_ref == sealed["original_queue"] and release == sealed["original_release"] and grid[3] == sealed["next"]
             and authority == sealed["original_frozen_input_authority"] and pin(Path(sealed["next_original_plan"]["path"])) ==
             sealed["next_original_plan"] and plans[3]["prespecified_sample_keys"] == sealed["original_held_keys"],
             "WAVE20_LIVE_FROZEN_SOURCE_METADATA_DIFFERS")
        need(not owners and not owners_present, "WAVE20_RETAIN_EXISTING_EXACT_OWNER")
        status = "WAIT_OTHER_PRODUCTION_INODE_OPENERS" if pids else READY
        if ACTIVE_JOURNAL.exists():
            status = "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE"
        if free < capacity["minimum_bytes"]:
            status = "WAIT_ORIGINAL_DISK_FLOOR"
        predecessor = {"status": status if status != READY else FISCAL_READY, "observed_open_pids": pids,
                       "refs": {"same_inode_release": fiscal["same_inode_release"], "fiscal134": fiscal},
                       "released_at": fiscal["released_at"], "formal_at": fiscal["final_at"],
                       "actual_formal_wait": fiscal["actual_formal_wait"], "original_AB": fiscal["original_AB"]}
    need(refs == {key: pin(path) for key, path in BOOKS.items()} and O.same_inode() == inode,
         "WAVE20_LIVE_BOOKS_OR_PRODUCTION_INODE_MOVED")
    return report | {"status": status, "wave29_priority_predecessors": predecessor}, 0 if status == READY else 75


if __name__ == "__main__":
    R.fence()
    try:
        result, rc = assessment()
    except (ValueError, OSError, KeyError, TypeError, AssertionError) as error:
        result, rc = {"status": "REFUSED_READONLY_PRESERVE", "reason": str(error), "formal_credit": 0}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(rc)
