"""Use the original queue scans and native plans after the accepted Wave29 pair."""
from hashlib import sha256
from pathlib import Path

PREVIOUS = Path(__file__).resolve().parents[1] / "wave29"
PAIR_POST = PREVIOUS / "MODERATOR_RECOVERED_PAIR_FORMAL_POST.json"
PARENT_SCOPES = ["other39-daily6.60.2023", "month61.43.2016"]
BASE = PREVIOUS / "preflight.py"
original = BASE.read_bytes()
assert sha256(original).hexdigest() == "bdebb20f878279dbddb006672433241fb5ca84fcfcd432aa71233d24508d5f6c"
source = original.decode()


def verify_pair(formal):
    proof = read(PAIR_POST)
    need(proof["status"] == "PASS_WAVE29_FORMAL_POST" and proof["formal_written"]
         and proof["repeated_additions"] == [], "PREVIOUS_PAIR_NOT_FORMALLY_CLOSED")
    events = list(map(json.loads, formal["raw"][H.L.EVENTS].splitlines()))
    need([event["slots"] for event in proof["events"]] == [[v] for v in PARENT_SCOPES[::-1]]
         and all(events.count(row) == 1 for row in proof["events"]), "PREVIOUS_PAIR_FORMAL_EVENTS_DRIFT")
    progress = json.loads(formal["raw"][H.L.PROGRESS])
    for axis, counts in proof["after"].items():
        need(counts == [progress[axis]["accepted_bucket_years"], progress[axis]["accepted_keys"]],
             "PREVIOUS_PAIR_AXIS_DRIFT")
    daily, monthly_result = (read(checked(proof[role + "_candidate"])) for role in ("daily", "monthly"))
    parent_result = W.checked(daily["pair"])
    release = W.checked(daily["lock_release"])
    parent_wait = W.checked(release["parent_actual_wait"])
    identity = R.LOCK.stat()
    need(parent_result["status"] == "PASS_PAIR" and parent_result["shared_fd_closed"]
         and parent_result["drain"]["all_other_openers_gone"]
         and all(row["source"] == "OWN_SUBPROCESS_WAIT" and row["native_exit"] == 0
                 for row in parent_result["waits"].values())
         and parent_wait["source"] == "ACTUAL_PARENT_WAIT" and parent_wait["native_exit"] == 0
         and release["pair_result"] == daily["pair"] and release["scope"] == PARENT_SCOPES
         and release["acquired"] is release["closed"] is True
         and (release["device"], release["inode"]) == (identity.st_dev, identity.st_ino),
         "PREVIOUS_PAIR_NATIVE_PARENT_OR_RELEASE_DRIFT")
    need((daily["task_id"], monthly_result["scope"]) == tuple(PARENT_SCOPES), "PREVIOUS_PAIR_CANDIDATES_DRIFT")
    for candidate in (daily, monthly_result):
        for phase, native in candidate["native"].items():
            terminal = W.checked(native["exit"])
            need(terminal["phase"] == phase and terminal["native_exit"] == terminal["supervisor_exit"] == 0,
                 "PREVIOUS_PAIR_NATIVE_BRANCH_DRIFT")
    return proof, daily, monthly_result


start = source.index("    accept = read(DAY_RECEIPT)")
end = source.index("    return matrix, pending", start)
source = source[:start] + '''    proof, candidate, _ = verify_pair(snapshot)
    need(latest == proof["events"][1] == booked[queue[queue.index(pending[0])-1]],
         "DAILY_PREVIOUS_FORMAL_NOT_CLOSED")
    terminal = candidate["lock_release"]
''' + source[end:]
start = source.index("    event, = [e for line in monthly.EVENTS")
end = source.index("    return rows, scan", start)
source = source[:start] + '''    proof, _, candidate = verify_pair(H.raw_formal())
    event = proof["events"][0]
    need(event["evidence"]["acceptance"] == candidate["acceptance"]
         and event["evidence"]["formal_keys"] == candidate["formal_keys"]
         and event["evidence"]["independent_samples"] == candidate["independent_samples"],
         "MONTH_PREVIOUS_FORMAL_ACCEPTANCE_DRIFT")
''' + source[end:]
source = source.replace("previous_formal=pin(DAY_RECEIPT)", "previous_formal=pin(PAIR_POST)")
source = source.replace("previous_formal=pin(MONTH_RECEIPT)", "previous_formal=pin(PAIR_POST)")
exec(compile(source, str(Path(__file__).resolve()), "exec"), globals())
