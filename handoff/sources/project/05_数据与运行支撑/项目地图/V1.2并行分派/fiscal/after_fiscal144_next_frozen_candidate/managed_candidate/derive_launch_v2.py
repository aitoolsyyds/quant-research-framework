"""Create a separately pinned pair-launch compatibility revision."""

from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
CHAIN_SHA = "6103f312198623acaf8df45a53433eadbd81ca54afd538c9eaa35b7af0754965"
MANAGED_SHA = "12f0d0b020563492cd49619d5a7d4bafda2095b178961077fdddf4757c6adb90"
PRIVATE_SHA = "999720bedf05f5d541ab44cd163fda87a1d44c0b8f64c2496a970f017fb48759"

PAIR_READER = '''def verified_pair_launch(job, fiscal, scopes, *, request_required=False):
    launch_path = job / "LAUNCH.json"
    launched_ref, raw = reference(launch_path)
    launch = json.loads(raw)
    argv = launch["argv"]
    request_path = job / "REQUEST.json"
    if job == PBOARD:
        pin(job.parents[1] / "controller.py", "a0d3a1a793427517bf145f2c7d5c1b26a1a6e32da09db2270be57966067be717")
    need(set(launch) == {"pid", "dispatcher_pid", "argv", "at"}
         and all(type(launch[key]) is int and launch[key] > 0 for key in ("pid", "dispatcher_pid"))
         and launch["pid"] != launch["dispatcher_pid"] and isinstance(argv, list) and len(argv) == 16
         and argv[:13] == [sys.executable, "-I", "-B", "-u", str(job.parents[1] / "controller.py"),
                           "parent", "--job", job.name, "--formal", fiscal["path"], "--formal-sha256",
                           fiscal["sha256"], "--contract-sha256"]
         and isinstance(argv[13], str) and len(argv[13]) == 64 and all(c in "0123456789abcdef" for c in argv[13])
         and argv[14] == "--wait-seconds" and isinstance(argv[15], str) and argv[15].isdigit()
         and 1 <= int(argv[15]) <= 900, "ORIGINAL_PAIR_DISPATCH_LAUNCH_OR_ARGV_REQUIRED")
    clock(launch["at"])
    request_ref = pin(request_path) if request_path.is_file() else None
    if request_ref is None:
        need(not request_required, "ORIGINAL_PAIR_REQUEST_REQUIRED")
        return launched_ref, launch, None, None
    request = exact(request_ref, request_path)
    identity = request["identity"]
    need(request["pid"] == launch["pid"] and request["pair"] == scopes
         and request["contract_sha256"] == argv[13] and isinstance(identity, list) and len(identity) == 2
         and type(identity[0]) is int and identity[0] > 0
         and isinstance(identity[1], str) and len(identity[1]) == 64
         and all(c in "0123456789abcdef" for c in identity[1])
         and clock(launch["at"]) <= clock(request["at"]), "ORIGINAL_PAIR_DISPATCH_PARENT_CHILD_REQUEST_REQUIRED")
    return launched_ref, launch, request_ref, request


def verified_pair_child_launch(job, role, launch, slot_ref, acquisition):
    child_ref = pin(job / f"{role}.launch.json")
    child = exact(child_ref)
    ticket = pin(job / f"{role.upper()}_DISPATCH.json")
    body = exact(ticket)
    lease = exact(acquisition, job / "LOCK_ACQUIRED.json")
    need(child["parent"] == launch["pid"] == lease["pid"]
         and child["inherited_fd"] == lease["fd"] == body["fd"]
         and body["slot"] == slot_ref and body["acquisition"] == acquisition
         and child["argv"] == [sys.executable, "-I", "-B", "-u", str(job.parents[1] / "native.py"),
                               role, str(job), ticket["sha256"]]
         and child["process_identity"][0] == child["pid"]
         and clock(lease["at"]) <= clock(child["at"]), "ORIGINAL_PAIR_ROLE_LAUNCH_AND_ARGV_REQUIRED:" + role)
    return child_ref, child


def verify_pair_children(job, fiscal, scopes, shared, wait, result, native, result_ref):
    launch_ref, launch, request_ref, request = verified_pair_launch(job, fiscal, scopes, request_required=True)
    slot_ref = pin(job / "JOINT_SLOT.json")
    slot = exact(slot_ref)
    acquired = exact(result["acquisition"], job / "LOCK_ACQUIRED.json")
    need(wait["launch"] == launch_ref and wait["controller_result"] == result_ref
         and launch["pid"] == wait["pid"] == slot["controller_pid"] == acquired["pid"]
         and slot["controller_identity"] == request["identity"] and slot["request"] == request_ref
         and slot["pair"] == scopes and slot["contract_sha256"] == request["contract_sha256"]
         and slot["fiscal_formal"] == fiscal and slot["shared_lock"] == shared
         and acquired["lock"] == shared["path"] and acquired["device"] == shared["device"] and acquired["inode"] == shared["inode"]
         and type(acquired["fd"]) is int and acquired["fd"] >= 3
         and set(result["waits"]) == set(result["business"]) == set(native["original_A_B_phases"]) == {"daily", "month"}
         and result["status"] == "PASS_PAIR" and result["production"] is True and result["shared_fd_closed"] is True
         and result["explicit_unlock"] is result["formal_write"] is False
         and result["drain"]["all_other_openers_gone"] and not result["drain"]["other_openers"]
         and not result["problems"] and result["daily_plan"]["task"] == scopes[0]
         and clock(request["at"]) <= clock(acquired["at"]) <= clock(wait["at"]),
         "ORIGINAL_PAIR_ACTUAL_WAIT_REQUEST_SLOT_AND_INODE_REQUIRED")
    for role in ("daily", "month"):
        child_wait = exact(pin(job / f"{role}.exit.json"))
        child_ref, child_launch = verified_pair_child_launch(job, role, launch, slot_ref, result["acquisition"])
        branches = native["original_A_B_phases"][role]
        business = result["business"][role]
        need(child_wait == result["waits"][role] and child_wait["source"] == "OWN_SUBPROCESS_WAIT"
             and zero(child_wait["native_exit"]) and not child_wait["interruption"]
             and child_launch["pid"] == child_wait["pid"] and child_wait["launch"] == child_ref
             and branches["receipt"] == business["receipt"]
             and [branches["exits"][phase] for phase in ("compute", "check")] == business["exits"]
             and clock(acquired["at"]) <= clock(child_launch["at"]) <= clock(child_wait["at"])
             <= clock(result["drain"]["at"]) <= clock(wait["at"]), "ORIGINAL_EFFECTIVE_ROLE_LAUNCH_AND_WAIT_REQUIRED:" + role)
    return launch


'''


def exact_source(name, digest):
    raw = (HERE / name).read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError("SEALED_V1_CHANGED:" + name)
    return raw.decode()


def edit(source, old, new):
    if source.count(old) != 1:
        raise ValueError("V1_SCOPE_SITE_CHANGED:" + old)
    return source.replace(old, new)


def publish(name, source):
    path = HERE / name
    compile(source, str(path), "exec")
    if path.is_file():
        if path.read_text() != source:
            raise ValueError("PRESERVE_DIFFERENT_V2:" + name)
    else:
        with path.open("x") as stream:
            stream.write(source)


def main():
    chain = exact_source("chain.py", CHAIN_SHA)
    chain = edit(chain, "def pair_ready(", PAIR_READER + "def pair_ready(")
    old = '''    launch = exact(wait["launch"], PBOARD / "LAUNCH.json")
    result = exact(native["original_result"], PBOARD / "RESULT.json")'''
    new = '''    result = exact(native["original_result"], PBOARD / "RESULT.json")
    launch = verify_pair_children(PBOARD, fiscal["formal"], [DAY, MONTH], shared, wait, result, native, native["original_result"])'''
    chain = edit(chain, old, new)
    chain = edit(chain, 'and wait["source"] == post["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"',
                 'and wait["source"] == post["source"] == "ACTUAL_PARENT_WAIT"')
    old = '''        return result | {"status": "WAIT_ACTUAL_DAY10_MONTH43_NATIVE_RELEASE_AND_FORMAL_912_670",
                         "pending_receipt": str(PAIR_FINAL)}, 75'''
    new = '''        trace = {}
        if (PBOARD / "LAUNCH.json").is_file():
            launched_ref, launched, request_ref, _ = verified_pair_launch(PBOARD, fiscal["formal"], [DAY, MONTH])
            need(clock(cross_close["closed_at"]) < clock(launched["at"]), "PAIR_STARTED_BEFORE_CROSS128_RELEASE")
            trace = {"actual_pair_launch": launched_ref, "actual_pair_parent_pid": launched["pid"],
                     "actual_pair_dispatcher_pid": launched["dispatcher_pid"], "actual_pair_request": request_ref}
            slot_path, lease_path = (PBOARD / "JOINT_SLOT.json", PBOARD / "LOCK_ACQUIRED.json")
            if request_ref is not None and slot_path.is_file() and lease_path.is_file():
                slot_ref, lease_ref = pin(slot_path), pin(lease_path)
                slot, lease = exact(slot_ref), exact(lease_ref)
                request = exact(request_ref)
                need(slot["request"] == request_ref and slot["controller_identity"] == request["identity"]
                     and slot["fiscal_formal"] == fiscal["formal"] and slot["shared_lock"] == shared
                     and lease["pid"] == slot["controller_pid"] == launched["pid"]
                     and (lease["lock"], lease["device"], lease["inode"]) == (shared["path"], shared["device"], shared["inode"]),
                     "ACTUAL_RUNNING_PAIR_SLOT_OR_INHERITED_INODE_CHANGED")
                trace["actual_pair_child_launches"] = {role: verified_pair_child_launch(PBOARD, role, launched, slot_ref, lease_ref)[0]
                                                       for role in ("daily", "month")
                                                       if (PBOARD / f"{role}.launch.json").is_file()}
        return result | trace | {"status": "WAIT_ACTUAL_DAY10_MONTH43_NATIVE_RELEASE_AND_FORMAL_912_670",
                                 "pending_receipt": str(PAIR_FINAL)}, 75'''
    chain = edit(chain, old, new)
    publish("chain_v2.py", chain)

    managed = exact_source("managed.py", MANAGED_SHA)
    managed = edit(managed, 'CHAIN_ENTRY = HERE / "chain.py"', 'CHAIN_ENTRY = HERE / "chain_v2.py"')
    managed = edit(managed, CHAIN_SHA, sha256(chain.encode()).hexdigest())
    publish("managed_v2.py", managed)

    private = edit(exact_source("verify_private.py", PRIVATE_SHA), "import managed as m", "import managed_v2 as m")
    publish("verify_private_v2.py", private)


if __name__ == "__main__":
    main()
