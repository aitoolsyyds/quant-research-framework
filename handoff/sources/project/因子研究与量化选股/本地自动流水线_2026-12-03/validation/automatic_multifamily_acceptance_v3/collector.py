"""Same finite collector and writer, with a native-attested previous writer handoff."""
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[1]
V2 = HERE.with_name("automatic_multifamily_acceptance_v2")
V2_SHA = "ca420068d09a2b3f7486b64994a93dadfad799e367fb88fbfa2f9a32bea36557"
LOST_PTY = 3668
LOST_PID = 55879
REPLACEMENT = HERE/"observed_replacement_live.json"
REPLACEMENT_SHA = "1817f0aca1c0ddd52b6d8e8df2f0a02aa5636aa3092eae729362a4591c0641b4"
OLD_ADOPTION_SHA = "1705f0d00eeadac71d581e596f9de67cc5078740c066b9b35bd1f670c80d03b4"
CHUNK = re.compile(r"[0-9a-f]{6}|exec-[0-9a-f-]{36}")

# Validate predecessor code before importing it, and revalidate before export.
manifest_raw = (V2/"delivery_manifest.json").read_bytes()
if sha256(manifest_raw).hexdigest() != V2_SHA:
    raise ValueError("COLLECTOR_V2_MANIFEST_DRIFT")
for ref in json.loads(manifest_raw)["code_files"]:
    path = Path(ref["path"])
    if path.parent != V2 or path.resolve() != path:
        raise ValueError("COLLECTOR_V2_CODE_OUTSIDE_FROZEN_DIRECTORY")
    raw = path.read_bytes()
    if len(raw) != ref["bytes"] or sha256(raw).hexdigest() != ref["sha256"]:
        raise ValueError("COLLECTOR_V2_CODE_DRIFT")

sys.path.insert(0, str(V2))
spec = importlib.util.spec_from_file_location("_multifamily_frozen_v2", V2/"collector.py")
base = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = base
try:
    spec.loader.exec_module(base)
finally:
    sys.path.pop(0)

from observations import Cache, HEX, LEGACY, need, safe

CTL = base.CTL
WORK = base.WORK
ADOPTION = CTL/"自动多家族阶段验收收集器采用_v3.json"
original_authority = base.authority


def verify_v2(cache):
    manifest, _ = cache.doc(V2/"delivery_manifest.json", {"sha256":V2_SHA})
    for f in manifest["code_files"]:
        need(Path(f["path"]).parent == V2, "COLLECTOR_V2_CODE_OUTSIDE_FROZEN_DIRECTORY")
        cache.hash_file(f, limit=4<<20)


def positive_integer(value):
    return type(value) is int and value > 0


def check_old_argv(argv, cwd, adopted_sha):
    cwd = safe(Path(cwd))
    expect = PIPE.parent.parent/".venv-qlib/bin/python"
    framework = Path("/Library/Frameworks/Python.framework/Versions/3.12/Resources/Python.app/Contents/MacOS/Python")
    need(cwd in {PIPE,PIPE.parent.parent}
         and isinstance(argv,list) and len(argv) in {7,9,11} and all(isinstance(x,str) for x in argv)
         and Path(argv[0]) in {expect,framework} and argv[1:3] == ["-B","-u"]
         and (cwd/argv[3]).resolve() == LEGACY/"collector.py" and argv[4] == "follow",
         "NATIVE_V1_COLLECTOR_ARGV")
    options = argv[5::2]
    supplied = dict(zip(options,argv[6::2],strict=True))
    need(len(set(options)) == len(options)
         and set(options) <= {"--adoption-sha256","--interval","--timeout"}
         and supplied.get("--adoption-sha256") == adopted_sha, "NATIVE_V1_COLLECTOR_FLAGS")
    for flag,bound in (("--interval",60),("--timeout",14400)):
        if flag in supplied:
            need(isinstance(supplied[flag],str) and re.fullmatch(r"[1-9][0-9]*",supplied[flag])
                 and int(supplied[flag]) <= bound, "NATIVE_V1_COLLECTOR_BOUNDED_FOLLOW")


def verify_terminal(ctx, terminal, *, process=None):
    cache = ctx["cache"]
    witness = terminal["native_witness"]
    path = safe(Path(witness["path"]))
    need(path.parent in {CTL, PIPE/"controller_checks"} and path != ADOPTION, "NATIVE_TERMINAL_WITNESS_PATH")
    data = cache.bound(witness)
    launch, finish = data["launch"], data["terminal"]
    need(data["schema_version"] == 1 and data["status"] == "ROOT_OBSERVED_EXISTING_COLLECTOR_PTY_TERMINAL"
         and data["scope_bundle"] == ctx["base"]["bundle"] and data["collector_adoption_sha256"] == OLD_ADOPTION_SHA,
         "NATIVE_TERMINAL_WITNESS_SCOPE")
    need(positive_integer(launch["session"]) and positive_integer(finish["session"])
         and launch["session"] == finish["session"] and launch["session"] != LOST_PTY
         and positive_integer(launch["pid"]) and launch["pid"] != LOST_PID and positive_integer(finish["pid"]) and launch["pid"] == finish["pid"]
         and positive_integer(launch["pgid"])
         and isinstance(launch["chunk"],str) and CHUNK.fullmatch(launch["chunk"])
         and isinstance(finish["chunk"],str) and CHUNK.fullmatch(finish["chunk"])
         and launch["chunk"] != finish["chunk"] and type(finish["native_exit"]) is int and finish["native_exit"] == 0,
         "NATIVE_COLLECTOR_REAL_SESSION_AND_EXIT")
    need(terminal["native_exit"] == finish["native_exit"], "NATIVE_COLLECTOR_EXIT_CONFLICT")
    check_old_argv(launch["argv"], launch["cwd"], data["collector_adoption_sha256"])
    captured, captured_pin = cache.doc(REPLACEMENT, {"sha256":REPLACEMENT_SHA})
    starting = launch["start_identity"]
    need(captured["status"] == "REPLACEMENT_COLLECTOR_OBSERVED_LIVE_NO_TERMINAL_CLAIM"
         and data["observed_launch"] == captured_pin and isinstance(starting,str) and HEX.fullmatch(starting)
         and all(captured[key] == launch[key] for key in ("pid","pgid","start_identity","cwd","argv")),
         "NATIVE_COLLECTOR_LAUNCH_WITNESS_DRIFT")
    lost = data["superseded"]
    need(lost == dict(session=LOST_PTY,pid=LOST_PID,native_exit=None,status="NATIVE_HANDLE_LOST_EXIT_UNKNOWN"),
         "LOST_COLLECTOR_EXIT_MUST_REMAIN_UNKNOWN")
    lookup = ctx["core"].process_identity if process is None else process
    need(lookup(LOST_PID) is None, "SUPERSEDED_COLLECTOR_PID_STILL_PRESENT")
    observed = lookup(launch["pid"])
    need(observed is None, "NATIVE_COLLECTOR_PID_STILL_PRESENT")
    return dict(witness=witness,pid=launch["pid"],start_identity=starting,legacy_pty=launch["session"],
                native_exit=finish["native_exit"],pid_now_absent=True,superseded=lost)


def authority(expected_ctx, expected_sha):
    verify_v2(expected_ctx["cache"])
    # Reuse exact pin/selection, three destinations and existing v1 baseline checks.
    original = base.with_global(original_authority, ADOPTION=ADOPTION,HERE=HERE,WORK=WORK,CTL=CTL)
    pin = original(expected_ctx, expected_sha)
    adopted = expected_ctx["cache"].bound(pin)
    terminal = expected_ctx["cache"].bound(adopted["legacy_nine_terminal"])
    verify_terminal(expected_ctx, terminal)
    return pin


def install():
    base.HERE = HERE
    base.CTL = CTL
    base.WORK = WORK
    base.ADOPTION = ADOPTION
    base.authority = authority


def main(argv=None):
    verify_v2(Cache())
    install()
    return base.main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
