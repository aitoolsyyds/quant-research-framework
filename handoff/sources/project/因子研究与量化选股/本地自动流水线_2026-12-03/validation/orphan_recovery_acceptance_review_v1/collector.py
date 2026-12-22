"""Reuse the fixed nine-pair writer after one exact compute-only orphan recovery."""
from hashlib import sha256
from pathlib import Path
import json
import re
import sys

HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[1]
LEGACY = HERE.with_name("automatic_stage_acceptance_v1")
LEGACY_SHA = "8d771b563e450863caf2e6b0b325c0f1f4e66a9363326ef68c9ef1f8ad527cc3"
RECOVERY = PIPE / "finite_fiscal_recovery_v1"
RECOVERY_SHA = "d97fdfa9edfc8c0754abe5c0d11af6221a1160022faa9132aeeabbab0faec710"
JOURNAL = RECOVERY / "real_once"
TASK = "fiscal162.201202.201203"
TOKEN = "REDACTED"
OWNER = dict(pid=38183, pgid=38183, start_identity="50cdb642adcd7bab5a37bd303b6435820494c4e628a5a7de89ed56172d6eb62c")
WORKER = dict(pid=82598, pgid=82598, start_identity="01bacb70fcddac34ac2895d962ca2f286e1d3f4b29e9dd07679a31c688bb9878")
ADAPTER = dict(pid=82600, pgid=82598, start_identity="286af681269ce0d53b843c938f1e14169b0b5da052bab5ecf17c6edbe4a7157b")
PREVIOUS_COLLECTORS = (55879, 93098)
MARKERS = {"worker_launched", "adapter_launched", "worker_completed"}


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def read_code(path, pin):
    need(path.resolve() == path and path.stat().st_size == pin["bytes"] <= 1 << 20,
         "FROZEN_CODE_PATH_OR_SIZE")
    raw = path.read_bytes()
    need(len(raw) == pin["bytes"] and sha256(raw).hexdigest() == pin["sha256"], "FROZEN_CODE_DRIFT")
    return raw


def legacy_pins():
    path = LEGACY / "delivery_manifest.json"
    manifest = json.loads(read_code(path, dict(bytes=path.stat().st_size, sha256=LEGACY_SHA)))
    pins = manifest["code_files"]
    need({p["path"] for p in pins} == {str(LEGACY / (n + ".py")) for n in ("collector", "ledger", "evidence")},
         "FROZEN_LEGACY_CODE_SCOPE")
    for pin in pins:
        read_code(Path(pin["path"]), pin)


legacy_pins()
sys.path.insert(0, str(LEGACY))
try:
    import evidence
    import collector as legacy
finally:
    sys.path.pop(0)
need(Path(legacy.__file__) == LEGACY / "collector.py" and Path(evidence.__file__) == LEGACY / "evidence.py",
     "FROZEN_COLLECTOR_MODULE_SCOPE")
old_native = evidence.native
old_adopted = legacy.adopted
old_export = legacy.export


def exact_doc(path, pin=None):
    value, observed = evidence.doc(path, pin)
    if pin is not None:
        need(observed == pin, "INCOMPLETE_OR_RELOCATED_RECOVERY_PIN")
    return value, observed


def gone(core, processes):
    need(all(core.process_identity(p["pid"]) is None for p in processes)
         and not {p["pgid"] for p in processes} & core.group_rss().keys(),
         "ORIGINAL_OR_RECOVERY_PROCESS_STILL_PRESENT")


def orphan_native(root, row, command, core, expected):
    """Check original marker bytes against the admitted pre-reconciliation proof."""
    need((row["compute_attempts"], row["check_attempts"], row["state"], row["phase"], row["mode"],
          row["calculated"], row["pid"], row["pgid"], row["start_identity"]) ==
         (1, 1, "passed", "check", "fresh", 1, None, None, None), "EXACT_ORPHAN_SETTLED_SQLITE_ATTEMPTS")
    path = root / "attempts" / TASK / "compute-001"
    term, exit_pin = exact_doc(path / "exit.json")
    need(term["phase"] == "compute" and term["mode"] == "fresh" and term["reason"] is None
         and term["supervisor_exit"] is None and term["reconciled_orphan"] is True,
         "ORPHAN_NATIVE_PHASE_OR_PARENT_STATUS")
    argv = core.digest(command)
    claimed = WORKER | dict(claim_token=TOKEN, argv_sha256=argv)
    launch, _ = exact_doc(path / "worker_launched.json", expected["proofs"]["worker_launched"])
    adapter, _ = exact_doc(path / "adapter_launched.json", expected["proofs"]["adapter_launched"])
    done, _ = exact_doc(path / "worker_completed.json", expected["proofs"]["worker_completed"])
    need(launch == claimed and adapter == claimed | dict(adapter_pid=ADAPTER["pid"],
          adapter_start_identity=ADAPTER["start_identity"]) and
         type(done["native_exit"]) is int and done == claimed | dict(adapter_pid=ADAPTER["pid"], native_exit=0),
         "ORPHAN_EXACT_ARGV_CLAIM_ADAPTER_WAIT")
    reconstructed = core.terminal_proof(path, launch, done)
    need(set(reconstructed["proofs"]) == MARKERS and reconstructed == expected and
         all(term[key] == value for key, value in reconstructed.items()) and
         type(term["native_exit"]) is int and type(term["schema_version"]) is int,
         "ORPHAN_RECONSTRUCTION_DIFFERS_FROM_ORIGINAL_PROOF")
    gone(core, (OWNER, WORKER, ADAPTER))
    return term, dict(exit=exit_pin, proofs=reconstructed["proofs"], pid=term["pid"], argv_sha256=argv)


def recovery_chain(context, refs):
    names = {"eligible_to_adopt", "scheduler_owns_queue", "scheduler_launch_intent",
             "scheduler_terminal", "old_nine_recovered"}
    need(set(refs) == names and not (JOURNAL / "halted.json").exists(), "EXACT_RECOVERY_JOURNAL_SCOPE")
    data = {n: exact_doc(JOURNAL / (n + ".json"), refs[n])[0] for n in names}
    eligible, owns, intent, terminal, final = (data[n] for n in (
        "eligible_to_adopt", "scheduler_owns_queue", "scheduler_launch_intent",
        "scheduler_terminal", "old_nine_recovered"))
    identities = {k: n["identity"] for k, n in context["nodes"].items()}
    code = eligible["code"]
    need(code["path"] == str(RECOVERY / "recovery.py") and code["sha256"] == RECOVERY_SHA,
         "ORIGINAL_RECOVERY_PROGRAM_VERSION")
    read_code(RECOVERY / "recovery.py", code)
    actual = eligible["proof"]
    need(all(row["effects"] is False for row in data.values()) and
         eligible["bundle"] == terminal["bundle"] == context["bundle"] and
         owns["crashed_owner"] == final["original_owner"] == OWNER and
         actual == owns["proof"] and actual["task"] == final["task"] == TASK and
         actual["worker"] == WORKER and actual["adapter"] == ADAPTER and actual["commits"] == 128 and
         type(actual["known_adapter_native_exit"]) is int and actual["known_adapter_native_exit"] == 0 and
         actual["orphan_wrapper_wait_exit"] is actual["crashed_scheduler_exit"] is
         terminal["original_scheduler_exit"] is terminal["orphan_wrapper_wait_exit"] is
         final["original_scheduler_exit"] is final["orphan_wrapper_wait_exit"] is None,
         "RECOVERY_SCOPE_OR_ORIGINAL_PARENT_EXIT_CHANGED")
    owner = final["new_owner"]
    python = PIPE.parents[1] / ".venv-qlib/bin/python"
    need(intent["argv"] == [str(python), "-B", "-u", code["path"], "_worker", refs["eligible_to_adopt"]["sha256"]]
         and terminal["eligibility"] == refs["eligible_to_adopt"] and terminal["source"] == "OWN_SUBPROCESS_WAIT"
         and type(terminal["native_exit"]) is int and terminal["native_exit"] == 0 and terminal["wait_stop"] is None
         and type(final["child_scheduler_native_exit"]) is int and final["child_scheduler_native_exit"] == 0
         and owner == owns["owner"] and type(owner["pid"]) is int and owner["pid"] > 0
         and owner["pgid"] == owner["pid"] == terminal["pid"] and owner["pid"] not in {OWNER["pid"], WORKER["pid"], ADAPTER["pid"]}
         and re.fullmatch(r"[0-9a-f]{64}", owner["start_identity"]) and final["old_nine"] == identities
         and final["status"] == "OLD_NINE_PASSED_AFTER_ORPHAN_ADOPTION"
         and final["compute_attempts"] == final["check_attempts"] == 1 and final["next_thirteen_started"] is False,
         "RECOVERED_OLD_NINE_CHILD_DID_NOT_CLOSE")
    gone(context["core"], (OWNER, WORKER, ADAPTER, owner))
    return actual["phase_terminal"]


def authorize(sha, context):
    legacy_pins()
    path = evidence.CTL / "自动财报162孤儿恢复验收收集器采用_v1.json"
    adopted, _ = exact_doc(path, {"path": str(path), "bytes": path.stat().st_size, "sha256": sha})
    manifest, manifest_pin = exact_doc(HERE / "delivery_manifest.json")
    need(adopted["schema_version"] == 1 and adopted["status"] == "ROOT_ADOPTED_OLD_NINE_ORPHAN_EXPORT"
         and adopted["stage"] == evidence.STAGE and adopted["efficacy_authorized"] is False
         and adopted["scope_bundle"] == context["bundle"] and adopted["collector_manifest"] == manifest_pin
         and adopted["task_id"] == TASK and adopted["prior_ledger_adoption_sha256"] ==
         "1705f0d00eeadac71d581e596f9de67cc5078740c066b9b35bd1f670c80d03b4",
         "EXACT_ORPHAN_COLLECTOR_ADOPTION_REQUIRED")
    (pin,) = manifest["code_files"]
    need(pin["path"] == str(HERE / "collector.py"), "ADOPTED_ORPHAN_COLLECTOR_ENTRY")
    read_code(HERE / "collector.py", pin)
    old_adopted(adopted["prior_ledger_adoption_sha256"], context)
    need(all(context["core"].process_identity(pid) is None for pid in PREVIOUS_COLLECTORS),
         "PREDECESSOR_COLLECTOR_STILL_PRESENT")
    return recovery_chain(context, adopted["recovery_journal"])


def bind_native(expected, reader=old_native):
    def native(root, task, row, phase, command, core):
        if (task, phase) == (TASK, "compute"):
            term, proof = orphan_native(root, row, command, core, expected)
            return term, proof
        return reader(root, task, row, phase, command, core)
    return native


def main():
    def adopted(sha, context):
        evidence.native = bind_native(authorize(sha, context))

    def export(context, memo):
        # Keep the predecessor's writer lock and three-file journal.
        need(all(context["core"].process_identity(pid) is None for pid in PREVIOUS_COLLECTORS),
             "PREDECESSOR_COLLECTOR_STILL_PRESENT")
        return old_export(context, memo)

    legacy.adopted = adopted
    legacy.export = export
    return legacy.main()


if __name__ == "__main__":
    raise SystemExit(main())
