"""Document how this candidate's source manifest was pinned; replay uses the existing manifest."""
from replay import CASES, GC, HERE, MONTHLY, POST, SCHEMA, pin, write

refs = {POST, *(GC / f for f in ("gc_common.py", "collect.py", "run.py")),
        MONTHLY / "wave28/checkpoint_review/CHECKPOINT_READBACK.json"}
formal = MONTHLY / "wave28/formal_receive_candidate"
refs.update(formal / f for f in ("接收说明.md", "CANDIDATE_B_RECORD.json",
                                 "MODERATOR_FORMAL_ACCEPTANCE.json", "rehearse.py"))
failures = set()
for name, (sub, attempt, b, supp, *_) in CASES.items():
    lane = MONTHLY / ("checkpoint_recovery_" + name)
    src = lane / sub
    supplement = lane / "supplemental_numeric_independent"
    refs.update(lane / f for f in ("HANDOFF.md", "audit.py"))
    refs.update(src / f for f in ("check_mixed.py", "compute.py", "run_compute.py", "A92_DISPATCH.diff",
                                  b + "/MIXED_B_COMPARISON.json", b + "/RESOURCE.json"))
    refs.update(supplement / f for f in ("HANDOFF.md", "bindings.json", "verify.py", supp + ".exit.json"))
    refs.update((supplement / supp).glob("*"))
    for tag in (("compute-002", "compute-003") if name == "41_2012" else ("compute-001", "compute-002")):
        refs.update(src / f for f in (tag + ".log", tag + "/STARTED.json", tag + "/RESOURCE.json",
                                      tag + "/a92_candidate_dispatch.py"))
        if name != "41_2012" or tag == "compute-003":
            refs.update((src / (tag + ".exit.json"), src / tag / "new_output/CANDIDATE_OUTPUT.json"))
    if name == "41_2012":
        refs.update((src / "HANDOFF.md", lane / "run-003/PROVENANCE.json",
                     lane / "run-003/B_PREFIX_COMPARISON.json"))
        failures.update(lane / f for f in ("ENTRY_SURFACE_READBACK.json", "run-003/RELOCATION_AND_A92.json",
                                           "run-003/ANNUAL_CLI_REFUSAL.json", "run-001.log"))
        failures.update(src / f for f in ("compute-001.log", "compute-002.log", "check-001.log"))
    else:
        refs.add(lane / "PREFLIGHT.json")
        failures.update(lane / f for f in ("NATIVE_ENTRY_READBACK_002.json", "preflight-001.log", "preflight-001.exit"))
    failures.update(supplement / f for f in ("run-001.log", "run-001.exit.json"))
write(HERE / "SOURCES.json", dict(schema=SCHEMA, references=[pin(p) for p in sorted(refs - failures)],
                                  failure_references=[pin(p) for p in sorted(failures)]))
