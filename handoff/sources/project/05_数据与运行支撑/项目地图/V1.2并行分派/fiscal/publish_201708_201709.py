"""Register the independently reviewed mixed fiscal recovery through the original writer."""
from importlib.util import module_from_spec, spec_from_file_location
from datetime import datetime, timezone
import json
from pathlib import Path
from types import FunctionType


HERE = Path(__file__).resolve().parent


def module(name, path):
    spec = spec_from_file_location(name, path)
    result = module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def run():
    audit = module("fiscal_mixed_audit", HERE / "wave2/audit_posting.py")
    compatible = module("adopted_fiscal_mixed_route", HERE / "wave3/fiscal201708_mixed.py")
    writer = audit.L
    target = audit.T
    work = target.v1.previous.WORK
    receipt = audit.data(HERE / "wave2/proof_final/verification.json")
    ref = receipt["artifact"]
    assert ref["sha256"] == compatible.CANDIDATE_SHA
    candidate = audit.checked(ref)
    collect = FunctionType(writer.commit.__code__, writer.commit.__globals__ |
                           {"changes": audit.changes_for(candidate)})
    with writer.writer(work):
        journal = work / "active.json"
        if journal.exists():
            pending = audit.data(journal)
            assert pending["tasks"] == [audit.TASK], "EXISTING_JOURNAL_BELONGS_TO_ANOTHER_TRANSACTION"
            writer.recover(audit.CTL, work)
        context, old = target.lc.load()
        before = audit.projected_state(audit.CTL, context["base"], candidate)
        assert before["raw"] == old["raw"], "BASELINE_CHANGED_DURING_READ"
        snapshots, _ = audit.E.snapshot(context["base"])
        pending = snapshots[audit.TASK]
        prior_evidence, _ = audit.verify_prior_with_mixed(context, before, candidate)

        if audit.TASK not in before["index"]["pairs"]:
            assert {name: writer.sha(blob) for name, blob in before["raw"].items()} == receipt["before_official"]
            assert audit.mixed_record(context["base"], pending) == candidate

        def stable_sources(_file):
            newest, _ = audit.E.snapshot(context["base"])
            assert newest[audit.TASK] == pending, "OLD_PENDING_SLOT_CHANGED"
            target.recheck(prior_evidence)

        applied = collect(audit.CTL, work, before, [candidate], before_replace=stable_sources)
        after = compatible.read_ledger(target, audit.CTL, context["base"])
        verified_prior, pins, source_routes = compatible.verify_prior(
            target, context, after, target.N["verify_recovery"](context["base"]))
        assert verified_prior == after["index"]["pairs"]
        assert source_routes[audit.TASK] == compatible.ROUTE
        expected_months = len(before["official"]) + (2 if applied else 0)
        expected_keys = sum(before["official"].values()) + (755892 if applied else 0)
        assert len(after["official"]) == expected_months and sum(after["official"].values()) == expected_keys
        assert collect(audit.CTL, work, after, [candidate], before_replace=stable_sources) == []
        assert audit.projected_state(audit.CTL, context["base"], candidate)["raw"] == after["raw"]
        assert not journal.exists()
        return dict(status="FORMAL_MIXED_RECOVERY_ACCEPTED", task=audit.TASK, added=applied,
                    months_accepted=len(after["official"]), keys_accepted=sum(after["official"].values()),
                    replay_added=0, prior_evidence_pins_verified=len(pins), old_scheduler_change=False,
                    legacy_resume_requires_queue_exclusion=True, before=receipt["before_official"],
                    after={name: writer.sha(blob) for name, blob in after["raw"].items()},
                    at=datetime.now(timezone.utc).isoformat())


if __name__ == "__main__":
    result = run()
    destination = HERE / "formal_201708_201709_acceptance.json"
    if not destination.exists():
        with destination.open("x", encoding="utf-8") as handle:
            json.dump(result, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
    print(json.dumps(result, ensure_ascii=False))
