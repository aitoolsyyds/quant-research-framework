"""Use the actual terminal artifacts to release Wave 7's original queue."""
from collections import Counter
from pathlib import Path
import json
import sys

import run_wave7 as wave

prior,E,WORK=wave.prior,wave.E,wave.WORK
PARALLEL=wave.PARALLEL
original_state=wave.live_state


def verified(ref):
    p=Path(ref["path"])
    assert prior.pin(p)==ref,("EVIDENCE_DRIFT",p)
    return prior.read(p)


def admitted_state():
    state=original_state()
    monthly_path=PARALLEL/"monthly/wave9/RESULT.json"
    monthly=prior.read(monthly_path)
    b=monthly["B_43_2013"]
    assert monthly["status"]=="PASS" and b["B_summary"]["full_keys"]==22997
    assert b["B_summary"]["sample_keys"]==1464 and b["B_summary"]["differences"]==dict(sample=0,structure=0)
    verified(b["verification"])
    for phase in ("native_compute","native_check"):
        item=b[phase]
        terminal=verified(item["receipt"])
        assert item["exit_code"]==item["supervisor_exit"]==0
        assert terminal["native_exit"]==terminal["supervisor_exit"]==0 and terminal["reason"] is None
        assert terminal["adapter_pid"]==item["adapter_pid"]
    assert (PARALLEL/"monthly/wave9/production_run.exit").read_text().strip()=="0"

    day_path=PARALLEL/"daily6/wave3/RESULT.json"
    daily=prior.read(day_path)
    assert daily["scope_id"]=="other39-daily6.50.2023"
    assert daily["status"]=="PASS"
    assert daily["structure"]==dict(checked=72444,differences=0,expected=72444,mode="full")
    assert daily["independent_comparison"]==dict(checked=72,differences=0,expected=72,
                                                 mode="prespecified_sample")
    refusal=daily["original_path_refusal"]
    failed=verified(refusal["exit"])
    assert failed["native_exit"]==1 and failed["native_wait"] is True
    log=Path(refusal["log"]["path"])
    assert prior.pin(log)==refusal["log"]
    assert all(t in log.read_text() for t in ("path.is_relative_to(BOARD)","pin_path_or_budget","REQUEST.json"))
    for item in daily["native"].values():
        native_exit=verified(item["exit"])
        assert native_exit["native_exit"]==native_exit["supervisor_exit"]==0
        assert native_exit["reason"] is None
    assert (PARALLEL/"daily6/wave3/board-run.exit").read_text().strip()=="0"
    assert state["daily_50_2023_terminal_readbacks"]==[prior.pin(day_path)]

    fiscal_path=PARALLEL/"fiscal/wave10/RESULT.json"
    fiscal=prior.read(fiscal_path)
    assert fiscal["production_status"]=="PASS"
    assert fiscal["business_evidence"]["differences"]==0
    for v in fiscal["native_exits"].values():
        b=fiscal["native_exits"].get("compute")
        if isinstance(v,dict) and "receipt" in v and "metadata" in v:
            actual=verified(v["receipt"])
            assert actual["exit_code"]==0 and actual["source"]=="OWN_SUBPROCESS_WAIT"
    assert state["predecessor_fiscal_terminal_zero"]

    queue=prior.read(WORK/"QUEUE.json")
    start=prior.read(WORK/"STARTUP.json")
    assert queue["candidate_order"]==list(wave.launch.CANDIDATES)==[186819,188803]
    for ref in queue["exact_inputs"]+queue["prepared_price_parts"]:
        p=Path(ref["path"])
        assert p.stat().st_size==ref["bytes"]
        if p.suffix!=".parquet":
            assert prior.pin(p)==ref
    _,ctx=wave.launch.context()
    assert ctx[1]["parts"]==start["source_prepared_parts"]==queue["prepared_price_parts"]
    assert not (WORK/"TRIALS.jsonl").exists()
    for n in queue["candidate_order"]:
        wave.no_duplicate(n)
        manifest=wave.launch.check_manifest(n)
        assert manifest["price_parts"]==queue["prepared_price_parts"]
        assert not manifest["prespecified_keys"]
    actual=dict(state,monthly_43_2013_independent_receipt=prior.pin(monthly_path),
                daily_50_2023_original_path_refusal=refusal,
                daily_50_2023_later_success=prior.pin(day_path),
                fiscal_201710_201711_result=prior.pin(fiscal_path),
                technical_original_release=prior.pin(wave.launch.SCOPE/"PRODUCTION_RELEASE.json"),
                queued_candidate_controls=queue["exact_inputs"],
                roster_original_guard_only_requires_same_technical_scope=True,
                monthly_receipt_route="Use original native wait receipts and named B_43_2013 verifier from wave9's actual RESULT.json",
                daily_guard_bypassed=False,production_order_cleared=True)
    prior.write(WORK/"RUNTIME_ADMISSION.json",actual)
    return actual


if __name__=="__main__":
    # Keep the original staged runner, pins and preparation receipt intact.
    # The revised observation recognizes the actual named MONTH61 receipt.
    wave.live_state=admitted_state
    sys.exit(wave.run())
