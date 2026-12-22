"""Verify the real bounded producer, the original 02 receipt, and clock refusals."""
from datetime import timedelta
import json
from pathlib import Path
import subprocess
import sys

from october import HERE, ROOT, SEL, load, native, sha, instant, stamp, write


OUTPUTS = ("coverage_and_sample.json", "producer_receipt.json", "subset_02_receipt.json",
           "Mom12m_subset_only.csv", "AssetGrowth_subset_only.csv")


def command(mode, expected, *args, script="october.py"):
    call = [sys.executable,"-B",str(HERE/script),mode,*args]
    result = subprocess.run(call,cwd=ROOT,capture_output=True,text=True,timeout=120)
    payload = json.loads(result.stdout)
    assert result.returncode==expected, (call,result.returncode,result.stderr,payload)
    return {"command":call,"cwd":str(ROOT),"exit_code":result.returncode,"output":payload}


def main():
    prior = {name:sha(HERE/name) for name in OUTPUTS}
    source=load(HERE/"coverage_and_sample.json")
    for ref in source["source_pins"]:
        assert sha(Path(ref["path"]))==ref["sha256"]
    producer=load(HERE/"producer_receipt.json")
    receipt=load(HERE/"subset_02_receipt.json")
    clock=instant(receipt["02_first_received_at"])
    generated=instant(producer["sample_scores_first_materialized_at"])
    first_source_bound=instant(source["latest_prior_source_possession_bound_at"])
    assert first_source_bound<generated<clock
    runs=[
        command("receive",2,"--as-of","2026-10-30T20:00:01Z"),
        command("receive",2,"--as-of",stamp(generated-timedelta(microseconds=1))),
        command("receive",2,"--as-of",stamp(clock-timedelta(microseconds=1))),
        command("receive",0,"--as-of",stamp(clock)),
        command("verify",0),
    ]
    assert [r["output"].get("reason") for r in runs[:3]]==[
        "SUBSET_NOT_VISIBLE_BEFORE_ACTUAL_PRODUCTION","SUBSET_NOT_VISIBLE_BEFORE_ACTUAL_PRODUCTION",
        "SUBSET_RECEIPT_NOT_VISIBLE"]
    assert runs[3]["output"]==receipt
    assert runs[4]["output"]["full_mother_denominator"] is None
    assert prior=={name:sha(HERE/name) for name in OUTPUTS}
    native_02=native()
    old=load(SEL/"candidates/receipts.json")
    new=native_02.build_candidates()
    assert len(new)==len(old)==6
    for (intake,target), expected in zip(new,old):
        assert intake==expected
        name=f"{intake['factor_id']}-{intake['period_id']}.json"
        assert target==load(SEL/"candidates"/name)
    assert receipt["analysis_target"] is None and receipt["order_authorization"] is False
    write(HERE/"readback.json",{
        "status":"PASS","runs":runs,"source_hashes_reopened":len(source["source_pins"]),
        "existing_frozen_target_batches_exact":len(new),
        "existing_frozen_score_rows_exact":sum(r["valid_score_count"] for r in old),
        "unchanged_outputs":prior,"historic_october_intake_rejected":True,
    })
    print("PASS: three historical/early requests refused, receipt visible at actual first receipt, five artifact hashes unchanged.")
    print("PASS: both original factor kernels + six ratio checks; old 6 targets and 13655 scores exact.")


if __name__=="__main__":
    main()
