"""Enumerate six real phase-leading numerical requests before kernel computation."""
from support import *


def main():
    rt=runtime()
    dates=phase_dates(rt)
    proofs=[]
    before=None
    for index,day in enumerate(dates,1):
        records,blobs=native_inputs(rt,day)
        proof=dict(phase=index,day=day,records=records)
        if before:
            prev_records,prev_blobs=before
            proof["byte_prefix_of_previous"]={label:
                prev_blobs[label].startswith(blobs[label]) and records[label]["scope"]==prev_records[label]["scope"]
                and records[label]["seed_index"]==prev_records[label]["seed_index"] for label in KINDS}
            need(all(proof["byte_prefix_of_previous"].values()),"CONSECUTIVE_COLD_INPUTS_NOT_EXACT_PREFIX")
        before=records,blobs
        proofs.append(proof)
    old=load(W11/"ATTRIBUTION.json")
    by_runtime=load(V3/"RELEASE.json")
    seals=OUTPUT/str(N)/"source_frame"
    paths=sorted(OUTPUT.glob("RUN_*.jsonl"))
    recorded=[event["reuse"] for f in paths for text in f.read_text().splitlines()
              if (event:=json.loads(text)).get("event")=="NATIVE_READY"]
    need(len(recorded)==1 and recorded[0]["ht_builds"]==2 and recorded[0]["stc_builds"]==1,
         "ORIGINAL_FINAL_RUNTIME_RESET_EVIDENCE")
    answer=dict(status="SIX_REAL_PHASE_STARTS_WITH_EXACT_NESTED_NUMERICAL_PREFIX",
        worker_log=pin(V3_LOG),original_runtime_completion=[pin(f) for f in paths],sealed_source=[pin(seals/k) for k in
          ("window.parquet","window_manifest.json","BOUNDARY.json")],
        prior_cold_counts=old["cache"],actual_final_phase_counts=recorded[0],
        exact_prefix_cases=3*(len(proofs)-1),phase_requests=proofs,
        shorter_prefix_bars=sum(sum(row["records"][k]["bars"] for k in KINDS) for row in proofs[1:]),
        inferred_cold_start_kernel_calls=18,inferred_repeat_shorter_starts=15,
        inference="Original code makes a new per-process pool with no loader; the six actual first endpoints request identical start, scope and nested values. Exact counts are directly logged at phase 6; the five omitted counts are derived, not observed historical counters.",
        kernel_calls_in_probe=0,opens_production_lock=False)
    print(wire(save(HERE/"PREFIX_PROOF.json",answer)).decode())


if __name__=="__main__":
    main()
