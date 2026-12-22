"""Independent readback of the 12 committed cache-trial blocks after a receipt assertion."""
from shared import *


def main():
    actual_path=HERE/"runs/hot.json"
    timed=read(actual_path)
    err=match(timed["stderr"])
    need(timed["exit"]==1 and timed["watchdog"] is None and timed["max_sampled_worker_rss"]<MAX_RSS
         and "FULL_STAGE_CACHE_HITS_WITHOUT_REBUILD_OR_WRITE" in err.read_text(),"PRESERVE_LATE_COUNTER_RECEIPT_ERROR")
    req,rel,root,native=input_docs()
    a=read(HERE/"BASELINE.json")
    out=HERE/"native_hot"
    journal,=out.glob("RUN_*.jsonl")
    events=[__import__("json").loads(x) for x in journal.read_text().splitlines()]
    need(events[0]["event"]=="START" and events[0]["pid"]==timed["pid"] and
         events[-1]==dict(event="SYNTHETIC_INTERRUPT_AFTER_COMMIT",native=ID,offset=12) and
         [x["offset"] for x in events if x["event"]=="BLOCK_COMMITTED"]==list(OFFSETS[PREFIX:PREFIX+NEXT]),
         "ACTUAL_NATIVE_STAGE_12_COMMITS_BEFORE_RECEIPT_FAILURE")
    expected=[compare_block(out,off,native) for off in OFFSETS[:PREFIX+NEXT]]
    matching=expected[PREFIX:]
    need(len(matching)==12 and all(x["row_sha"]==y["row_sha"] and x["table_sha_values"]==y["table_sha_values"]
         for x,y in zip(matching,a["new_blocks"],strict=True)),"HOT_BLOCKS_AND_PREFIX_AGREE_COLD_AND_ACCEPTED")
    snapshot=HERE/"cache_hot"/str(ID)/"2010"/"CURRENT.cache"
    with snapshot.open("rb") as f:
        header=__import__("json").loads(f.readline())
        payload=f.read()
    ctrl=read(HERE/"CONTROL.json")
    need(header["payload_sha256"]==sha(payload)==ctrl["v2_payload"]["sha256"] and not snapshot.with_name("NEXT.cache").exists(),
         "ACTUAL_HOT_ENVELOPE_RETAINED")
    scope=dict(complete=False,published=12,keys=75840,opens=[])
    obj=dict(status="COMMITTED_12_CACHED_TRIAL_BLOCKS_READ_BACK_AFTER_RECEIPT_ASSERTION",pid=timed["pid"],
          result=scope,observed_process_elapsed_s=timed["elapsed_s"],observed_rss_sampled=timed["max_sampled_worker_rss"],
          native_phase_elapsed_s=None,captured_cache_hits=None,
          new_blocks=matching,unchanged_prefix_blocks=48,current_snapshot=pin(snapshot),
          cache_seed=dict(written_bytes=pin(snapshot)["bytes"],file_replacements_in_the_run=0,source_v2=ctrl["v2_cache"]),
          receipt_failure=pin(err),original_execution=pin(actual_path),journal=pin(journal),
          limitation="Twelve actual native commits were durable. The trial applied a 12-day counter formula to 48 days before writing the final receipt. Detailed in-process counters/native-subtimer were not persisted; the outer actual wall and RSS survive.",
          reassess="Separate pinned re-open exercises the actual retained snapshot and corrected read-side gate. Numeric output equivalent by all seven Parquet files and canonical row digest per block.")
    print(wire(write(HERE/"HOT.json",obj)).decode())


if __name__=="__main__":
    main()
