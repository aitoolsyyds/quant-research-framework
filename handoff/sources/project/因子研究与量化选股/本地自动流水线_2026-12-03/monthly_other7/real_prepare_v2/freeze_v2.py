"""Freeze only this owned integration and preparation result."""
import json
from pathlib import Path
import shutil

from parquet_scope import HERE, MIB, doc, publish, read, require
from prepare import mdigest


def main():
    prepared, readiness=doc(HERE/"B_SHARED_INPUT_READY.json")
    result, run=doc(HERE/"PREPARED_INPUT_READY.json")
    budget, actual=doc(HERE/"exact_read_budget.json",2*MIB)
    ledger, observed=doc(HERE/"native_read_ledger.json",2*MIB)
    candidate, plan=doc(HERE/"real_candidate_plan.log",2*MIB)
    age, tests=doc(HERE/"age_synthetic_verification.json")
    require(prepared["sha256"]=="9c765941d071874f51226cfcf9d3dc9d8138fca24db3e90f0c4d5195cffcf1fb" and
            readiness["preparation_ready"]==result and readiness["reads"]==ledger and
            actual["exact_narrow_column_bytes"]==observed["source_numeric_io_total"]==263101519 and
            len(observed["native_workers"])==16 and all(x["native_exit"]==0 for x in observed["native_workers"])
            and readiness["source_cells"]==96015 and plan["dry_run"] is True and len(tests["checks"])==20,
            "FINAL_SCOPE_READBACK")
    payload_pins=[readiness["source_packet"],run["prepared_input"],actual["footer_archive"]]
    for p in payload_pins:
        require(Path(p["path"]).stat().st_size==p["bytes"],"OWNED_PAYLOAD_SIZE_DRIFT")
    require(not (HERE/"candidate_state").exists() and not (HERE/"candidate_result/value_201001.json").exists(),
            "NO_REAL_COMPUTE_OR_STATE_STARTED")
    record=publish(HERE/"native_execution.json",dict(
        footer_preflight=dict(tool_chunk="be5f22",session=87666,pid=35844,native_exit=0),
        real_supply=dict(tool_chunk="b29c54",session=67872,pid=37119,native_exit=0),
        gzip_validation=dict(tool_chunk="45f656",pid=37778,native_exit=0),
        age_artificial=dict(tool_chunk="032a73",pid=tests["pid"],native_exit=0),
        parquet_artificial=dict(tool_chunk="42659d",pid=37941,native_exit=0,checks=3,
                                first_failure="Fixture temporary directory was a symlink spelling; canonical path retest passed."),
        scheduler_dry_run=dict(tool_chunk="d3b0d3",native_exit=0,task_identity=plan["tasks"][0]["identity"],
                               config_sha=plan["versions"]["config_sha256"],policy_sha=plan["versions"]["policy_sha256"]),
        original_source_or_effect_calls=0))
    members=[read(p,16*MIB)[0] for p in sorted(HERE.glob("*")) if p.is_file() and
             p.name not in {Path(x["path"]).name for x in payload_pins}]
    members.extend(read(f,8*MIB)[0] for f in sorted((HERE/"owned_chunks").glob("*")) if f.is_file())
    members.extend(payload_pins)
    total=sum(x["bytes"] for x in members)
    require(total<=256*MIB and shutil.disk_usage(HERE).free>=8*1024*MIB,"FINAL_OUTPUT_DISK_CAP")
    manifest=publish(HERE/"delivery_manifest_v2.json",dict(
        members=members,member_count=len(members),output_file_bytes=total,
        note="Body payload hashes proven by prep/compression passes. Freeze readback verifies their retained sizes.",
        source_footer_bytes=actual["source_read_ledger"]["parquet_source_footer_bytes"],
        source_column_bytes=observed["source_numeric_io_total"],native_execution=record,real_factor_execution=False))
    top=publish(HERE/"MONTHLY_OTHER_V2_READY.json",dict(
        status="JAN2010_REAL_PREPARED_AND_AGE2_ARTIFICIAL_CANDIDATE",manifest=manifest,
        input_for_b=prepared,exact_read_budget=budget,calculation_candidate_plan=candidate,
        age_artificial_evidence=age,formal_months=192,first_requested_keys=5190,
        real_compute_started=False,efficacy_started=False))
    print(json.dumps(dict(ready=top,manifest=manifest,members=len(members),actual_output_bytes=total),ensure_ascii=False))


if __name__=="__main__":
    main()
