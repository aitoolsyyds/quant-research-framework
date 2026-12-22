"""Build a version-bound compact shadow from sealed rows, with exactly three value changes."""
from collections import Counter
import json
from pathlib import Path
import shutil

from pyarrow.parquet import ParquetFile

from native_replay import (COMPONENT,MANIFEST,ORIGINAL,ORIGINAL_NATIVE,PRIOR,REPLAY,
                           VERSION,WORK,boundary,original_closed,p,read_ref,runtime)

SHADOW = WORK/"compact_shadow"
SHADOW_NATIVE = SHADOW/str(p.NATIVE)
RESULT = WORK/"COMPACT_RECONSTRUCTION.json"


def copy_bound(ref,target):
    source=read_ref(ref)
    assert source.is_relative_to(ORIGINAL) and target.is_relative_to(SHADOW)
    with source.open("rb") as src,target.open("xb") as dst:
        shutil.copyfileobj(src,dst)
    actual=p.prior.pin(target)
    assert actual==ref|dict(path=str(target))
    return actual


def rewrite():
    initial,failures=original_closed()
    boundary()
    rt=runtime()
    original=p.prior.read(p.RUN/"READBACK.json")
    baseline_scope=p.prior.read(ORIGINAL/"SCOPE.json")
    scoped_manifest=p.prior.read(MANIFEST)
    assert scoped_manifest["loaded_candidate"]==p.prior.pin(COMPONENT)
    native_replay=p.prior.read(REPLAY)
    assert native_replay["manifest"]==p.prior.pin(MANIFEST) and native_replay["dates"]==252
    assert set(native_replay["rows"])==set(rt.targets[p.NATIVE])
    expected_changes={tuple(item["key"]) for item in failures["mismatches"]}
    assert len(expected_changes)==3
    records=p.prior.read(ORIGINAL_NATIVE/"READY.json")
    source_window=p.prior.pin(ORIGINAL_NATIVE/"coordinate_window.parquet")
    window=rt.codec.Window(rt.codec.table_from_pin(source_window,"window",16<<20))
    check=rt.annual.read_committed
    keyspec=rt.annual.KEY
    assert keyspec == ("period_id","security_id","source_id","component_id")
    candidate_input=p.E.digest(dict(version=VERSION,baseline=baseline_scope["input"],
                                   binding_manifest=p.prior.pin(MANIFEST),physical_axis=baseline_scope["schedule"],
                                   behavior="STD5_exact_equal_positive_closes"))
    binding=baseline_scope|dict(input=candidate_input)
    assert binding["input"]!=rt.req["input_manifest_sha256"]
    SHADOW_NATIVE.mkdir(parents=True)
    target_window=copy_bound(source_window,SHADOW_NATIVE/"coordinate_window.parquet")
    p.prior.write(SHADOW/"SCOPE.json",binding)

    book=rt.book(rt.codec)
    target_blocks=[]
    changes=[]
    pairs_checked=0
    all_rows,tally=0,Counter()
    dates=rt.targets[p.NATIVE]
    catalog=set(map(tuple,rt.spec["catalog_components"]))
    for offset,ref in zip(reversed(range(0,len(dates),4)),records["blocks"],strict=True):
        old_block=ORIGINAL_NATIVE/f"block_{offset:03d}"
        old_commit=p.prior.read(read_ref(ref))
        assert Path(ref["path"])==old_block/"COMMIT.json"
        assert old_commit["binding"]==baseline_scope and old_commit["window"]==source_window
        evidence=[]
        keys,counts=check(rt.codec,old_commit,old_block,book,window,absorb=True,visit=evidence.append)
        assert keys==rt.annual.expected_grid(catalog,p.NATIVE,dates[offset:offset+4])
        all_rows+=len(keys)
        tally.update(counts)
        candidates=[]
        updated_keys=[]
        for row in evidence:
            day,security,source,component=(row[k] for k in keyspec)
            candidate=native_replay["rows"][day].get(source)
            if candidate is None:
                candidates.append(row)
                continue
            pairs_checked+=1
            meta=lambda item:{k:v for k,v in item.items() if k!="raw"}
            assert rt.core.wire(meta(row))==rt.core.wire(meta(candidate)), (day,source,"emission metadata drift")
            old_val,new_val=row["raw"],candidate["raw"]
            differs=rt.core.wire(old_val)!=rt.core.wire(new_val)
            assert differs==((day,source) in expected_changes), (day,source,old_val,new_val)
            if differs:
                assert component==source=="QLIB::STD" and row["status"]==candidate["status"]=="FINITE"
                changes.append(dict(key=[day,security,source,component],original=old_val,candidate=new_val,
                                    dependencies=list(row["dependency_locators"]),score=row["signal_available_at"],
                                    qualification=row["qualification_asof_at"],
                                    latest_input_available_at=row["latest_input_available_at"],
                                    actual_available_at=row["actual_available_at"],actual_published_at=row["actual_published_at"]))
                updated_keys.append((day,source))
            candidates.append(candidate)

        target=SHADOW_NATIVE/old_block.name
        target.mkdir()
        refs={}
        canonical=old_commit["canonical"]
        if updated_keys:
            original_tables, original_canonical=rt.codec.encode(evidence,window)
            shadow_tables, canonical=rt.codec.encode(candidates,window)
            assert original_canonical==old_commit["canonical"]
            assert canonical!=old_commit["canonical"]
            assert original_tables.keys()==shadow_tables.keys()
            for name in original_tables:
                if name != "facts":
                    assert original_tables[name].equals(shadow_tables[name]),name
            before=ParquetFile(old_block/"facts.parquet").read()
            assert before.equals(original_tables["facts"])
            fields=before.schema.names
            assert before.drop(["raw_bits"]).equals(shadow_tables["facts"].drop(["raw_bits"]))
            assert sum(a!=b for a,b in zip(before["raw_bits"].to_pylist(),shadow_tables["facts"]["raw_bits"].to_pylist(),strict=True))==len(updated_keys)
            refs["facts"]=rt.codec.write_parquet(target/"facts.parquet",shadow_tables["facts"])
        for name,table_pin in old_commit["tables"].items():
            if name not in refs:
                assert Path(table_pin["path"])==old_block/(name+".parquet")
                refs[name]=copy_bound(table_pin,target/(name+".parquet"))
        new=old_commit|dict(binding=binding,window=target_window,canonical=canonical,tables=refs)
        commit=target/"COMMIT.json"
        p.prior.write(commit,new)
        target_blocks.append(dict(commit=p.prior.pin(commit),predecessor_commit=ref,changed_keys=updated_keys))

    assert (all_rows,pairs_checked,len(changes),len(target_blocks))==(79632,504,3,63)
    assert dict(tally)==records["states"]==original["states"]
    assert len({tuple((row["key"][0],row["key"][2])) for row in changes})==3
    native=SHADOW_NATIVE/"READY.json"
    ready=SHADOW/"READY.json"
    p.prior.write(native,dict(binding=binding,keys=all_rows,states=dict(tally),blocks=[rec["commit"] for rec in target_blocks]))
    p.prior.write(ready,dict(binding=binding,keys=all_rows,states=dict(tally),natives=[p.prior.pin(native)],effects=False))
    same_table_count = sum(7-int(bool(row["changed_keys"])) for row in target_blocks)
    outcome=dict(status="COMPLETE_ISOLATED_COMPACT_SHADOW_ONLY",version=VERSION,at=p.wave.now(),
                 candidate_binding=binding,production_binding=baseline_scope,shadow_root=p.prior.pin(ready),
                 shadow_native=p.prior.pin(native),new_coordinate_path=target_window,original_coordinate=source_window,
                 blocks=target_blocks,canonical_rows_checked=all_rows,c39_rows_metadata_checked=pairs_checked,
                 unchanged_row_count=all_rows-len(changes),byte_identical_parquet_members=same_table_count,
                 changed_fact_parquet_members=441-same_table_count,states=dict(tally),value_changes=changes,
                 original_independent_failure=p.prior.pin(PRIOR/"RESULT.json"),
                 original_numeric_sample_count=0,official_adoption_authorized=False,
                 production_compute_invocations=0,lock_attempts=0,ledger_writes=0)
    p.prior.write(RESULT,outcome)
    print(json.dumps(dict(result=p.prior.pin(RESULT),changed_tables=outcome["changed_fact_parquet_members"],
                          same_members=same_table_count,rows=all_rows),ensure_ascii=False))


if __name__ == "__main__":
    rewrite()
