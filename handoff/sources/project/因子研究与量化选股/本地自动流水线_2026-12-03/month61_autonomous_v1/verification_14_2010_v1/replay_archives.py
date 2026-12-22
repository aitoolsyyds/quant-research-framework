"""Run B121/B108 over one exact completed archive, without launching any calculation."""
import argparse
from collections import Counter
from contextlib import redirect_stdout
import os
from pathlib import Path
import shutil
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from annual import scope_slot
from archive import archive_controls,archived_ticket
from controls import MIB,PROJ,bound,doc,need,publish


APPROVED_SLOTS={(12,2010),(12,2011),(13,2010),(13,2011),(13,2012)}
EXPECTED_FILES={"verified_input_v1/sample_prefix.parquet",
                "expected_v1/expected_rows.jsonl.gz","expected_v1/dependency_nodes.jsonl.gz"}


def pinned_members(stored):
    result={}
    for ref in stored["commits"]:
        commit=bound(ref)
        for pin in [*commit["files"].values(),*commit["coordinate_pins"]]:
            p=Path(pin["path"])
            need(pin==result.get(p,pin),"ONE_EXACT_ARCHIVE_PIN_PER_PAYLOAD")
            result[p]=pin
    ready=bound(stored["independent_expected_ready"])
    expected_root=Path(stored["independent_expected_ready"]["path"]).parent
    expected={str(Path(p["path"]).relative_to(expected_root)):p for p in ready["files"]}
    input_ref=bound(expected["verified_input_v1/input_receipt.json"])
    for ref in [*(expected[n] for n in EXPECTED_FILES),*input_ref["public_reference_checkpoints"].values()]:
        p=Path(ref["path"])
        need(p.is_relative_to(expected_root) and p not in result,"EXACT_ARCHIVED_COMPARISON_INPUT")
        result[p]=ref
    for p,ref in result.items():
        need(p==p.resolve() and p.is_file() and p.stat().st_size==ref["bytes"],
             "ARCHIVED_COMPARE_OBJECT_PIN_OR_SIZE")
    need(sum(ref["bytes"] for ref in result.values())<=32*MIB,"ARCHIVED_COMPARE_ENCODED_CAP")
    return result


def one(scope,root):
    b,y=scope_slot(scope)
    need((b,y) in APPROVED_SLOTS,"ONLY_EXACT_FIVE_OLD_COMPLETE_YEARS")
    public,_=doc(HERE.parent/"PUBLIC_PLAN_READY.json")
    inventory=bound(public["inventory"])
    row,=(r for r in inventory["rows"] if (r["bucket"],r["year"])==(b,y))
    need(row["route"]=="UNBOOKED_COMPLETE_ARCHIVE_CANDIDATE" and root.parent==HERE and
         root.name==f"archive_{b:02}_{y}" and not root.exists(),"NEW_OWNED_ARCHIVE_REPLAY")
    stored=row["unbooked_producer"]
    index=inventory["legacy_paused_release_index"]
    preflight=archive_controls(row,index)
    checker,handoff,controls,wave,job,ticket,ticket_pin,ticket_path=archived_ticket(
        index,stored,(b,y),public["code"]["check"])
    resultset=pinned_members(stored)
    need(shutil.disk_usage(HERE).free>=8*2**30+64*MIB,"ARCHIVE_REPLAY_DISK_RESERVE")
    root.mkdir()
    expected={str(p):pin for p,pin in resultset.items()}
    readset=publish(root/"bounded_readset.json",dict(ticket=ticket_pin,source_index=index,
         scope=scope,archive_pins=list(expected.values()),encoded_cap=32*MIB,rss_cap=1024*MIB,
         comparison_threads=2,real_factor_calculation=False,effects=False))
    admitted=Counter()
    attempted=Counter()
    owned=Counter()
    active=True
    body={".parquet",".zip",".gz",".npz",".arrow",".pkl",".csv",".zst",".bin",".sqlite3"}
    failure=None
    def audit(event,args):
        if not active or event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0])).absolute()
        if not p.is_relative_to(PROJ):
            return
        need(not any("dependency_windows" in part for part in p.parts),"DEPENDENCY_WINDOWS_NOT_IN_ARCHIVE_SCOPE")
        if args[2]&(os.O_CREAT|os.O_WRONLY|os.O_TRUNC|os.O_RDWR):
            need(p.is_relative_to(root),"ARCHIVE_REPLAY_WRITES_ONLY_TO_OWNED_DIRECTORY")
        elif p.suffix in body:
            key=str(p)
            if p.is_relative_to(root):
                owned[key]+=1
            else:
                attempted[key]+=1
                need(key in expected and attempted[key]==1 and p.stat().st_size==expected[key]["bytes"],
                     f"ARCHIVE_UNEXPECTED_OR_REPEAT_BODY_OPEN:{p}")
                admitted[key]+=1

    sys.addaudithook(audit)
    print(f"MONTH61 archive compare {scope} native_pid={os.getpid()} objects={len(expected)}",flush=True)
    try:
        engine=handoff.engine(controls,ticket,ticket_pin,(b,y),job,wave["archive"],root)
        with redirect_stdout(sys.stderr):
            code=engine.compare(ticket_path,ticket_pin["sha256"])
        result,result_pin=doc(engine.output_location(b,y,ticket_pin["sha256"])/"result.json",cap=MIB)
        need(handoff.receipt_verified(result,code,ticket_pin["sha256"],y,job)
             and result["raw_market_opens"]==result["A73_quote_payload_opens"]==
             result["not_released_results_opened"]==result["labels_or_effects"]==0
             and result["peak_rss_bytes"]<=1024*MIB
             and set(admitted)==set(expected),"ARCHIVE_NUMERIC_AND_COMPLETE_INPUT_CLOSURE")
        events={e["path"]:{k:e[k] for k in ("path","bytes","sha256")}
                for e in result["real_output_and_oracle_read_events"]}
        need(all(events.get(path)==pin for path,pin in expected.items())
             and all(events.get(pin["path"])==pin for pin in stored["commits"]),"ARCHIVED_NUMERIC_REPLAY_PIN_CLOSURE")
        annual=result["years"][str(y)]
        replay=publish(root/"REPLAY_VERIFIED.json",dict(status="INDEPENDENT_ARCHIVE_COMPARISON_PASSED",
            scope=scope,pid=os.getpid(),comparison_exit=code,formal_keys=preflight["keys"],
            samples=annual["sample_keys"],differences=annual["differences"],original_ticket=ticket_pin,
            original_archive_entry=stored["ready"],original_native_exit=stored["compute_exit"],
            full_key_sha256=preflight["full_key_sha256"],readset=readset,result=result_pin,
            result_measurements=result["real_output_and_oracle_budget"],peak_rss_bytes=result["peak_rss_bytes"],
            real_factor_calculation=False,effects=False,live_scheduler_registered=False))
        print(replay)
    except BaseException as exc:
        failure=f"{type(exc).__name__}: {exc}"
        raise
    finally:
        active=False
        publish(root/"physical_io_audit.json",dict(scope=scope,pid=os.getpid(),completed=failure is None,
            external_attempted=dict(attempted),external_admitted=dict(admitted),own_reads=dict(owned),
            admitted_external_bytes=sum(expected[p]["bytes"] for p in admitted),failure=failure,
            real_production_started=False,effects=False))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scope")
    args=parser.parse_args()
    b,y=scope_slot(args.scope)
    one(args.scope,HERE/f"archive_{b:02}_{y}")
