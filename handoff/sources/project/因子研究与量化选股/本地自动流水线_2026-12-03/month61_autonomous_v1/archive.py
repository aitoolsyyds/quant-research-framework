"""Verify archived MONTH61 output against its original trajectory without recomputing it."""
import argparse
from contextlib import redirect_stdout
from pathlib import Path
import shutil
import sys

from annual import approval, current_attempt, deduplicated, scope_slot
from controls import A92, MIB, PIPE, WAVE, bound, doc, module, need, publish


def archive_controls(row,index_pin):
    stored = row["unbooked_producer"]
    b,y = row["bucket"],row["year"]
    tag = f"{b:02}_{y}"
    root = Path(stored["run_root"])
    index = bound(index_pin)
    archive = WAVE/"runs"/index["archive"]/f"job_{tag}"
    need(root == A92/f"run_bucket{tag}_a101_b12_b13_2010_2025" and root.resolve() == root and
         Path(stored["ready"]["path"]) == archive/"RESULT_READY.json" and
         Path(stored["ticket"]["path"]) == archive/"comparison_ticket.json", "EXACT_LEGACY_ARCHIVE")
    ready = bound(stored["ready"])
    ticket = bound(stored["ticket"])
    native = bound(stored["compute_exit"])
    summary, = bound(stored["producer_summary"])["batches"]
    need(native["exit"] == 0 and ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_COMPARISON"
         and ready["result"] == stored["producer_summary"] and summary["native_scheduler_receipt"] == stored["compute_exit"]
         and ticket["commits"] == stored["commits"] and ticket["production_release_index"] == index_pin
         and (summary["bucket"],summary["year"],summary["actual_keys"],summary["key_sha256"]) ==
         (b,y,row["keys"],row["full_key_sha256"]) and native["pid"] == summary["pid"],
         "ARCHIVE_CLOSED_NATIVE_AND_AXIS")
    plan = bound(stored["plan"])
    expected = {f'{phase}_{node["sequence"]:02d}':node for phase,group in plan["phase_keys"].items()
                for node in group["microbatches"]}
    seen = set()
    payloads = {}
    for pin in stored["commits"]:
        p = Path(pin["path"])
        name = p.parent.name
        need(p == root/"baseline"/name/"commit.json" and name in expected and name not in seen,
             "EXACT_ARCHIVE_COMMIT_SET")
        seen.add(name)
        part = bound(pin)
        node = expected[name]
        need(part["identity"] == summary["identity"] and part["keys"] == node["keys"]
             and part["key_sha256"] == node["expected_canonical_key_sha256"] and part["complete_wire_match"] is True
             and set(part["files"]) == {"facts","dictionaries","atoms","paths","derived","graphs","states"}
             and len(part["coordinate_pins"]) == len(node["native_ids"]), "ARCHIVE_COMMIT_SCOPE_OR_TABLE_SET")
        for table,ref in part["files"].items():
            payloads[str(p.parent/f"{table}.parquet")] = ref
        for native_id,ref in zip(node["native_ids"],part["coordinate_pins"],strict=True):
            coord = root/"native_coordinates"/f"{native_id}.parquet"
            need(str(coord) not in payloads or payloads[str(coord)] == ref,"ARCHIVE_COORDINATE_PIN_CHANGED")
            need(doc(coord.with_suffix(".json"))[0] == ref,"ARCHIVE_COORDINATE_MARKER")
            payloads[str(coord)] = ref
    need(seen == set(expected), "ARCHIVE_COMPLETE_PLANNED_PARTS")
    for path,ref in payloads.items():
        p = Path(path)
        need(ref["path"] == path and p.resolve() == p and p.is_file() and p.stat().st_size == ref["bytes"],
             "ARCHIVE_PAYLOAD_MISSING_OR_SIZE_DRIFT")
    return dict(scope=f"month61.{b:02}.{y}",keys=row["keys"],full_key_sha256=row["full_key_sha256"],
                native_pid=summary["pid"],native_exit=0,commits=len(seen),
                payload_members=len(payloads),payload_stat_bytes=sum(p["bytes"] for p in payloads.values()),
                payload_body_reads=0,independent_numeric_comparison=False)


def archived_ticket(index, stored, slot, code_pin):
    checker = module("_month61_archive_checker",PIPE/"validation/month61_generic/check.py",code_pin)
    common = checker.common
    bridge = checker.load_source("_month61_archive_b121",common.B121,common.B121_SHA)
    handoff = bridge.original()
    controls = handoff.Controls()
    index_ref,wave,jobs,production,plan = bridge.load_policy(controls,handoff,Path(index["path"]),index["sha256"])
    need(index_ref == index, "ORIGINAL_ARCHIVE_WAVE")
    bridge.connect(handoff,production,plan,jobs)
    folder,_ = handoff.expected_paths(wave["archive"],slot)
    need(folder == Path(stored["ready"]["path"]).parent, "ORIGINAL_ARCHIVE_DIRECTORY")
    ticket_path = folder/"comparison_ticket.json"
    ticket,ticket_pin = handoff.parse_ticket(controls,ticket_path,index,wave["comparison"],slot,
                                 wave["bucket_independent_expected_ready"][str(slot[0])],wave["archive"])
    need(ticket_pin == stored["ticket"] and ticket["years"][0]["result_ready"] == stored["ready"],
         "ORIGINAL_ARCHIVE_TICKET_OR_ENTRANCE")
    return checker, handoff, controls, wave, jobs[slot], ticket, ticket_pin, ticket_path


def check_archive(scope,out,env,adoption,policy,inventory,row):
    stored = row["unbooked_producer"]
    index = inventory["legacy_paused_release_index"]
    proved = archive_controls(row,index)
    need(out == Path(stored["ready"]["path"]) and env["mode"] == "reuse", "ARCHIVE_READ_ONLY_OUTPUT")
    slot = scope_slot(scope)
    checker,handoff,controls,wave,job,ticket,ticket_pin,ticket_path = archived_ticket(
        index,stored,slot,policy["code"]["check"])
    common = checker.common
    need(shutil.disk_usage(env["directory"]).free >= 8*2**30+64*MIB, "ARCHIVE_COMPARISON_DISK_RESERVE")
    engine = handoff.engine(controls,ticket,ticket_pin,slot,job,wave["archive"],env["directory"])
    with redirect_stdout(sys.stderr):
        code = engine.compare(ticket_path,ticket_pin["sha256"])
    y = slot[1]
    actual,result_pin = doc(engine.output_location(*slot,ticket_pin["sha256"])/"result.json",cap=MIB)
    need(handoff.receipt_verified(actual,code,ticket_pin["sha256"],y,job) and
         actual["raw_market_opens"] == actual["A73_quote_payload_opens"] ==
         actual["not_released_results_opened"] == actual["labels_or_effects"] == 0,
         "ARCHIVE_REAL_INDEPENDENT_CHECK_FAILED")
    observed = {event["path"]:{key:event[key] for key in ("path","sha256","bytes")}
                for event in actual["real_output_and_oracle_read_events"]}
    need(all(observed.get(pin["path"]) == pin for pin in stored["commits"]), "CHECKER_ARCHIVE_COMMIT_CLOSURE")
    shape = dict(full_keys=job["expected_keys"],sample_keys=job["oracle_anchor_count"],
                 full_sha=job["expected_key_sha256"],sample_sha=job["oracle_anchor_sha256"])
    need((shape["full_keys"],shape["full_sha"]) == (proved["keys"],proved["full_key_sha256"]),
         "ARCHIVE_CHECKER_FORMAL_SCOPE_DRIFT")
    receipt=checker.make_receipt(scope,env["identity"],shape,
        dict(archive_only=True,readset_sha256=ticket_pin["sha256"],
             expected_ready_sha256=ticket["independent_expected_ready_sha256"]),
        dict(b121=common.B121_SHA,b108=checker.B108_SHA),actual["years"][str(y)],
        deduplicated([adoption,index,ticket_pin,stored["ready"],stored["compute_exit"],
                      stored["producer_summary"],*stored["commits"],result_pin]),[stored["ready"]])
    publish(env["receipt"],receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scope")
    parser.add_argument("adoption",type=Path)
    parser.add_argument("sha256")
    parser.add_argument("out",type=Path)
    args = parser.parse_args()
    adoption,policy,inventory,row = approval(args.adoption,args.sha256,args.scope,"archives")
    env = current_attempt(args.scope,"check")
    check_archive(args.scope,args.out,env,adoption,policy,inventory,row)


if __name__ == "__main__":
    main()
