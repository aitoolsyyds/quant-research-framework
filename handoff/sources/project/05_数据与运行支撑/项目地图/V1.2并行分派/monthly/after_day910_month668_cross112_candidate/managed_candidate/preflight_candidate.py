"""Read-only preflight and controller-only stage of the exact Day09/Month36 pair."""
import argparse
import json
import os
from pathlib import Path
import shutil
import sys

from contract import HERE, ISSUER, PAIR, REAL_LOCK, WAVE, build_case, need
from fiscal_gate import Pending, custody, guard
from pair_parent import observed_openers
from prepare_pair import fresh_owners, publish


def preflight_main(stage=False, argv=()):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--readback", help="fresh private queue label from the exact verified 140/910/668 baseline")
    parser.add_argument("--cross-readback", type=Path)
    parser.add_argument("--cross-readback-sha")
    parser.add_argument("--gate-sha")
    args = parser.parse_args(list(argv))
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_DAY09_MONTH36_REQUIRED")
    if stage:
        need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "MAIN_CONTROLLER_CHAT_ONLY_TO_STAGE")
    else:
        sys.addaudithook(guard)
    try:
        need((args.cross_readback is None) == (args.cross_readback_sha is None), "EXACT_CROSS_RECEIPT_AND_DIGEST_PAIR_REQUIRED")
        if args.readback is not None:
            need(Path(args.readback).name == args.readback and args.readback.startswith("readback-"),
                 "EXACT_PAIR_CANDIDATE_PREVIEW_PATH")
        queue_directory = WAVE / args.readback if args.readback else None
        live = custody(gate_sha=args.gate_sha, cross_path=args.cross_readback,
                       cross_sha=args.cross_readback_sha, queue_directory=queue_directory)
        c, digest, sources, day_refs, _, month_refs, _, _ = build_case(live)
        fresh_owners()
        if observed_openers(REAL_LOCK):
            raise Pending("SHARED_PRODUCTION_INODE_NOT_IDLE")
        cap = c["resource_group"]
        disk = shutil.disk_usage(HERE).free
        need(disk >= cap["disk_reserve"] + cap["output_bytes"], "ORIGINAL_PAIR_DISK_FLOOR")
        output = {"status": "ORIGINAL_DAY09_MONTH36_CONTRACT_READY", "pair": PAIR, "contract_sha256": digest,
                  "formal_fiscal142": live["fiscal"]["final"], "cross112": live["cross_if_preceded"],
                  "owners": {"daily": c["daily"], "monthly": c["month"]}, "source_pins": sources,
                  "original_day_metadata_refs": len(day_refs), "original_month_metadata_refs": len(month_refs),
                  "disk_free_bytes": disk, "three_books": live["books"], "production_started": False,
                  "production_lock_opened": False, "signed": False, "formal_written": False}
        if stage:
            output["staged"] = publish(HERE / "PREDECESSORS.json", live)
        code = 0
    except Pending as error:
        output, code = {"status": "WAITING_NO_PRODUCTION", "reason": str(error)}, 75
    except (ValueError, KeyError, TypeError, OSError, AssertionError) as error:
        output, code = {"status": "PRESERVE_NO_PRODUCTION", "reason": str(error)}, 2
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return code
