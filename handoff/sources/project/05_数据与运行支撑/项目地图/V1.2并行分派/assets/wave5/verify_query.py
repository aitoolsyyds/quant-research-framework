"""Check current snapshot research readback around verified source and publication clocks."""
from argparse import ArgumentParser
from datetime import timedelta
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

from snapshot_research import HERE, now, prior, utc


def main():
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("source")
    cli.add_argument("output")
    args = cli.parse_args()
    prior.require(all(re.fullmatch(r"[A-Za-z0-9_-]+", name) for name in (args.source, args.output)),
                  "INVALID_OUTPUT_DIRECTORY")
    source = HERE / args.source
    out = HERE / args.output
    out.mkdir()
    receipt = prior.read(source / "receipt.json")
    score = prior.read(source / "score.json")
    receipt_sha = prior.sha(source / "receipt.json")
    before = {"receipt": receipt_sha, "score": prior.sha(source / "score.json")}
    received = utc(score["source_snapshot_received_at"])
    released = utc(receipt["recorded_at_utc"])
    result = {}

    def call(label, as_of, *, failure=None, case=None, digest=None):
        cmd = [sys.executable, "-B", str(HERE / "snapshot_research.py"), "query", (case or source).name,
               "--receipt-sha256", digest or receipt_sha, "--as-of", as_of.isoformat()]
        child = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        body = json.loads(child.stdout)
        if failure is None:
            prior.require(child.returncode == 0 and body["status"] == "RESEARCH_SCORE_AVAILABLE"
                          and body["score"] == score and body["research_available_at"] == receipt["recorded_at_utc"],
                          f"WRONG_POSITIVE:{label}")
        else:
            prior.require(child.returncode == 2 and body == {"status": "REJECTED", "reason": failure},
                          f"WRONG_REJECTION:{label}:{body}")
        result[label] = {"argv": cmd, "exit_code": child.returncode, "response": body}

    before_history = utc("2021-06-30T20:00:01+00:00")
    call("2021_reference_time", before_history, failure="SOURCE_SNAPSHOT_NOT_YET_RECEIVED")
    call("source_minus_microsecond", received - timedelta(microseconds=1), failure="SOURCE_SNAPSHOT_NOT_YET_RECEIVED")
    call("source_exact_observed_receipt", received, failure="RESEARCH_RECEIPT_NOT_YET_AVAILABLE")
    call("release_minus_microsecond", released - timedelta(microseconds=1), failure="RESEARCH_RECEIPT_NOT_YET_AVAILABLE")
    call("research_release_exact", released)
    call("fresh_read_process", released)
    call("future_cutoff", now() + timedelta(minutes=1), failure="QUERY_CUTOFF_IN_FUTURE")
    call("wrong_receipt_digest", released, failure="RESEARCH_RECEIPT_HASH_MISMATCH", digest="0"*64)

    score_tampered = HERE / (args.output + "_score_tampered")
    shutil.copytree(source, score_tampered)
    original = prior.read(score_tampered / "score.json")
    prior.write(score_tampered / "score.json", {**original, "formal_target": {"synthetic_probe": True}})
    call("tampered_score", released, failure="RESEARCH_SCORE_HASH_MISMATCH", case=score_tampered)
    prior.require(before == {"receipt": prior.sha(source / "receipt.json"), "score": prior.sha(source / "score.json")},
                  "READ_ONLY_QUERY_CHANGED_STATE")
    prior.require(result["research_release_exact"]["response"] == result["fresh_read_process"]["response"],
                  "REOPEN_READ_DIFFERED")
    prior.write(out / "verification.json", {"status": "PASS_READ_ONLY_RESEARCH_CLOCK",
                "tested_calls": len(result), "results": result, "original_hashes": before})
    print(f"{len(result)} subprocesses verified the research-only read gate.")


if __name__ == "__main__":
    main()
