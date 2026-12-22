"""Read the common P1 package and emit an S04-01 handoff receipt."""
import argparse
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


PROJECT = Path(__file__).resolve().parents[2]
CONTRACT = PROJECT / "05_数据与运行支撑/项目地图/V1.2_P1共用测试包_1.0.0"


def receive(pack, digest, batch_id, as_of):
    spec = spec_from_file_location("p1_contract", CONTRACT / "verify.py")
    p1 = module_from_spec(spec)
    spec.loader.exec_module(p1)
    p1.require(p1.file_checksum(pack / "manifest.json") == digest, "MANIFEST_HASH_MISMATCH")
    p1.check_hashes(pack, p1.read(pack / "manifest.json"))
    fixture = p1.read(pack / "fixture.json")
    validator = Draft202012Validator(p1.read(CONTRACT / "contract.schema.json"),
                                    format_checker=FormatChecker())
    index = p1.validate(fixture, validator)
    p1.require(as_of.endswith("Z") and FormatChecker().conforms(as_of, "date-time"),
               "FIELD_INVALID")
    instruments = {r["id"]: r["data"] for r in fixture["records"]["instrument"]}
    receipt = {"consumer": "S04-01", "scope": "synthetic_only", "batch_id": batch_id,
               "version": fixture["version"], "manifest_sha256": digest, "as_of": as_of}
    try:
        intake = p1.score_intake(index, batch_id, as_of, instruments)
    except p1.Rejection as exc:
        return {**receipt, "status": "REJECTED", "reason": str(exc)}, 2
    if intake == "ACCEPTED_EMPTY":
        return {**receipt, "status": intake, "min_score_rows": []}, 0
    source = p1.get(index, batch_id)
    rows = {r["instrument_id"]: r for r in source["rows"]}
    min_scores = [
        {key: rows[security_id][key] for key in ("signal_available_at", "symbol", "score")}
        for security_id in intake["ranked"]
    ]
    return {**receipt, "status": "ACCEPTED", **intake, "min_score_rows": min_scores}, 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pack", type=Path, default=CONTRACT)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--batch", required=True)
    parser.add_argument("--as-of", required=True)
    args = parser.parse_args()
    try:
        receipt, exit_code = receive(args.pack, args.manifest_sha256, args.batch, args.as_of)
    except (ValueError, OSError, KeyError) as error:
        receipt = {"consumer": "S04-01", "batch_id": args.batch,
                   "status": "REJECTED", "reason": str(error)}
        exit_code = 2
    print(json.dumps(receipt, ensure_ascii=False, indent=2))
    raise SystemExit(exit_code)
