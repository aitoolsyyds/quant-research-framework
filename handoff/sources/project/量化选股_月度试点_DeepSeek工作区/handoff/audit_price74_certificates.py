"""Read back uncertified recursive results and index their exact certificate statuses."""

from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
import gzip
import json

from audit_first_fiscal_reuse import ROOT, hash_file
from candle_full_dispatch import atomic_json
from price74_prefix_cohort import SCOPE


HELD = "HELD_UNCERTIFIED_RECURSION"


def finite_decimal(value):
    try:
        return Decimal(value).is_finite()
    except (InvalidOperation, TypeError):
        return False


def inspect(path, expected, receipt, definitions, groups):
    checksum = hash_file(path)
    assert checksum == receipt["raw_sha256"]
    count = 0
    by_source = Counter()
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        for line in stream:
            if HELD not in line:
                continue
            row = json.loads(line)
            if row["state"] != HELD:
                continue
            sid, component = row["source_id"], row["component_id"]
            spec = definitions[sid]
            assert component in spec["components"]
            assert row["project_version"] == spec["definition_version"] and row["seed_date"] == spec["registered_seed"]
            assert row["raw"] is None
            certificate = row["certificate"]
            assert isinstance(certificate, str) and certificate and certificate not in {"CERTIFIED", "CERTIFIED_INTEGER"}
            proof = groups[sid, component, certificate]
            proof["held_keys"] += 1
            proof["independent_finite"] += finite_decimal(row.get("independent"))
            if proof["held_keys"] == 1:
                proof["example"] = {key: row[key] for key in ("security_id", "period_id", "signal_available_at")}
                proof["example"]["artifact"] = str(path.relative_to(ROOT))
                proof["example"]["artifact_sha256"] = checksum
            by_source[sid] += 1
            count += 1
    assert count == expected and by_source == {
        sid: counts[HELD] for sid, counts in receipt["by_source"].items() if counts.get(HELD)
    }


def main():
    definitions = json.loads(SCOPE.read_bytes())["sources"]
    scope_hash = hash_file(SCOPE)
    progress = json.loads((ROOT / "runs/price74-prefix-progress.json").read_bytes())
    groups = defaultdict(Counter)
    artifacts = {}
    for shard, digest in progress["completed"].items():
        path = ROOT / "runs" / shard / "receipt.json"
        assert hash_file(path) == digest
        receipt = json.loads(path.read_bytes())
        assert receipt["scope_sha256"] == scope_hash
        count = receipt["states"].get(HELD, 0)
        if not count:
            continue
        raw = path.with_name("raw.jsonl.gz")
        inspect(raw, count, receipt, definitions, groups)
        artifacts[shard] = {"receipt_sha256": digest, "raw_sha256": receipt["raw_sha256"], "held_keys": count}
    held = progress["states"].get(HELD, 0)
    assert sum(v["held_keys"] for v in artifacts.values()) == sum(v["held_keys"] for v in groups.values()) == held
    result = {"scope_sha256": scope_hash, "covered_shards": len(progress["completed"]), "held_keys": held,
              "by_certificate": [
                  {"source_id": sid, "component_id": component, "certificate": certificate, **values}
                  for (sid, component, certificate), values in sorted(groups.items())
              ], "artifacts": artifacts}
    output = ROOT / "handoff/日频递归证书待核原因对账.json"
    atomic_json(output, result)
    assert json.loads(output.read_bytes()) == result
    print({"covered_shards": result["covered_shards"], "held_keys": held,
           "states": dict(Counter({item: sum(g["held_keys"] for g in result["by_certificate"] if g["certificate"] == item)
                                   for item in sorted({g["certificate"] for g in result["by_certificate"]})}))})


if __name__ == "__main__":
    main()
