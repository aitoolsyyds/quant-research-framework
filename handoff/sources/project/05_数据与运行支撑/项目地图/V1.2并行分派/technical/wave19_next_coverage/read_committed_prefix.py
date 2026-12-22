"""Read committed PRICE265 blocks without acquiring the production lease."""
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from time import time_ns

from pyarrow import parquet

import prepare

WORK = Path(__file__).resolve().parent
P = prepare.P
TABLES = {"clock", "contract", "envelope", "evidence_refs", "facts", "path_refs", "shared"}
FIELDS = ("period_id", "security_id", "source_id", "component_id", "status")


def read_prefix(native):
    owner = prepare.launch.configure(native)
    manifest = prepare.launch.check_manifest(native)
    root = owner / "runs" / str(native)
    folder = root / str(native)
    commits = sorted(folder.glob("block_*/COMMIT.json"), reverse=True)
    if not commits:
        raise SystemExit("NO_COMMITTED_BLOCKS_TO_READ")

    days = manifest["target_days"]
    adapter = prepare.launch.E.g.bound("adapter", owner)
    _, _, _, _, request, _, _, targets = adapter.basis(native)
    assert targets == {native: days}
    spec = owner / "PRESPECIFIED_READY.json"
    components = {tuple(row) for row in P.read(spec)["catalog_components"]}
    binding_path = root / "SCOPE.json"
    binding = P.read(binding_path)
    assert len(components) == 316 and binding == {
        "chunk_days": 4, "format": "NATIVE_SHARED_COMPACT_V1",
        "input": manifest["production_binding"], "mode": "prepared_real",
        "schedule": request["target_sha256"], "scope": [native],
    }
    window = P.pin(folder / "coordinate_window.parquet")
    offsets = list(reversed(range(0, len(days), 4)))[:len(commits)]
    security = f"SHARADAR:{native}"
    committed_keys = set()
    states = Counter()
    references = []
    for path, offset in zip(commits, offsets, strict=True):
        before = P.pin(path)
        row = P.read(path)
        dates = days[offset:offset+4]
        assert path.parent == folder / f"block_{offset:03d}"
        assert row["native"] == native and row["dates"] == dates
        assert row["binding"] == binding and row["window"] == window
        assert set(row["tables"]) == TABLES
        for name, ref in row["tables"].items():
            table = path.with_name(f"{name}.parquet")
            assert table.resolve() == table and P.pin(table) == ref
            parquet.read_metadata(table)
        facts = parquet.ParquetFile(path.with_name("facts.parquet")).read(columns=FIELDS).to_pydict()
        keys = set(zip(*(facts[field] for field in FIELDS[:-1]), strict=True))
        expected = {(date, security, source, component) for date in dates for source, component in components}
        tally = Counter(facts["status"])
        assert row["keys"] == len(keys) == sum(tally.values()) and keys == expected
        assert row["states"] == tally and committed_keys.isdisjoint(keys)
        assert before == P.pin(path)
        committed_keys.update(keys)
        states.update(tally)
        references.append(before)
    assert len(committed_keys) <= manifest["component_keys"]
    return {
        "status": "COMMITTED_NATIVE_STRUCTURE_READBACK",
        "at": datetime.now(timezone.utc).astimezone().isoformat(),
        "native": native, "verified_blocks": len(commits), "planned_blocks": manifest["blocks"],
        "verified_keys": len(committed_keys), "planned_keys": manifest["component_keys"],
        "parquet_checked": len(commits) * len(TABLES), "states": dict(states),
        "manifest": P.pin(owner / "PREFLIGHT.json"), "frozen_components": P.pin(spec),
        "binding": P.pin(binding_path), "coordinate_window": window, "commits": references,
        "independent_numeric_samples": 0, "formal_increment": 0,
    }


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    result = read_prefix(int(sys.argv[1]))
    receipt = WORK / f"MODERATOR_{result['native']}_COMMITTED_{time_ns()}.json"
    with receipt.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    assert P.read(receipt) == result
    print(json.dumps({key: value for key, value in result.items() if key != "commits"}, ensure_ascii=False))
    print(receipt)
