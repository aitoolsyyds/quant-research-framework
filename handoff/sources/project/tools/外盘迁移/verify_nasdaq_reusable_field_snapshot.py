"""Use the actual price-quality reuse checks through the original paths."""
import json
from pathlib import Path
import sys


def verify(source, dest):
    assert source.resolve(strict=True) == dest.resolve(strict=True)
    root = next(p for p in source.parents if p.name == "纳斯达克免费数据获取_2026-11-30")
    sys.path.insert(0, str(root))
    from field_audit import price_manifest, read_reuse_cache, sha

    cache_path = root / "derived/qa_reuse_sources.json"
    manifest = json.loads((root / "manifest.json").read_bytes())
    ref, = [row for row in manifest["derived_artifacts"] if row["path"] == str(cache_path)]
    assert sha(cache_path) == ref["sha256"]
    dates, annual, keys, rows = read_reuse_cache(cache_path, price_manifest())
    summary = json.loads((dates.parent / "field_year_quality.summary.json").read_bytes())
    assert (summary["series"], summary["field_year_rows"]) == (len(keys), len(annual))
    return {"source_series": len(keys), "date_rows": rows, "annual_rows": len(annual),
            "original_source_rows_opened": 0}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))
