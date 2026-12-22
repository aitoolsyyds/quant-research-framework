"""Collect scoped SEC filings using the previous wave's bounded public retriever."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

OUT = Path(__file__).resolve().parent
SPEC = spec_from_file_location("frozen_public_retriever", OUT.parent / "wave7/fetch_public.py")
COLLECTOR = module_from_spec(SPEC)
SPEC.loader.exec_module(COLLECTOR)
COLLECTOR.HERE = OUT


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("batch", choices=["submissions", "filings", "headers", "identity", "exhibits"])
    args = parser.parse_args()
    manifest = json.loads((OUT / (args.batch + "_manifest.json")).read_text())
    if args.batch == "identity":
        COLLECTOR.LIMIT = 14_143_422  # SEC accession index publishes XML byte length.
    with ThreadPoolExecutor(max_workers=3) as executor:
        items = dict(executor.map(lambda item: COLLECTOR.fetch(item, args.batch == "headers"), manifest.items()))
    path = OUT / (args.batch + "_receipt.json")
    path.write_text(json.dumps(items, indent=2) + "\n")
    successes = sum(row["status"] == 200 for row in items.values())
    print(f"{args.batch}: {successes}/{len(items)} HTTP 200")
    if successes != len(items):
        raise SystemExit(1)
