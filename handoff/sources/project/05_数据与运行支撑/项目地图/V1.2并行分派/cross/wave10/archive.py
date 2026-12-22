"""Write a bounded public SEC/exchange archive to the current lane."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

OUT = Path(__file__).resolve().parent
spec = spec_from_file_location("prior_bounded_retriever", OUT.parent / "wave7/fetch_public.py")
collector = module_from_spec(spec)
spec.loader.exec_module(collector)
collector.HERE = OUT
collector.HOSTS |= {"ir.theice.com", "www.nyse.com", "www.miaxglobal.com"}
parser = argparse.ArgumentParser()
parser.add_argument("--batch", choices=("public", "supplement"), default="public")
args = parser.parse_args()
manifest = json.loads((OUT / ("public_sources.json" if args.batch == "public" else "supplement_sources.json")).read_text())
with ThreadPoolExecutor(max_workers=3) as workers:
    result = dict(workers.map(collector.fetch, manifest.items()))
(OUT / ("archive_receipt.json" if args.batch == "public" else "supplement_receipt.json")).write_text(json.dumps(result, ensure_ascii=False, indent=2)+"\n")
fail = {name: row for name, row in result.items() if row["status"] != 200}
print(f"{len(result)-len(fail)}/{len(result)} official documents HTTP 200")
for name, row in fail.items():
    print(name, row.get("status"), row.get("error"))
raise SystemExit(bool(fail))
