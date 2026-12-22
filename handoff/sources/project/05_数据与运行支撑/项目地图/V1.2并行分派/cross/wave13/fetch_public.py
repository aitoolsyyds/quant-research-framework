"""Archive the exact approved SEC notices for the two high-weight snapshots."""
from concurrent.futures import ThreadPoolExecutor
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = spec_from_file_location("bounded_sec", HERE.parent / "wave7/fetch_public.py")
collector = module_from_spec(spec)
spec.loader.exec_module(collector)
collector.HERE = HERE
collector.LIMIT = 13_873_174  # SEC submission index gives this exact 2015 Q3 13F information-table size.
manifest = json.loads((HERE / "sec_manifest.json").read_text())
assert all(url.startswith("https://www.sec.gov/Archives/edgar/data/") for url in manifest.values())
with ThreadPoolExecutor(max_workers=3) as executor:
    entries = dict(executor.map(collector.fetch, manifest.items()))
(HERE / "sec_receipt.json").write_text(json.dumps(entries,indent=2)+"\n")
failed = [name for name,row in entries.items() if row["status"] != 200]
print(f"{len(entries)-len(failed)}/{len(entries)} public SEC records HTTP 200")
if failed:
    print(failed)
    raise SystemExit(1)
