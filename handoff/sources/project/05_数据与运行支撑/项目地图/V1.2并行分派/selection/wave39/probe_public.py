"""Read public sample indexes and payload-free object headers for the contract dates."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave38"))
import probe_public as previous

DAYS = ("20210310", "20210311", "20210312", "20210315", "20210316")


def main():
    previous.DAYS = DAYS
    names = ["S071321-v50.txt.gz"]
    for day in DAYS:
        y, m, d = day[2:4], day[4:6], day[6:]
        names.extend((m + d + "20" + y + ".NASDAQ_ITCH50.gz", "S" + m + d + y + "-v50.txt.gz"))
    with ThreadPoolExecutor(max_workers=5) as pool:
        indexes = list(pool.map(previous.public_list, previous.LISTS))
        headers = list(pool.map(previous.public_head, names))
        pcaps = list(pool.map(previous.databento_public_directory, (*DAYS, "20230822")))
    evidence = {
        "observed_at_utc": datetime.now(timezone.utc).isoformat(),
        "target_dates": DAYS,
        "public_itch_indexes": indexes,
        "public_sample_headers": headers,
        "published_databento_sample_indexes": pcaps,
        "acquisition_scope": "Public sample metadata only. No historical transaction payload was requested or read.",
    }
    (HERE / "PUBLIC_SAMPLE_READBACK.json").write_text(json.dumps(evidence, indent=2) + "\n")


if __name__ == "__main__":
    main()
