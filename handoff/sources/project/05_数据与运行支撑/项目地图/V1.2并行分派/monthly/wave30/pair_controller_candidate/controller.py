"""Dispatch after the authorized fiscal predecessor and reserved technical run."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reuse import execute

execute(globals(), (
    ("RUN_DAILY60_2023_AND_MONTH43_2016_AFTER_WAVE18",
     "RUN_DAILY61_2023_AND_MONTH31_2017_AFTER_FISCAL19_AND_TECHNICAL"),
    ('    original_day = read_pin(read_pin(pin(HERE.parent / "RESULT.json"))["daily"])["ownership"]["absent_historical_owner"]',
     '    technical = LANES / "technical/wave18_next_coverage/TRIALS.jsonl"\n'
     '    need(technical.is_file(), "RESERVED_TECHNICAL_PREDECESSOR_PENDING")\n'
     '    attempts = list(map(json.loads, technical.read_bytes().splitlines()))\n'
     '    need(any(row["event"] == "ALL_NATIVE_READBACKS_CONFIRMED" for row in attempts),\n'
     '         "RESERVED_TECHNICAL_PREDECESSOR_PENDING")\n'
     '    original_day = read_pin(sources["daily_preflight"])["ownership"]["absent_historical_owner"]'),
), delete=('    failed = read_pin(sources["failed_dispatch"])', '    technical = LANES'))
