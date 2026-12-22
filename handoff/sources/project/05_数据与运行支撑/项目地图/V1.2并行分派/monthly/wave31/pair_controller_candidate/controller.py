"""Use the original paired parent only after the sealed Wave14 handoff."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reuse import execute

execute(globals(), (
    ("RUN_DAILY61_2023_AND_MONTH31_2017_AFTER_FISCAL19_AND_TECHNICAL",
     "RUN_DAILY62_2023_AND_MONTH33_2017_AFTER_FISCAL116_AND_CROSS144_152"),
    ('shared_lock=lock, fiscal_formal=formal)', 'shared_lock=lock, fiscal_formal=formal, cross26_handoff=fiscal_gate.cross_gate(lock, formal))'),
    ('for k in ("closed_at", "posted_at"))', 'for k in ("closed_at", "posted_at", "cross_closed_at"))'),
    ('    technical = LANES / "technical/wave18_next_coverage/TRIALS.jsonl"\n'
     '    need(technical.is_file(), "RESERVED_TECHNICAL_PREDECESSOR_PENDING")\n'
     '    attempts = list(map(json.loads, technical.read_bytes().splitlines()))\n'
     '    need(any(row["event"] == "ALL_NATIVE_READBACKS_CONFIRMED" for row in attempts),\n'
     '         "RESERVED_TECHNICAL_PREDECESSOR_PENDING")',
     '    fiscal_gate.cross_gate(c["shared_lock"], read_pin(sources["queue"])["fiscal116"])\n'
     '    from handoff import fresh_owners\n'
     '    fresh_owners()'),
    ('    parser = argparse.ArgumentParser(description=__doc__)\n    parser.add_argument("mode"',
     '    if sys.argv[1:] == ["preflight"]:\n'
     '        from preflight_candidate import preflight_main\n'
     '        return preflight_main()\n'
     '    parser = argparse.ArgumentParser(description=__doc__)\n    parser.add_argument("mode"'),
    ('    if args.mode == "audit":\n        print(json.dumps(audit(case, args.hash_inputs), ensure_ascii=False))\n        return 0',
     '    if args.mode == "audit":\n        from preflight_candidate import preflight_main\n        return preflight_main()'),
))
