"""Retain the actual Wave33 dispatcher and admit only the exact Wave26 handoff."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import bind

bind(globals(), "controller.py", (
    ("RUN_DAILY00_2024_AND_MONTH43_2017_AFTER_FISCAL124_AND_CROSS176_184",
     "RUN_DAILY02_2024_AND_MONTH33_2018_AFTER_FISCAL130"),
    ("cross26_handoff=fiscal_gate.cross_gate(lock, formal)",
     "wave27_handoff=fiscal_gate.fiscal_gate(lock, formal)"),
    ('"cross_closed_at"', '"last_predecessor_released_at"'),
    ('    fiscal_gate.cross_gate(c["shared_lock"], read_pin(sources["queue"])["fiscal124"])',
     '    fiscal_gate.fiscal_gate(c["shared_lock"], read_pin(sources["queue"])["fiscal130"])'),
    ('    if sys.argv[1:] == ["preflight"]:\n        from preflight_candidate import preflight_main\n        return preflight_main()',
     '    if sys.argv[1:] in (["preflight"], ["stage"]):\n        from preflight_candidate import preflight_main\n        return preflight_main(stage=sys.argv[1] == "stage")'),
))
