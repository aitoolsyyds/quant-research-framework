"""The original paired scheduler with Wave32 custody and the original chat as issuer."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import execute

execute(globals(), (
    ('RUN_DAILY62_2023_AND_MONTH33_2017_AFTER_FISCAL116_AND_CROSS144_152',
     'RUN_DAILY63_2023_AND_MONTH36_2017_AFTER_FISCAL118_AND_TECH196163_196419'),
    ('cross26_handoff=fiscal_gate.cross_gate(lock, formal)',
     'technical_handoff=fiscal_gate.technical_gate(lock, formal)'),
    ('"cross_closed_at"', '"technical_closed_at"'),
    ('    fiscal_gate.cross_gate(c["shared_lock"], read_pin(sources["queue"])["fiscal116"])\n'
     '    from handoff import fresh_owners\n'
     '    fresh_owners()',
     '    fiscal_gate.technical_gate(c["shared_lock"], read_pin(sources["queue"])["fiscal118"])\n'
     '    from prepare_pair import fresh_owners\n'
     '    fresh_owners()'),
))
