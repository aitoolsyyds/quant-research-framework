"""Post the original two-branch transaction only with the exact Wave33 grant."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from borrow import execute
from contract import DAY, DAY_OWNER, ISSUER, MONTH, MONTH_OWNER, checked, load, need, pin, read, read_pin
from fiscal_gate import Pending, cross_gate, exact, inode as lock_identity, no_shared_access, timestamp
from review import PREVIOUS

review_hash = "9647cfec6917051d9ab5482a338cd1e14301e4b8dc8064ba9805eb9964ae4769"
execute(globals(), "admission/adopt.py", (
    ('KEYS = {DAY: 65790, MONTH: 27084}', 'KEYS = {DAY: 59502, MONTH: 24400}'),
    ('910c24fd25f3e0dd21da516542bf2147436969878c7558c50cdb069e2c1e3533', review_hash),
    ('POST_WAVE32_ACTUAL_DAILY63_2023_AND_MONTH36_2017_TOGETHER',
     'POST_WAVE33_ACTUAL_DAILY00_2024_AND_MONTH43_2017_TOGETHER'),
    ('RUN_DAILY63_2023_AND_MONTH36_2017_AFTER_FISCAL118_AND_TECH196163_196419',
     'RUN_DAILY00_2024_AND_MONTH43_2017_AFTER_FISCAL124_AND_CROSS176_184'),
    ('technical = technical_gate(lease, slot["fiscal_formal"])', 'cross = cross_gate(lease, slot["fiscal_formal"], historical=True)'),
    ('slot["technical_handoff"] == claim["fiscal"]["technical_handoff"] == technical',
     'slot["cross26_handoff"] == claim["fiscal"]["cross26_handoff"] == cross'),
    ('timestamp(technical["technical_closed_at"])', 'max(timestamp(cross["cross_closed_at"]), timestamp(claim["fiscal"]["closed_at"]), '
     'timestamp(claim["fiscal"]["posted_at"]))'),
    ('"review": review_ref, "technical": technical', '"review": review_ref, "cross26": cross'),
    ('"same_inode_release": evidence["same_inode_release"], "technical_handoff": evidence["technical"]',
     '"same_inode_release": evidence["same_inode_release"], "cross26_handoff": evidence["cross26"]'),
    ('WAITING_FOR_REAL_WAVE32_NATIVE_AND_REVIEW', 'WAITING_FOR_REAL_WAVE33_NATIVE_AND_REVIEW'),
))
