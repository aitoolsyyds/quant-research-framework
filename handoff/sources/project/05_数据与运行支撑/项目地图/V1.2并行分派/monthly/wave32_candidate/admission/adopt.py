"""Retain the one original pair journal and the explicit coordinator grant."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from borrow import execute
from contract import DAY, DAY_OWNER, ISSUER, MONTH, MONTH_OWNER, checked, load, need, pin, read, read_pin
from fiscal_gate import Pending, exact, inode as lock_identity, no_shared_access, technical_gate, timestamp
from review import PREVIOUS

execute(globals(), (
    ('WAVE = PAIR_HOME.parent', 'WAVE = PAIR_HOME'),
    ('from handoff import (DAY, DAY_OWNER, ISSUER, MONTH, MONTH_OWNER, PREVIOUS, Pending, checked, cross_gate,\n'
     '                     exact, load, lock_identity, need, no_shared_access, pin, read, timestamp)\n', ''),
    ('KEYS = {DAY: 67032, MONTH: 23973}', 'KEYS = {DAY: 65790, MONTH: 27084}'),
    ('7911be41d3a0ba50651a2f153a668a42b58d689f366f59cb4b73a8f1b754f358',
     '910c24fd25f3e0dd21da516542bf2147436969878c7558c50cdb069e2c1e3533'),
    ('POST_WAVE31_ACTUAL_DAILY62_2023_AND_MONTH33_2017_TOGETHER',
     'POST_WAVE32_ACTUAL_DAILY63_2023_AND_MONTH36_2017_TOGETHER'),
    ('RUN_DAILY62_2023_AND_MONTH33_2017_AFTER_FISCAL116_AND_CROSS144_152',
     'RUN_DAILY63_2023_AND_MONTH36_2017_AFTER_FISCAL118_AND_TECH196163_196419'),
    ('cross = cross_gate(lease, slot["fiscal_formal"])', 'technical = technical_gate(lease, slot["fiscal_formal"])'),
    ('slot["cross26_handoff"] == claim["fiscal"]["cross26_handoff"] == cross',
     'slot["technical_handoff"] == claim["fiscal"]["technical_handoff"] == technical'),
    ('timestamp(cross["cross_closed_at"])', 'timestamp(technical["technical_closed_at"])'),
    ('"review": review_ref, "cross26": cross', '"review": review_ref, "technical": technical'),
    ('"same_inode_release": evidence["same_inode_release"], "cross26_handoff": evidence["cross26"]',
     '"same_inode_release": evidence["same_inode_release"], "technical_handoff": evidence["technical"]'),
    ('WAITING_FOR_REAL_WAVE31_NATIVE_AND_REVIEW', 'WAITING_FOR_REAL_WAVE32_NATIVE_AND_REVIEW'),
))
