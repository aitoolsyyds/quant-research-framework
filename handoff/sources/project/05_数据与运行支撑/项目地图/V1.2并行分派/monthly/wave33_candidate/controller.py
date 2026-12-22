"""Repeat the original daily/monthly controller with the selected Fiscal124 predecessor."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import execute

execute(globals(), "controller.py", (
    ("RUN_DAILY63_2023_AND_MONTH36_2017_AFTER_FISCAL118_AND_TECH196163_196419",
     "RUN_DAILY00_2024_AND_MONTH43_2017_AFTER_FISCAL124_AND_CROSS176_184"),
    ("technical_gate", "cross_gate"),
    ("technical_handoff", "cross26_handoff"),
    ('"technical_closed_at"', '"cross_closed_at"'),
    ('["fiscal118"]', '["fiscal124"]'),
    ('from datetime import datetime, timezone', 'from datetime import datetime, timedelta, timezone'),
    ('<= start <= moment < end,', '<= start <= moment < end\n'
     '         and end - start <= timedelta(minutes=25),'),
))
