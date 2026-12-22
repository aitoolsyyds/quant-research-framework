"""Read actual 048_056 parent, A/B and release under the original read-only fence."""
from hashlib import sha256
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PRIOR = HERE.with_name("wave19_2017_00_032_040_after_month29_candidate") / "terminal_readback.py"
PRIOR_SHA = "807380b91f1e09490b17657f29b08f6c8ad0cf9b66f62599d0048b1369cf0cd7"

raw = PRIOR.read_bytes()
if PRIOR.resolve() != PRIOR or sha256(raw).hexdigest() != PRIOR_SHA:
    raise ValueError("WAVE20_ORIGINAL_TERMINAL_READER_CHANGED")
source = raw.decode()
changes = (
    ("032_040", "048_056", 6),
    ("16224,13,False,0", "16224,15,False,0", 1),
    ('"fixed_HELD_samples":13', '"fixed_HELD_samples":15', 1),
    ('month_release = slot["predecessors"]["refs"]["same_inode_release"]',
     'fiscal = slot["predecessors"]["refs"]["fiscal134"]\n'
     '    fiscal_release = slot["predecessors"]["refs"]["same_inode_release"]', 1),
    ('acquired["latest_real_predecessor_release"] == month_release\n'
     '         and C.read(month_release,P.M_AUDIT/"SAME_INODE_RELEASE.json")["lock"] == inode',
     'acquired["latest_real_predecessor_release"] == fiscal_release == fiscal["same_inode_release"]\n'
     '         and P.O.closure(C.read(fiscal_release,P.BOARD/"SAME_INODE_RELEASE.json"),inode)\n'
     '         and C.read(fiscal["formal"],P.FORMAL)["status"] == "WAVE29_FISCAL134_READBACK"', 1),
    ('P.O.timestamps(launch["at"]', 'P.O.timestamps(fiscal["final_at"],launch["at"]', 1),
    ('"month29_release":month_release', '"wave29_fiscal_release":fiscal_release,"wave29_fiscal_formal":fiscal["formal"]', 1),
)
for before, after, count in changes:
    if source.count(before) != count:
        raise ValueError("WAVE20_ORIGINAL_TERMINAL_EXACT_SITE_CHANGED:" + before)
    source = source.replace(before, after)
exec(compile(source, str(PRIOR), "exec"), globals())
