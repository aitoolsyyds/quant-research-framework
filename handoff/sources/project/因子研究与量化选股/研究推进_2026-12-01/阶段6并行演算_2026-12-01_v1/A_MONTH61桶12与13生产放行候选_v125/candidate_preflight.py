"""Reuse the frozen A120 control preflight for the fixed A122 scope."""

from hashlib import sha256
from pathlib import Path


if __name__ == "__main__":
    root = Path(__file__).resolve().parent
    prior = root.parent / "A_MONTH61桶10与11生产放行候选_v120/candidate_preflight.py"
    raw = prior.read_bytes()
    assert sha256(raw).hexdigest() == "339f411a606e2db5e97d5690df2978a6f4eff8b57196ac0748b8ce7f3449d38f"
    code = raw.decode()
    for old, new in (
        ("for y0 in (10,11)", "for y0 in (12,13)"),
        ("wave['expected_keys']==1004304", "wave['expected_keys']==811849"),
        ("preserved_early_history_keys=183", "preserved_early_history_keys=61"),
    ):
        assert code.count(old) == 1, old
        code = code.replace(old, new)
    exec(compile(code, str(prior), "exec"), {"__file__": str(Path(__file__)), "__name__": "__main__"})
