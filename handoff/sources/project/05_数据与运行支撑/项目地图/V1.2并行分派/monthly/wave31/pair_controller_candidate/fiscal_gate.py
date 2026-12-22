"""Validate Fiscal116 and the closed original Wave14 Cross26 handoff."""
from reuse import execute
from handoff import cross_gate

execute(globals(), (
    ("COUNTS = (773226, 5832)", "COUNTS = (778086, 5832)"),
    ("TOTALS = (114, 43845462)", "TOTALS = (116, 44623548)"),
    ("PASS_FISCAL_201904_201905_OFFICIAL", "PASS_FISCAL_201906_201907_OFFICIAL"),
    ("PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE19_EVIDENCE", "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE20_EVIDENCE"),
    ("def validate(case, formal_ref, identities, openers):", "def validate_fiscal(case, formal_ref, identities, openers):"),
))


def validate(case, formal_ref, identities, openers):
    fiscal = validate_fiscal(case, formal_ref, identities, openers)
    queue = case[-1]
    current = {Path(fiscal[key]["path"]).name: fiscal[key] for key in ("events", "progress", "index")}
    need(queue["formal_three_books"] == current and fiscal["formal"] == queue["fiscal116"],
         "RESEALED_WAVE31_THREE_BOOKS_CHANGED")
    cross = cross_gate(case[0]["shared_lock"], formal_ref)
    return fiscal | {"cross26_handoff": cross, "cross_closed_at": cross["cross_closed_at"]}
