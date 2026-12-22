"""Proposed quality predicate only. Never converts/scales or edits source facts."""
import pyarrow as pa,pyarrow.compute as pc

def old_mismatch(values,trailing_integer_zeros):
    text=pc.cast(values,pa.string());pattern=r'^(?:-?0(?:\.0*)?|-?[0-9]+'+'0'*trailing_integer_zeros+r'(?:\.0*)?)$'
    return pc.fill_null(pc.and_(pc.is_valid(text),pc.invert(pc.match_substring_regex(text,pattern))),False)

def zero_safe_mismatch(values,trailing_integer_zeros):
    # Mathematically zero satisfies every positive reporting quantum.
    # Keep the signed predicate unchanged for every nonzero value.
    return pc.fill_null(pc.and_(pc.not_equal(values,pa.scalar(0,type=values.type)),old_mismatch(values,trailing_integer_zeros)),False)
