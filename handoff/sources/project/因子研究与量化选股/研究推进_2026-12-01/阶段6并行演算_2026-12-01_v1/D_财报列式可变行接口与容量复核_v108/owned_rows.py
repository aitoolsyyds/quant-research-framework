"""Own each mutable row yielded by a frozen D107 decoder."""

from copy import deepcopy


def iter_owned_rows(decoder):
    """Yield one independently mutable row at a time."""
    for row in decoder.rows():
        yield deepcopy(row)
