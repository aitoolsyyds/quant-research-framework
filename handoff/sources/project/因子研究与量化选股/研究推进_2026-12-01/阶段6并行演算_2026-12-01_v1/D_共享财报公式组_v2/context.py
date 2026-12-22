"""Small cached annual field-purpose context; source graph construction only."""
from dataclasses import dataclass, replace
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction
from calculator import InputState

@dataclass(frozen=True)
class Cell:
    value: Fraction | None
    status: str
    refs: tuple
    branches: tuple = ()

def month(day):
    d = date.fromisoformat(str(day))
    return d.year * 12 + d.month - 1

def causal_fill(cells):
    """Explicit source FFILL only over observed rows; invalid facts are barriers."""
    out = {}; last = None
    for key in sorted(cells):
        current = cells[key]
        if current.status == 'VALID':
            last = current
        elif current.status == 'SOURCE_MISSING':
            if last is not None:
                current_periods = {r.get('reportperiod') for r in current.refs}
                old_periods = {r.get('reportperiod') for r in last.refs}
                if current_periods.isdisjoint(old_periods):
                    current = Cell(last.value, 'VALID', current.refs + last.refs, ('AUTHOR_CAUSAL_FFILL_DIFFERENT_REPORT',))
        else:
            last = None  # No carry through parse/domain/nonreliance/unavailable facts.
        out[key] = current
    return out

class AnnualContext:
    def __init__(self, grid, target, ffill=False):
        self.grid = grid; self.target = target; self.used = []; self.branches = []
        self.filled = {}
        if ffill:
            for field in ('rnd', 'revenue', 'cor', 'sgna', 'assets'):
                self.filled[field] = causal_fill({m: record[field] for m, record in grid.items()})

    def value(self, field, lag=0, null_zero=False):
        key = self.target - lag
        if key not in self.grid:
            raise InputState('ABSENT_CALENDAR_MODEL_MONTH_' + str(lag))
        cell = self.filled[field][key] if field in self.filled else self.grid[key][field]
        self.used.extend(dict(r, requested_calendar_lag=lag, requested_field=field) for r in cell.refs); self.branches.extend(cell.branches)
        if cell.status == 'SOURCE_MISSING' and null_zero:
            self.branches.append('SOURCE_EXPLICIT_NULL_ZERO_' + field)
            return Fraction(0)
        if cell.status != 'VALID':
            raise InputState(cell.status + ':' + field + ':lag' + str(lag))
        return cell.value
