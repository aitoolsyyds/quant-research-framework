"""S02-08..10. In-memory research arithmetic on individually resolved source cells.

The trusted caller binds read_cell to its authenticated, version-selecting reader.
It receives (security_id, group, field, as_of, usage, read_at) and returns a Cell,
raises KeyError for missing evidence, or PermissionError for denied current access.
The request cannot grant access. Historical selection never backdates a read.
No pricing model, forecast method, live reader or storage is installed by default.
"""
from calendar import monthrange
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
import re

from domains.control.tasks import _stamp
from domains.data_support.point_in_time import _CURRENCIES


@dataclass(frozen=True)
class Period:
    start: str
    end: str
    kind: str  # quarter, ytd, annual, or point


@dataclass(frozen=True)
class Cell:
    security_id: str
    group: str
    field: str
    value: str
    currency: str  # ISO code for monetary fields, '-' for counts and multiples
    unit: str
    period: Period
    basis: str
    source: str
    revision: str
    locator: str
    available_at: str
    ready_at: str  # when this exact version was available in the system
    effective_at: str | None = None  # market snapshot instant
    origin: str | None = None  # reader-resolved original lineage, shared by mirrors


_SCALES = {'currency': 1, 'thousand_currency': 1000, 'million_currency': 1000000}


class Gap(ValueError):
    pass


def _need(condition, reason):
    if not condition:
        raise Gap(reason)


def _fmt(value):
    """Fixed notation. Keep nonterminating ratios to 12 places, half even."""
    if value.as_tuple().exponent < -12:
        value = value.quantize(Decimal('0.000000000001'))
    if not value:
        return '0'
    integer, dot, fraction = format(value, 'f').partition('.')
    fraction = fraction.rstrip('0')
    return integer + dot + fraction if fraction else integer


def _time(value):
    try:
        _need(isinstance(value, str) and not value.endswith('-00:00'), 'invalid_time')
        return _stamp(value)
    except ValueError as exc:
        raise Gap('invalid_time') from exc


def _valid_period(period):
    _need(isinstance(period, Period) and period.kind in
          ('quarter', 'ytd', 'annual', 'point'), 'invalid_period')
    try:
        start, end = (date.fromisoformat(d) for d in (period.start, period.end))
    except (TypeError, ValueError) as exc:
        raise Gap('invalid_period') from exc
    _need(start.isoformat() == period.start and end.isoformat() == period.end
          and start <= end and (period.kind != 'point' or start == end), 'invalid_period')


class _Reading:
    def __init__(self, reader, security, as_of, usage, read_at):
        self.reader = reader
        self.security = security
        self.as_of = _time(as_of)
        self.read_at = _time(read_at)
        self.usage = usage
        self.facts = {}
        _need(isinstance(security, str) and security.strip(), 'missing_security')
        _need(usage in ('historical_research', 'replay'), 'unknown_usage')
        _need(self.as_of <= self.read_at, 'read_before_cutoff')

    def cell(self, group, field, unit, basis, *, period=None, currency=None, optional=False):
        label = f'{group}/{field}'
        try:
            row = self.reader(self.security, group, field, self.as_of, self.usage, self.read_at)
        except PermissionError as exc:
            raise Gap(f'access_denied:{label}') from exc
        except KeyError as exc:
            if optional:
                return None
            raise Gap(f'missing_evidence:{label}') from exc
        _need(isinstance(row, Cell) and (row.security_id, row.group, row.field) ==
              (self.security, group, field), f'wrong_source_key:{label}')
        _need(all(isinstance(s, str) and s and s.strip() == s for s in
                  (row.source, row.revision, row.locator)), f'missing_provenance:{label}')
        available, ready = _time(row.available_at), _time(row.ready_at)
        _need(available <= ready <= self.read_at and available <= self.as_of
              and (self.usage != 'replay' or ready <= self.as_of), f'not_visible:{label}')
        _valid_period(row.period)
        _need(period is None or row.period == period, f'period_mismatch:{label}')
        _need(row.basis == basis, f'basis_mismatch:{label}')
        if basis == 'reported':
            _need(row.period.kind != 'point' and row.period.end <= available[:10],
                  'statement_period_not_closed')
        units = (unit,) if isinstance(unit, str) else unit
        _need(row.unit in units, f'unit_mismatch:{label}')
        _need(isinstance(row.currency, str) and
              (row.currency == currency if currency is not None else row.currency in _CURRENCIES),
              f'currency_mismatch:{label}')
        _need(isinstance(row.value, str) and
              re.fullmatch(r'-?[0-9]{1,24}(?:\.[0-9]{1,12})?', row.value),
              f'invalid_decimal:{label}')
        for previous in self.facts.values():
            if (group in ('market', 'multiples', 'corroboration') and previous['group'] == group
                    and previous['source'] == row.source and previous['revision'] != row.revision):
                raise Gap(f'mixed_{group}_version:{field}')
            if (previous['source'], previous['revision'], previous['locator']) == (
                    row.source, row.revision, row.locator):
                raise Gap(f'reused_evidence_cell:{label}')
        self.facts[label] = asdict(row)
        return Decimal(row.value), row


def _statement(read):
    units = tuple(_SCALES)
    profit, anchor = read.cell('statement', 'operating_profit', units, 'reported')
    p = anchor.period

    def line(field, *, unit=anchor.unit, currency=anchor.currency, optional=False):
        found = read.cell('statement', field, unit, 'reported', period=p,
                          currency=currency, optional=optional)
        if found is None:
            return None
        value, row = found
        _need((row.source, row.revision) == (anchor.source, anchor.revision),
              f'mixed_statement_version:{field}')
        return value

    revenue = line('revenue')
    _need(revenue != 0, 'zero_revenue')
    margin = profit * 100 / revenue
    checks = {}
    stated = line('disclosed_margin_pct', unit='percent', currency='-', optional=True)
    if stated is not None:
        # Compare at the precision actually disclosed in the source.
        diff = margin.quantize(Decimal(1).scaleb(stated.as_tuple().exponent)) - stated
        checks['margin_pct'] = {'disclosed': _fmt(stated), 'difference': _fmt(diff)}
        _need(diff == 0, f'disclosed_margin_difference:{_fmt(diff)}')
    gain = line('one_off_operating_gain', optional=True)
    recurring = None if gain is None else profit - gain
    recurring_costs = line('recurring_operating_costs', optional=True)
    if recurring_costs is not None and recurring is not None:
        independent = revenue - recurring_costs
        diff = recurring - independent
        checks['recurring_ebit'] = {'from_revenue_less_costs': _fmt(independent),
                                    'difference': _fmt(diff)}
        _need(diff == 0, f'recurring_ebit_difference:{_fmt(diff)}')
    corroboration = {}
    for field, value in [('operating_profit', profit), ('revenue', revenue)]:
        peer = read.cell('corroboration', field, anchor.unit, 'reported', period=p,
                         currency=anchor.currency, optional=True)
        if peer is None:
            corroboration[field] = {'status': 'missing'}
            continue
        other, row = peer
        original = read.facts['statement/' + field]
        _need(all(isinstance(lineage, str) and lineage and lineage.strip() == lineage
                  for lineage in (original['origin'], row.origin)), 'unknown_source_lineage')
        _need(row.origin != original['origin'] and row.source != original['source'],
              f'correlated_source:{field}')
        diff = value - other
        _need(diff == 0, f'independent_evidence_difference:{field}:{_fmt(diff)}')
        corroboration[field] = {'status': 'matched', 'difference': _fmt(diff)}
    result = {'period': asdict(p), 'currency': anchor.currency, 'unit': anchor.unit,
              'reported_operating_profit': _fmt(profit), 'revenue': _fmt(revenue),
              'operating_margin_pct': _fmt(margin), 'formula': '100 * operating_profit / revenue',
              'one_off_operating_gain': None if gain is None else _fmt(gain),
              'recurring_operating_profit': None if recurring is None else _fmt(recurring),
              'adjustment_formula': 'operating_profit - signed_one_off_operating_gain',
              'independent_evidence': corroboration,
              'disclosure_check': checks or {'status': 'no_comparison_disclosed'}}
    return result, anchor, profit, gain


def _require_full_year(read, period):
    start, end = date.fromisoformat(period.start), date.fromisoformat(period.end)
    if start == date(start.year, 1, 1) and end == date(start.year, 12, 31):
        return
    # The issuer calendar supplies the actual boundaries, including week-based years.
    # A short/transition filing alone does not certify one full year of EBIT.
    field = 'year_ending/' + period.end
    proof = read.cell('fiscal_calendar', field, ('months', 'weeks'), 'full_fiscal_year',
                      period=period, currency='-', optional=True)
    _need(proof is not None, f'full_fiscal_year_required:{period.end}')
    count, row = proof
    if row.unit == 'months':
        months = 12 * (end.year - start.year) + end.month - start.month + 1
        complete = (count == months == 12 and start.day == 1
                    and end.day == monthrange(end.year, end.month)[1])
    else:
        complete = count in (52, 53) and (end - start).days + 1 == count * 7
    _need(complete, f'incomplete_fiscal_year:{period.end}')


def _forecast(read, anchor, statement, scenario, method):
    _need(method is not None and method != '', 'missing_forecast_configuration')
    _need(method == 'volume_price_cost', 'unsupported_forecast_method')
    _need(isinstance(scenario, str) and scenario.strip(), 'missing_scenario')
    group = 'forecast/' + scenario
    volume, first = read.cell(group, 'volume', 'items', 'assumption', currency='-')
    p = first.period
    _need(p.kind != 'point' and p.start > anchor.period.end and p.end > read.as_of[:10],
          'invalid_forecast_horizon')

    def driver(field, unit):
        value, row = read.cell(group, field, unit, 'assumption', period=p, currency=anchor.currency)
        _need((row.source, row.revision) == (first.source, first.revision),
              f'mixed_forecast_version:{field}')
        return value

    price = driver('unit_price', 'currency/item')
    cost = driver('unit_cost', 'currency/item')
    fixed = driver('fixed_operating_cost', 'currency')
    _need(min(volume, price, cost, fixed) >= 0, 'negative_driver')
    revenue = volume * price
    expenses = volume * cost + fixed
    ebit = revenue - expenses
    result = {'scenario': scenario, 'method': method, 'period': asdict(p),
              'currency': anchor.currency, 'unit': 'currency', 'revenue': _fmt(revenue),
              'operating_cost': _fmt(expenses), 'recurring_ebit': _fmt(ebit),
              'formula': 'volume * (unit_price - unit_cost) - fixed_operating_cost',
              'sensitivity_per_unit': {
                  'volume': {'revenue': _fmt(price), 'ebit': _fmt(price - cost)},
                  'unit_price': {'revenue': _fmt(volume), 'ebit': _fmt(volume)},
                  'unit_cost': {'revenue': '0', 'ebit': _fmt(-volume)},
                  'fixed_operating_cost': {'revenue': '0', 'ebit': '-1'}}}
    if p.kind == anchor.period.kind == 'annual':
        _require_full_year(read, anchor.period)
        _require_full_year(read, p)
        comparable_revenue = Decimal(statement['revenue']) * _SCALES[anchor.unit]
        result['change_from_reported_annual_revenue'] = _fmt(revenue - comparable_revenue)
    return result, p, ebit


def _valuation(read, anchor, reported, gain, forecast_period, ebit, method):
    _need(method == 'forward_ev_ebit', 'missing_valuation_configuration' if not method
          else 'unsupported_valuation_method')
    _need(anchor.period.kind == forecast_period.kind == 'annual', 'annual_ebit_required')
    _need(ebit > 0, 'nonpositive_forward_ebit')
    _need(gain is not None, 'missing_evidence:statement/one_off_operating_gain')
    scale = _SCALES[anchor.unit]
    reported, one_off = reported * scale, gain * scale
    recurring = reported - one_off
    market = {}
    point = None
    for field, unit, currency in [('price', 'currency/share', anchor.currency),
                                  ('shares', 'shares', '-'), ('net_debt', 'currency', anchor.currency)]:
        value, row = read.cell('market', field, unit, 'as_of', period=point, currency=currency)
        point = row.period
        _need(point.kind == 'point' and point.end == read.as_of[:10] and
              _time(row.effective_at) == read.as_of, f'market_time_mismatch:{field}')
        if field == 'price':
            _need(_time(row.available_at) >= _time(row.effective_at), 'quote_before_observation')
        market[field] = value
    price, shares, debt = market['price'], market['shares'], market['net_debt']
    _need(price > 0 and shares > 0, 'nonpositive_price_or_shares')
    multiples = {}
    for case in ('low', 'base', 'high'):
        multiple, _ = read.cell('multiples', case, 'EV/EBIT', 'assumption',
                                currency='-', period=forecast_period)
        multiples[case] = multiple
    low, base, high = (multiples[key] for key in ('low', 'base', 'high'))
    _need(0 < low <= base <= high, 'invalid_multiple_range')
    _need(low * ebit >= debt, 'nonpositive_equity_range')
    ev = price * shares + debt
    _need(ev > 0, 'nonpositive_market_ev')
    implied = ev / base
    prices = {case: _fmt((multiple * ebit - debt) / shares)
              for case, multiple in multiples.items()}
    return {'method': method, 'currency': anchor.currency, 'amount_unit': 'currency',
            'price_unit': 'currency/share', 'price': _fmt(price),
            'reported_ebit': _fmt(reported), 'one_off_operating_gain': _fmt(one_off),
            'historical_recurring_ebit': _fmt(recurring), 'forward_recurring_ebit': _fmt(ebit),
            'value_per_share': prices, 'formula': '(forward_recurring_ebit * EV/EBIT - net_debt) / shares',
            'market_enterprise_value': _fmt(ev), 'price_implied_forward_ebit': _fmt(implied),
            'implied_less_forecast_ebit': _fmt(implied - ebit),
            'implied_less_historical_recurring_ebit': _fmt(implied - recurring),
            'implied_ev_ebit_at_forecast': _fmt(ev / ebit),
            'implied_change_from_recurring_pct': (
                _fmt((implied - recurring) * 100 / recurring) if recurring > 0 else None),
            'sensitivity_per_unit': {'forward_ebit': _fmt(base / shares),
                                     'multiple': _fmt(ebit / shares), 'net_debt': _fmt(-1 / shares)},
            'limitations': ['Annual recurring operating EBIT, excluding one-off operating items.',
                            'Implied EBIT is conditional on the base forward EV/EBIT multiple.',
                            'The EV-to-common-equity bridge assumes net debt is the only adjustment.']}


def evaluate(stage, *, read_cell, security_id, as_of, read_at, usage, scenario=None,
             forecast_method=None, valuation_method=None):
    """Return sourced results or a gap without a forecast/price range on failure.

    Monetary cells use a named currency and unit. Source values are fixed-point
    strings (24 integer and 12 fractional digits at most). Arithmetic uses 160
    significant digits and half-even rounding; display rounds to 12 places.
    The market point date is the UTC snapshot day. Bind all reader calls for
    one evaluation to the same immutable upstream snapshot and current grant.
    For a non-calendar annual comparison, fiscal_calendar/year_ending/<end>
    must document the issuer's exact inclusive period, with basis full_fiscal_year,
    currency '-' and a count of fiscal months (12) or fiscal weeks (52 or 53).
    """
    result = {'stage': stage, 'security_id': security_id, 'as_of': as_of, 'read_at': read_at,
              'usage': usage, 'facts': {}}
    try:
        _need(stage in ('S02-08', 'S02-09', 'S02-10'), 'unknown_stage')
        read = _Reading(read_cell, security_id, as_of, usage, read_at)
        result['facts'] = read.facts
        with localcontext(Context(prec=160, rounding=ROUND_HALF_EVEN)):
            statement, anchor, reported, gain = _statement(read)
            result['statement'] = statement
            if stage != 'S02-08':
                forecast, period, ebit = _forecast(read, anchor, statement, scenario, forecast_method)
                result['forecast'] = forecast
            if stage == 'S02-10':
                result['valuation'] = _valuation(read, anchor, reported, gain, period, ebit, valuation_method)
    except Gap as exc:
        return {**result, 'status': 'unavailable', 'reason': str(exc)}
    return {**result, 'status': 'calculated'}
