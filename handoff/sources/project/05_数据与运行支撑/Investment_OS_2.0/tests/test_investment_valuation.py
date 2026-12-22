"""Isolated source tables for a fictitious business. All expected totals are hand checked."""
from dataclasses import replace
from decimal import Decimal, localcontext
import unittest

from domains.investment.valuation import Cell, Period, evaluate


SECURITY = 'fixture:paper-mill'
AS_OF = '2025-02-05T15:00:00+00:00'
READ_AT = '2025-02-06T10:00:00+00:00'
HISTORY = Period('2024-01-01', '2024-12-31', 'annual')
FORWARD = Period('2025-01-01', '2025-12-31', 'annual')
POINT = Period('2025-02-05', '2025-02-05', 'point')


def fixture_cells():
    rows = {}

    def add(group, field, value, unit, currency, period, basis, source):
        market = group == 'market'
        rows[group, field] = Cell(
            SECURITY, group, field, value, currency, unit, period, basis,
            'fixture:' + source, 'v1', f'table/row/{field}',
            AS_OF if market else '2025-02-01T12:00:00Z',
            READ_AT, AS_OF if market else None, origin='first:' + source)

    for field, value in [('operating_profit', '120'), ('revenue', '600'),
                         ('one_off_operating_gain', '20'), ('recurring_operating_costs', '500')]:
        add('statement', field, value, 'currency', 'USD', HISTORY, 'reported', 'annual-table')
    add('statement', 'disclosed_margin_pct', '20.00', 'percent', '-', HISTORY, 'reported',
        'annual-table')
    for field, value, unit, currency in [
            ('volume', '100', 'items', '-'), ('unit_price', '10', 'currency/item', 'USD'),
            ('unit_cost', '8', 'currency/item', 'USD'),
            ('fixed_operating_cost', '80', 'currency', 'USD')]:
        add('forecast/base', field, value, unit, currency, FORWARD, 'assumption', 'driver-sheet')
    for field, value, unit, currency in [('price', '9', 'currency/share', 'USD'),
                                         ('shares', '100', 'shares', '-'),
                                         ('net_debt', '100', 'currency', 'USD')]:
        add('market', field, value, unit, currency, POINT, 'as_of', 'market-sheet')
    for field, value in [('low', '8'), ('base', '10'), ('high', '12')]:
        add('multiples', field, value, 'EV/EBIT', '-', FORWARD, 'assumption', 'peer-sheet')
    return rows


class ValuationTests(unittest.TestCase):
    def setUp(self):
        self.rows = fixture_cells()

    def change(self, group, field, **values):
        self.rows[group, field] = replace(self.rows[group, field], **values)

    def report(self, stage='S02-10', **opts):
        config = dict(read_cell=self.read, security_id=SECURITY, as_of=AS_OF, read_at=READ_AT,
                      usage='historical_research', scenario='base', forecast_method='volume_price_cost',
                      valuation_method='forward_ev_ebit')
        return evaluate(stage, **(config | opts))

    def read(self, security, group, field, cutoff, usage, actual):
        return self.rows[group, field]

    def test_S02_08_ok(self):
        result = self.report('S02-08')
        statement = result['statement']
        self.assertEqual(result['status'], 'calculated')
        self.assertEqual(statement['formula'], '100 * operating_profit / revenue')
        self.assertEqual(statement['disclosure_check']['margin_pct']['difference'], '0')
        self.assertEqual(statement['disclosure_check']['recurring_ebit'],
                         {'from_revenue_less_costs': '100', 'difference': '0'})
        self.assertEqual(result['facts']['statement/revenue']['locator'], 'table/row/revenue')
        self.assertEqual(result['facts']['statement/operating_profit']['value'], '120')

    def test_S02_08_error(self):
        for update, code in [({'basis': 'adjusted'}, 'basis_mismatch'),
                             ({'period': replace(HISTORY, kind='ytd')}, 'period_mismatch'),
                             ({'value': '0'}, 'zero_revenue')]:
            with self.subTest(update=update):
                self.rows = fixture_cells()
                self.change('statement', 'revenue', **update)
                r = self.report('S02-08')
                self.assertIn(code, r['reason'])
                self.assertNotIn('statement', r)

    def test_S02_08_acceptance(self):
        self.assertEqual(self.report('S02-08')['statement']['operating_margin_pct'], '20')
        self.change('statement', 'revenue', unit='thousand_currency')
        self.assertIn('unit_mismatch', self.report('S02-08')['reason'])

    def test_S02_09_ok(self):
        r = self.report('S02-09')
        f = r['forecast']
        self.assertEqual((f['scenario'], f['operating_cost'], f['recurring_ebit']),
                         ('base', '880', '120'))
        self.assertEqual(f['sensitivity_per_unit']['volume'], {'revenue': '10', 'ebit': '2'})
        self.assertEqual(r['facts']['forecast/base/unit_cost']['source'], 'fixture:driver-sheet')

    def test_S02_09_error(self):
        self.assertEqual(self.report('S02-09', forecast_method=None)['reason'],
                         'missing_forecast_configuration')
        del self.rows['forecast/base', 'unit_cost']
        r = self.report('S02-09')
        self.assertIn('missing_evidence:forecast/base/unit_cost', r['reason'])
        self.assertNotIn('forecast', r)

    def test_S02_09_acceptance(self):
        self.assertEqual(self.report('S02-09')['forecast']['revenue'], '1000')
        for (group, field), row in list(self.rows.items()):
            if group == 'forecast/base':
                self.rows['forecast/high', field] = replace(row, group='forecast/high',
                    source='fixture:high-driver-sheet', value='110' if field == 'volume' else row.value)
        r = self.report('S02-09', scenario='high')
        self.assertEqual(r['forecast']['revenue'], '1100')
        self.assertEqual(r['forecast']['recurring_ebit'], '140')
        self.assertEqual(r['facts']['forecast/high/volume']['value'], '110')

    def test_S02_10_ok(self):
        r = self.report()
        self.assertEqual(r['status'], 'calculated')
        v = r['valuation']
        self.assertEqual(v['value_per_share'], {'low': '8.6', 'base': '11', 'high': '13.4'})
        self.assertEqual(v['sensitivity_per_unit']['multiple'], '1.2')
        self.assertEqual(v['market_enterprise_value'], '1000')
        self.assertEqual(v['price_implied_forward_ebit'], '100')
        self.assertEqual(v['implied_less_forecast_ebit'], '-20')
        self.assertIn('net debt', ' '.join(v['limitations']))
        self.change('market', 'price', value='11')
        v = self.report()['valuation']
        self.assertEqual(v['price_implied_forward_ebit'], '120')
        self.assertEqual(v['implied_less_forecast_ebit'], '0')

    def test_S02_10_error(self):
        self.assertEqual(self.report(valuation_method='unknown')['reason'],
                         'unsupported_valuation_method')
        self.change('market', 'net_debt', currency='CAD')
        self.assertIn('currency_mismatch', self.report()['reason'])
        del self.rows['multiples', 'base']
        self.change('market', 'net_debt', currency='USD')
        self.assertIn('missing_evidence:multiples/base', self.report()['reason'])

    def test_S02_10_acceptance(self):
        v = self.report()['valuation']
        self.assertEqual((v['reported_ebit'], v['historical_recurring_ebit'],
                          v['implied_less_historical_recurring_ebit']), ('120', '100', '0'))
        for key, updates in [(('market', 'net_debt'), None), (('market', 'shares'), {'unit': ''}),
                             (('market', 'price'), {'currency': ''}),
                             (('statement', 'one_off_operating_gain'), None)]:
            with self.subTest(key=key):
                self.rows = fixture_cells()
                if updates is None:
                    del self.rows[key]
                else:
                    self.change(*key, **updates)
                r = self.report()
                self.assertEqual(r['status'], 'unavailable')
                self.assertNotIn('valuation', r)

    def test_visible_history_vs_replay_and_current_access(self):
        self.assertEqual(self.report(usage='replay')['status'], 'unavailable')
        for key, row in self.rows.items():
            self.rows[key] = replace(row, ready_at=AS_OF)
        self.assertEqual(self.report(usage='replay')['status'], 'calculated')
        calls = []

        def deny(security, group, field, cutoff, usage, actual):
            calls.append((cutoff, actual))
            raise PermissionError

        result = self.report(read_cell=deny)
        self.assertIn('access_denied', result['reason'])
        self.assertNotEqual(*calls[0])
        self.assertFalse(result['facts'])
        with self.assertRaises(TypeError):
            self.report(authorized=True)

    def test_future_evidence_and_clock_boundaries(self):
        self.change('statement', 'revenue', available_at=READ_AT)
        self.assertIn('not_visible', self.report()['reason'])
        self.assertNotIn('statement/revenue', self.report()['facts'])
        self.rows = fixture_cells()
        for value in ('2025-02-05', '2025-02-05T15:00:00', '2025-02-05T15:00:00-00:00'):
            self.assertEqual(self.report(as_of=value)['reason'], 'invalid_time')
        self.assertIn('read_before_cutoff', self.report(read_at='2025-02-01T00:00:00Z')['reason'])
        self.assertEqual(self.report(as_of='2025-02-06T02:00:00+11:00')['status'], 'calculated')

    def test_independent_statement_disagreement_blocks_forecast_and_valuation(self):
        for field, value, reason in [('disclosed_margin_pct', '19.00', 'disclosed_margin_difference:1'),
                                     ('recurring_operating_costs', '510', 'recurring_ebit_difference:10')]:
            self.rows = fixture_cells()
            self.change('statement', field, value=value)
            r = self.report()
            self.assertEqual(r['reason'], reason)
            self.assertNotIn('forecast', r)
            self.assertNotIn('valuation', r)

    def test_unavailable_comparison_is_explicit(self):
        del self.rows['statement', 'disclosed_margin_pct']
        del self.rows['statement', 'recurring_operating_costs']
        del self.rows['statement', 'one_off_operating_gain']
        s = self.report('S02-08')['statement']
        self.assertEqual(s['disclosure_check']['status'], 'no_comparison_disclosed')
        self.assertIsNone(s['recurring_operating_profit'])

    def test_source_identity_version_locator_and_horizon(self):
        for key, kwargs in [
                (('statement', 'revenue'), {'revision': 'v2'}),
                (('statement', 'revenue'), {'locator': 'table/row/operating_profit'}),
                (('market', 'shares'), {'security_id': 'fixture:other'}),
                (('forecast/base', 'volume'), {'source': ''}),
                (('forecast/base', 'unit_cost'), {'period': HISTORY}),
                (('market', 'net_debt'), {'effective_at': '2025-02-05T14:59:59Z'}),
                (('multiples', 'base'), {'period': HISTORY})]:
            with self.subTest(key=key, kwargs=kwargs):
                self.rows = fixture_cells()
                self.change(*key, **kwargs)
                self.assertNotIn('valuation', self.report())

    def test_unusable_model_and_divisors(self):
        for key, value in [(('market', 'shares'), '0'), (('market', 'price'), '-1'),
                           (('multiples', 'low'), '11'), (('multiples', 'base'), '0'),
                           (('forecast/base', 'unit_cost'), '10'),
                           (('forecast/base', 'volume'), '-1')]:
            self.rows = fixture_cells()
            self.change(*key, value=value)
            self.assertNotIn('valuation', self.report())

    def test_signed_one_off_loss_and_net_cash(self):
        self.change('statement', 'one_off_operating_gain', value='-20')
        self.change('statement', 'recurring_operating_costs', value='460')
        self.change('market', 'net_debt', value='-100')
        v = self.report()['valuation']
        self.assertEqual(v['historical_recurring_ebit'], '140')
        self.assertEqual(v['price_implied_forward_ebit'], '80')
        self.assertEqual(v['value_per_share']['base'], '13')

    def test_thousands_scale_and_decimal_context_independence(self):
        for key, row in self.rows.items():
            if row.group == 'statement' and row.unit == 'currency':
                self.rows[key] = replace(row, unit='thousand_currency',
                                         value=format(Decimal(row.value) / 1000, 'f'))
        with localcontext() as ambient:
            ambient.prec = 2
            v = self.report()['valuation']
        self.assertEqual(v['historical_recurring_ebit'], '100')
        self.assertEqual(v['value_per_share']['high'], '13.4')

    def test_only_finite_fixed_point_strings(self):
        for value in ('NaN', '1E3', 'inf', '0.1234567890123', 1.25, True):
            self.change('market', 'shares', value=value)
            self.assertIn('invalid_decimal', self.report()['reason'])

    def test_independent_sources_show_coverage_and_disagreement(self):
        reported = self.rows['statement', 'operating_profit']
        key = ('corroboration', 'operating_profit')
        self.rows[key] = replace(reported, group='corroboration', source='fixture:independent',
                                 origin='second:operating-records')
        checks = self.report()['statement']['independent_evidence']
        self.assertEqual(checks['operating_profit'], {'status': 'matched', 'difference': '0'})
        self.assertEqual(checks['revenue'], {'status': 'missing'})
        self.change(*key, value='125')
        r = self.report()
        self.assertEqual(r['reason'], 'independent_evidence_difference:operating_profit:-5')
        self.assertNotIn('valuation', r)
        self.assertEqual(r['facts']['corroboration/operating_profit']['value'], '125')

    def test_copy_of_same_original_is_not_independent(self):
        row = self.rows['statement', 'revenue']
        self.rows['corroboration', 'revenue'] = replace(row, group='corroboration',
                                                        source='fixture:republication')
        self.assertEqual(self.report()['reason'], 'correlated_source:revenue')

    def test_known_price_cannot_predate_its_own_observation(self):
        self.change('market', 'price', available_at='2025-02-05T14:00:00Z')
        self.assertEqual(self.report()['reason'], 'quote_before_observation')

    def test_price_sensitivity_matches_separate_finite_difference(self):
        base = self.report()['valuation']
        self.change('multiples', 'base', value='11')
        shocked = self.report()['valuation']
        diff = Decimal(shocked['value_per_share']['base']) - Decimal(base['value_per_share']['base'])
        self.assertEqual(diff, Decimal(base['sensitivity_per_unit']['multiple']))
        self.assertEqual(base['implied_change_from_recurring_pct'], '0')
        self.assertEqual(self.report()['forecast']['change_from_reported_annual_revenue'], '400')

    def set_period(self, groups, period):
        for (group, field), row in self.rows.items():
            if group in groups:
                self.change(group, field, period=period)

    def test_one_driver_from_a_new_revision_blocks_the_forecast(self):
        self.change('forecast/base', 'unit_cost', value='7', revision='v2')
        result = self.report()
        self.assertNotIn('valuation', result,
                         f"unexpected valuation: {result.get('valuation', {}).get('value_per_share')}")
        self.assertNotIn('forecast', result)
        self.assertEqual(result['reason'], 'mixed_forecast_version:unit_cost')

    def test_one_day_cannot_supply_forward_annual_ebit(self):
        day = Period('2025-12-31', '2025-12-31', 'annual')
        self.set_period(('forecast/base', 'multiples'), day)
        result = self.report()
        self.assertNotIn('valuation', result,
                         f"unexpected valuation: {result.get('valuation', {}).get('value_per_share')}")
        self.assertEqual(result['status'], 'unavailable')

    def certify_fiscal_year(self, period, count, unit):
        field = 'year_ending/' + period.end
        self.rows['fiscal_calendar', field] = replace(
            self.rows['statement', 'operating_profit'], group='fiscal_calendar', field=field,
            period=period, unit=unit, currency='-', basis='full_fiscal_year', value=count,
            source='fixture:issuer-calendar', origin='first:issuer-calendar', locator=field)

    def test_coherent_new_scenario_revision_can_change_the_value(self):
        for (group, field), row in self.rows.items():
            if group == 'forecast/base':
                self.change(group, field, revision='v2', value='7' if field == 'unit_cost' else row.value)
        self.assertEqual(self.report()['valuation']['value_per_share']['base'], '21')

    def test_revision_names_are_local_to_each_driver_source(self):
        self.change('forecast/base', 'unit_price', source='fixture:other-scenario-sheet')
        result = self.report('S02-09')
        self.assertEqual(result['reason'], 'mixed_forecast_version:unit_price')
        self.assertNotIn('forecast', result)

    def test_partial_history_and_multi_year_forecast_cannot_supply_annual_comparison(self):
        for groups, period in [
                (('statement',), replace(HISTORY, start='2024-01-02')),
                (('forecast/base', 'multiples'), replace(FORWARD, end='2026-12-31'))]:
            with self.subTest(period=period):
                self.rows = fixture_cells()
                self.set_period(groups, period)
                result = self.report()
                self.assertEqual(result['reason'], 'full_fiscal_year_required:' + period.end)
                self.assertNotIn('forecast', result)
                self.assertNotIn('valuation', result)

    def test_issuer_calendar_binds_both_non_calendar_years(self):
        history = Period('2023-07-01', '2024-06-30', 'annual')
        forward = Period('2024-07-01', '2025-06-30', 'annual')
        self.set_period(('statement',), history)
        self.set_period(('forecast/base', 'multiples'), forward)
        self.certify_fiscal_year(history, '12', 'months')
        self.assertEqual(self.report()['reason'], 'full_fiscal_year_required:2025-06-30')
        self.certify_fiscal_year(forward, '12', 'months')
        result = self.report()
        self.assertEqual(result['valuation']['value_per_share']['base'], '11')
        self.assertEqual(result['facts']['fiscal_calendar/year_ending/2025-06-30']['period']['start'],
                         '2024-07-01')
        self.set_period(('forecast/base', 'multiples'), replace(forward, start='2024-07-02'))
        self.assertEqual(self.report()['reason'], 'period_mismatch:fiscal_calendar/year_ending/2025-06-30')

    def test_week_based_year_uses_visible_calendar_and_exact_boundaries(self):
        for count, end in [('52', '2026-01-03'), ('53', '2026-01-10')]:
            with self.subTest(count=count):
                self.rows = fixture_cells()
                period = Period('2025-01-05', end, 'annual')
                self.set_period(('forecast/base', 'multiples'), period)
                self.certify_fiscal_year(period, count, 'weeks')
                self.assertEqual(self.report()['valuation']['value_per_share']['base'], '11')
                field = 'year_ending/' + end
                self.change('fiscal_calendar', field, available_at=READ_AT)
                self.assertEqual(self.report()['reason'], 'not_visible:fiscal_calendar/' + field)

    def test_short_filing_cannot_be_certified_by_a_mismatched_count(self):
        period = Period('2025-12-31', '2025-12-31', 'annual')
        self.set_period(('forecast/base', 'multiples'), period)
        for count, unit in [('12', 'months'), ('52', 'weeks')]:
            with self.subTest(unit=unit):
                self.certify_fiscal_year(period, count, unit)
                result = self.report()
                self.assertEqual(result['reason'], 'incomplete_fiscal_year:2025-12-31')
                self.assertNotIn('valuation', result)

    def test_quarterly_forecast_remains_available_on_its_own_terms(self):
        quarter = Period('2025-01-01', '2025-03-31', 'quarter')
        self.set_period(('forecast/base', 'multiples'), quarter)
        forecast = self.report('S02-09')['forecast']
        self.assertEqual(forecast['recurring_ebit'], '120')
        self.assertNotIn('change_from_reported_annual_revenue', forecast)
        self.assertEqual(self.report()['reason'], 'annual_ebit_required')

    def test_reported_fields_cannot_be_available_before_period_end(self):
        for group, field in [('statement', 'revenue'), ('statement', 'one_off_operating_gain'),
                             ('corroboration', 'operating_profit')]:
            with self.subTest(group=group, field=field):
                self.rows = fixture_cells()
                if group == 'corroboration':
                    self.rows[group, field] = replace(self.rows['statement', field], group=group,
                                                      source='peer', origin='independent')
                self.change(group, field, available_at='2024-12-01T00:00:00Z')
                result = self.report()
                self.assertEqual(result['status'], 'unavailable')
                self.assertEqual(result['reason'], 'statement_period_not_closed')
                self.assertNotIn('forecast', result)
                self.assertNotIn('valuation', result)

    def test_mixed_market_or_multiple_revisions_block_price_range(self):
        for group, field in [('market', 'net_debt'), ('multiples', 'high')]:
            with self.subTest(group=group, field=field):
                self.rows = fixture_cells()
                self.change(group, field, revision='v2')
                result = self.report()
                self.assertEqual(result['status'], 'unavailable')
                self.assertEqual(result['reason'], f'mixed_{group}_version:{field}')
                self.assertNotIn('valuation', result)
                for key, row in self.rows.items():
                    if row.group == group:
                        self.change(*key, revision='v2')
                self.assertEqual(self.report()['valuation']['value_per_share']['base'], '11')

    def test_mirror_cannot_become_independent_by_padding_lineage(self):
        row = self.rows['statement', 'revenue']
        self.rows['corroboration', 'revenue'] = replace(
            row, group='corroboration', source='fixture:mirror', origin=row.origin + ' ')
        result = self.report()
        self.assertEqual(result['status'], 'unavailable')
        self.assertNotIn('statement', result)

    def test_unrecognized_currency_cannot_support_a_consistent_looking_range(self):
        for key, row in self.rows.items():
            if row.currency == 'USD':
                self.change(*key, currency='UNK')
        result = self.report()
        self.assertEqual(result['status'], 'unavailable')
        self.assertIn('currency_mismatch', result['reason'])
        self.assertNotIn('valuation', result)
