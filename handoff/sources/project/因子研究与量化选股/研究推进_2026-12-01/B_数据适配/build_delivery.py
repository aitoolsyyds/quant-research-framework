"""Bounded local samples and executable integrity checks; never computes factors/returns."""
import hashlib
import json
import platform
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow
import pyarrow.parquet as pq

from adapter import ROOT, VERSION, clean_prices, clean_membership, clean_facts, clean_actions, native_id, window_constraints

OUT = Path(__file__).resolve().parent
SOURCE = ROOT / '因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01'
ENTRY = SOURCE / 'review_batch_v2_1/batch_interface_v2_1.json'
RIGHTS = SOURCE / 'rights_support_v1/batch_interface.json'


def read(path):
    return json.loads(Path(path).read_text())


def write(name, value):
    (OUT / name).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n')


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    interface, rights = read(ENTRY), read(RIGHTS)
    assert interface['version'] == 'sharadar-purpose-batch-v2.1-metadata-correction'
    assert Path(rights['qualified_monthly_input']) == ENTRY
    paths = {k: Path(v) for k, v in interface['datasets'].items()}
    paths['actions'] = Path(rights['actions_units_corrected'])
    paths['daily_sample'] = SOURCE / 'derived/representative_daily_prices.parquet'
    calendar = pd.read_csv(interface['calendar']['path']).rename(columns={'close': 'close_at'})
    calendar['session_date'] = pd.to_datetime(calendar.session_date)
    calendar['close_at'] = pd.to_datetime(calendar.close_at, utc=True)
    footers = {}
    for key in ['quotes', 'eligibility', 'annual_assets', 'actions', 'daily_sample']:
        p = paths[key]
        f = pq.ParquetFile(p)
        footers[key] = dict(path=str(p), bytes=p.stat().st_size, rows=f.metadata.num_rows,
            row_groups=f.num_row_groups, schema=str(f.schema_arrow), binding='path,size,footer;no new full-file hash')
    write('input_footers.json', footers)
    descriptions = read(SOURCE / 'derived/official_field_descriptions.json')
    write('field_reference_excerpt.json', [x for x in descriptions if
        (x['table'] == 'stocks' and x['indicator'] in ['close','closeadj','closeunadj','volume']) or
        (x['table'] in ['fundamentals','daily'] and x['indicator'] in ['assets','marketcap','date','dimension','sharesbas','sharefactor','price'])])

    # Existing 94k representative table is small; select historical, recent and zero-volume observations.
    daily = pq.read_table(paths['daily_sample']).to_pandas().sort_values(['permaticker', 'date'])
    prices = pd.concat([daily.groupby('permaticker').head(12), daily.groupby('permaticker').tail(12),
        daily.loc[daily.volume.eq(0)].groupby('permaticker').head(6)]).drop_duplicates(['permaticker','date'])
    cleaned = clean_prices(prices, calendar, paths['daily_sample'], signal_at='2025-01-02T21:00:00Z')
    cleaned.to_parquet(OUT / 'sample_prices_clean.parquet', index=False)
    # First 8192 rows of each of three row groups, not a whole eligibility scan.
    ef = pq.ParquetFile(paths['eligibility'])
    blocks = [next(ef.iter_batches(batch_size=8192, row_groups=[i])).to_pandas()
        for i in [0, ef.num_row_groups//2, ef.num_row_groups-1]]
    em = pd.concat(blocks, ignore_index=True)
    em = em.drop_duplicates(['permaticker','score_month'])
    membership = clean_membership(em, paths['eligibility'])
    membership.to_parquet(OUT / 'sample_membership_clean.parquet', index=False)
    membership.groupby('score_month').agg(sample_rows=('eligible','size'), eligible=('eligible','sum'),
        paired_eligible=('paired_subset_eligible','sum')).assign(scope='BOUNDED_ROW_GROUP_SAMPLE_NOT_FULL_MONTH_COVERAGE').to_csv(OUT/'sample_paired_sensitivity.csv')
    # ARY is 186111 rows. Read a single bounded batch and a predicate-selected known version case.
    annual = next(pq.ParquetFile(paths['annual_assets']).iter_batches(batch_size=2048)).to_pandas()
    khc = pq.read_table(paths['annual_assets'], filters=[('permaticker','=',165518)]).to_pandas()
    annual = pd.concat([annual, khc], ignore_index=True).drop_duplicates(['permaticker','dimension','date','reportperiod'])
    notices = pd.read_csv(paths['financial_reliability_notices'])
    overlay = read(paths['KHC_asset_version_overlay'])
    facts = clean_facts(annual, calendar, paths['annual_assets'], '2025-01-02T21:00:00Z', notices, overlay)
    facts.to_parquet(OUT / 'sample_facts_clean.parquet', index=False)
    act = next(pq.ParquetFile(paths['actions']).iter_batches(batch_size=8192)).to_pandas()
    dictionary = pd.read_csv(SOURCE/'rights_support_v1/action_type_unit_contract.csv')
    buyer = act.loc[act.action.eq('acquisitionof') & act.permaticker.notna() & act.contra_permaticker.notna()].iloc[0]
    target = act.loc[act.action.eq('acquisitionby') & act.date.eq(buyer.date) & act.ticker.eq(buyer.contraticker)
        & act.contraticker.eq(buyer.ticker)].iloc[0]
    pair = pd.DataFrame([buyer, target])
    pair.to_csv(OUT/'acquisition_role_real_pair.csv',index=False)
    write('acquisitionof_role_evidence.json', dict(status='PASS_SAME_SOURCE_ROLE_AND_UNIT', source=str(paths['actions']),
        official_dictionary=str(SOURCE/'rights_support_v1/action_type_unit_contract.csv'),
        definitions=dictionary.loc[dictionary.action.isin(['acquisitionof','acquisitionby'])].to_dict('records'),
        pair=pair.where(pair.notna(),None).to_dict('records'),
        conclusion='acquisitionof ticker is buyer;contra is target;value is target final marketcap USD millions,not per-buyer-share cash or quantity. This row itself gives no buyer-share transformation/distribution.',
        routing='Buyer acquisitionof relationship metadata alone need not block buyer price/wealth window. Retain every other simultaneous typed action. Target acquisitionby marks target exit and still requires terminal rights route.',
        boundary='Not an independent transaction-term audit or proof no other buyer rights action exists;never ignore all acquisition* by prefix.'))
    act = act.groupby('action', dropna=False).head(5).reset_index(drop=True)
    actions = clean_actions(act, paths['actions'])
    actions.to_parquet(OUT / 'sample_actions_clean.parquet', index=False)

    checks = {}
    def check(name, value):
        assert bool(value), name
        checks[name] = 'PASS'
    check('native_exact_id', native_id('000196290.0') == 'SHARADAR:196290' and native_id('196290.5') is None and native_id(None) is None)
    check('native_large_integer_not_float', native_id('9007199254740993') == 'SHARADAR:9007199254740993')
    check('source_prices_unchanged', cleaned.set_index(['permaticker','date']).close.sort_index().equals(
        prices.assign(date=pd.to_datetime(prices.date)).set_index(['permaticker','date']).close.sort_index()))
    check('zero_volume_retained_close_valid', cleaned.zero_volume.any() and cleaned.loc[cleaned.zero_volume,'close_ready'].all()
        and not cleaned.loc[cleaned.zero_volume,'liquidity_observation_ready'].any())
    check('strict_after_date_utc', (cleaned.available_at.dt.tz_convert('America/New_York').dt.date > cleaned.date.dt.date).all())
    check('delay_order', (cleaned.available_at < cleaned.available_plus1_at).all() and (cleaned.available_plus1_at < cleaned.available_plus2_at).all())
    check('signal_clock_applied', cleaned.close_usable_at_signal.equals(cleaned.close_ready & cleaned.available_at.le(pd.Timestamp('2025-01-02T21:00:00Z'))))
    check('future_prices_not_usable', (~cleaned.loc[cleaned.available_at.gt(pd.Timestamp('2025-01-02T21:00:00Z')),'close_usable_at_signal']).all())
    check('acquisition_pair_reciprocal', buyer.permaticker == target.contra_permaticker and target.permaticker == buyer.contra_permaticker and buyer.value == target.value)
    check('paired_subset_only_eligible', not (membership.paired_subset_eligible & ~membership.eligible).any())
    check('membership_key_and_inclusive', not membership.duplicated(['security_id','score_month']).any()
        and membership.last_trade_session_inclusive.all() and not membership.label_availability_filters_membership.any())
    check('facts_asof', facts.loc[facts.assets_ready,'available_at'].le(pd.Timestamp('2025-01-02T21:00:00Z')).all())
    check('source_action_values_preserved', actions.value.reset_index(drop=True).equals(act.value.reset_index(drop=True)))
    check('metadata_not_cash', not actions.loc[actions.action.isin(['listed','delisted','acquisitionby','acquisitionof','mergerto','mergerfrom','regulatorydelisting','voluntarydelisting']), 'automatic_cash_component'].any())
    check('no_labels_or_execution_claim', not actions.label_ready.any() and not cleaned.execution_ready.any())
    exceptions = read(paths['rights_use_exceptions'])
    check('rights_only_dependent_window', bool(window_constraints('SHARADAR:198310','2019-11-01','2019-12-01',exceptions))
        and not window_constraints('SHARADAR:198310','2018-11-01','2018-12-01',exceptions)
        and not window_constraints('SHARADAR:198310','2019-11-21','2019-12-01',exceptions))
    # Real-row perturbations test independent field exclusions and duplicate protection.
    fixture = prices.iloc[:1].copy()
    fixture['high'] = fixture['low'] - 1
    bad = clean_prices(fixture, calendar, paths['daily_sample'])
    check('bad_ohlc_only_blocks_ohlcv', bad.close_ready.all() and not bad.ohlcv_ready.any())
    fixture = pd.concat([prices.iloc[:1], prices.iloc[:1]], ignore_index=True)
    check('duplicates_excluded_all_copies', not clean_prices(fixture, calendar, paths['daily_sample']).close_ready.any())
    fixture = prices.iloc[:1].copy(); fixture['date'] = calendar.session_date.max()
    endpoint = clean_prices(fixture, calendar, paths['daily_sample'], signal_at='2030-01-01T21:00:00Z')
    check('calendar_tail_missing_availability_not_usable', endpoint.close_ready.all() and endpoint.available_at.isna().all() and not endpoint.close_usable_at_signal.any())
    check('missing_signal_clock_not_usable', not clean_prices(prices.iloc[:1],calendar,paths['daily_sample']).close_usable_at_signal.any())
    fixture = annual.iloc[:1].copy(); fixture['dimension'] = 'MRY'
    check('mr_not_backfilled', not clean_facts(fixture, calendar, paths['annual_assets'], '2025-01-02T21:00:00Z', notices, overlay).assets_ready.any())
    # An actual KHC affected row verifies original/hold/correction without calculating a factor.
    k = khc.loc[pd.to_datetime(khc.reportperiod).eq(pd.Timestamp(overlay['reportperiod']))].head(1)
    check('khc_real_fixture_exists', len(k) == 1)
    views = []
    for clock in ['2018-03-01T21:00:00Z','2019-05-15T21:00:00Z','2019-06-11T21:00:00Z']:
        v = clean_facts(k, calendar, paths['annual_assets'], clock, notices, overlay)
        views.append(v)
    check('khc_original_hold_corrected', views[0].assets.iloc[0] == overlay['original_assets'] and
        'KNOWN_NONRELIANCE_HOLD' in views[1].exclusion_reason.iloc[0] and views[2].assets.iloc[0] == overlay['corrected_assets']
        and views[2].available_at.iloc[0] > pd.Timestamp(overlay['corrected_10K_acceptance_utc']))
    pd.concat(views).to_parquet(OUT/'sample_khc_version_views.parquet', index=False)
    # Actual same-source nominal to normalized quantities, without wealth or return calculations.
    right_cases = read(rights['rights_components_and_factors'])
    from decimal import Decimal
    checked_rights = []
    for r in right_cases:
        f = Decimal(str(r['target_future_split_factor']))
        if r.get('nominal_receiver_ratio') is not None:
            expected = Decimal(str(r['nominal_receiver_ratio'])) * Decimal(str(r['receiver_future_split_factor'])) / f
            check('stock_units_'+r['ticker'], abs(expected - Decimal(str(r['receiver_snapshot_units_per_snapshot_target_unit']))) < Decimal('0.00000001'))
        if r.get('nominal_cash_USD_per_event_target_share') is not None:
            expected = Decimal(str(r['nominal_cash_USD_per_event_target_share'])) / f
            check('cash_units_'+r['ticker'], abs(expected - Decimal(str(r['cash_USD_per_snapshot_target_unit']))) < Decimal('0.00000001'))
        checked_rights.append({'ticker':r['ticker'],'target_factor':str(f),'status':'UNITS_ONLY_NO_LABEL',
            'source':str(Path(rights['rights_components_and_factors']))})
    write('unit_case_checks.json', checked_rights)
    write('validation.json', dict(status='PASS', checks=checks, rows=dict(prices=len(cleaned),membership=len(membership),
        facts=len(facts),actions=len(actions)), paired_sample=dict(eligible=int(membership.eligible.sum()),
        paired=int(membership.paired_subset_eligible.sum())), scope='bounded real samples plus explicit perturbations;not full-data numerical validation',
        template_self_test='data_loader.py all self-tests passed separately', factors_computed=False,labels_computed=False))
    write('execution_receipt.json', dict(version=VERSION,python=sys.version,executable=sys.executable,pandas=pd.__version__,
        pyarrow=pyarrow.__version__,platform=platform.platform(),command=f'.venv-qlib/bin/python "{__file__}"',
        entrypoint=str(ENTRY),entry_sha256=digest(ENTRY),rights_entry=str(RIGHTS),rights_sha256=digest(RIGHTS),
        code_sha256={p.name:digest(p) for p in [Path(__file__),OUT/'adapter.py',ROOT/'因子研究与量化选股/研究框架/sharadar_adapter.py']},
        read_scope='94,086-row existing representative prices;3x8192 membership rows;2048 ARY+KHC predicate;8192 actions;footer+existing summaries',
        old_directories_written=False,large_archives_read_or_hashed=False))
    print(json.dumps(dict(status='PASS',checks=len(checks),rows=read(OUT/'validation.json')['rows']),ensure_ascii=False))


if __name__ == '__main__':
    main()
