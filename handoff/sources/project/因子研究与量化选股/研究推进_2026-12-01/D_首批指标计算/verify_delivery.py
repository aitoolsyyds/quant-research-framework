"""Reproducible arithmetic acceptance: independent Decimal/bisect reference, no outcomes."""
from pathlib import Path
import sys
sys.dont_write_bytecode = True
import bisect
from decimal import Decimal, localcontext
import hashlib
import json
import platform
import gc
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import calculator as c

OUT = Path(__file__).resolve().parent
P = c.PROJECT / '因子研究与量化选股'
ENTRY = P / '研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'
entry = json.loads(ENTRY.read_text())
paths = entry['datasets']
checks = []
samples = []


def check(name, ok, **evidence):
    checks.append(dict(check=name, passed=bool(ok), **evidence))


def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda: f.read(8*1024*1024), b''):
            h.update(b)
    return h.hexdigest()


def dump(name, value):
    (OUT/name).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str, allow_nan=False)+'\n')


def numeq(a, b):
    if a is None or pd.isna(a):
        return b is None or pd.isna(b)
    return b is not None and not pd.isna(b) and abs(float(a)-float(b)) <= 2e-12*max(1, abs(float(a)))


sessions = pd.read_csv(entry['calendar']['path']).rename(columns={'close':'close_at'})
sessions['session_date'] = pd.to_datetime(sessions.session_date).dt.strftime('%Y-%m-%d')
days = sessions.session_date.tolist()
closes = pd.to_datetime(sessions.close_at, utc=True).tolist()
month_ends = {d[:7]: d for d in days}


def ref_available(day):
    # Independent of available_after and materialized ARY availability columns.
    pos = bisect.bisect_right(days, str(day)[:10])
    return closes[pos] if pos < len(days) else None


def reference_mom(frame, period, clock, exceptions):
    months = pd.period_range(pd.Period(str(period),freq='M')-12, periods=12, freq='M')
    required = [month_ends[str(m)] for m in months]
    values = []
    for day in required:
        r = frame.loc[frame.date.astype(str).str[:10].eq(day)]
        if len(r) != 1 or ref_available(day) is None or ref_available(day)>clock:
            return None, {'reason':'missing_or_unavailable_exact_endpoint','required_dates':required}
        v = Decimal(str(r.closeadj.iloc[0]))
        if not v.is_finite() or v<=0:
            return None, {'reason':'invalid_endpoint'}
        values.append(v)
    sid = 'SHARADAR:'+str(int(frame.permaticker.iloc[0]))
    if any(x['security_id']==sid and required[0] <= x['event_date'] <= required[-1] for x in exceptions):
        return None, {'reason':'dependent_rights'}
    with localcontext() as ctx:
        ctx.prec=36
        value = values[-1]/values[0]-1
    return float(value), {'required_dates':required, 'first_closeadj':str(values[0]), 'last_closeadj':str(values[-1]), 'decimal_ratio':str(value), 'latest_input_available_at':str(ref_available(required[-1]))}


annual = pd.read_parquet(paths['annual_assets'])
notices = pd.read_csv(paths['financial_reliability_notices'], keep_default_na=False)
overlay = json.loads(Path(paths['KHC_asset_version_overlay']).read_text())
exceptions = json.loads(Path(paths['rights_use_exceptions']).read_text())
quote_ids = set(annual.loc[annual.canonical_ticker.isin(['AAPL','MSFT','NVDA','KHC','GOOGL']), 'permaticker'].astype(int))
quotes = pd.read_parquet(paths['quotes'], filters=[('permaticker','in',sorted(quote_ids))])


def reference_assets(frame, clock):
    rows=[]
    for r in frame.to_dict('records'):
        av=ref_available(r['date'])
        if r['dimension']=='ARY' and av is not None and av<=clock:
            r=dict(r); r['available']=av; rows.append(r)
    if not rows:
        return None, {'reason':'no_available_ARY'}
    rows.sort(key=lambda r:str(r['reportperiod']))
    year=int(rows[-1]['fiscalperiod'][:4])
    pair=[r for r in rows if r['fiscalperiod'] in [f'{year}-FY',f'{year-1}-FY']]
    if len(pair)!=2 or len({r['fiscalperiod'] for r in pair})!=2:
        return None, {'reason':'missing_or_ambiguous_fiscal_pair'}
    old,new=sorted(pair,key=lambda r:r['fiscalperiod'])
    gap=(pd.Timestamp(new['reportperiod'])-pd.Timestamp(old['reportperiod'])).days
    if not 350<=gap<=380 or not new['currency_metadata_at_snapshot'] or new['currency_metadata_at_snapshot']!=old['currency_metadata_at_snapshot']:
        return None, {'reason':'period_or_currency'}
    for r in pair:
        if int(r['permaticker'])==int(overlay['security_id'].split(':')[-1]) and str(r['reportperiod'])[:10]==overlay['reportperiod']:
            if clock<pd.Timestamp(overlay['nonreliance_at_utc']):
                r['assets']=overlay['original_assets']
            elif clock<ref_available(overlay['corrected_10K_acceptance_utc'][:10]):
                return None, {'reason':'known_dependent_asset_nonreliance'}
            else:
                r['assets']=overlay['corrected_assets'];r['date']=overlay['corrected_10K_acceptance_utc'][:10];r['available']=ref_available(r['date'])
    a,b=Decimal(str(new['assets'])),Decimal(str(old['assets']))
    if not a.is_finite() or not b.is_finite() or a<0 or b<=0:
        return None, {'reason':'invalid_assets'}
    active=[r['filing_date'] for r in notices.loc[notices.permaticker.eq(int(frame.permaticker.iloc[0]))].to_dict('records') if ref_available(r['filing_date']) is not None and ref_available(r['filing_date'])<=clock]
    if active and any(str(r['date'])[:10]<max(active) for r in pair):
        return None, {'reason':'dependent_financial_notice_scope_review'}
    with localcontext() as ctx:
        ctx.prec=36
        value=a/b-1
    return float(value), {'current_assets':str(a),'prior_assets':str(b),'fiscalperiods':[old['fiscalperiod'],new['fiscalperiod']], 'reportperiods':[str(old['reportperiod']),str(new['reportperiod'])], 'filing_dates':[str(old['date']),str(new['date'])], 'decimal_ratio':str(value), 'latest_input_available_at':str(max(r['available'] for r in pair))}


# Bind current read-only code to retained producer versions before considering reuse.
code_receipts=[]
for factor_id,spec in c.REGISTRY.items():
    old = json.loads((c.FRAMEWORK/spec['retained_manifest']).read_text())
    codes = old.get('code', {'sharadar_batch.py':old.get('code_sha256')})
    for name,expected in codes.items():
        actual=sha(c.FRAMEWORK/name)
        code_receipts.append(dict(factor_id=factor_id,path=str(c.FRAMEWORK/name),recorded=expected,current=actual,matches=expected==actual))
        check(f'producer_code_binding:{factor_id}:{name}',actual==expected)
    check(f'entry_binding:{factor_id}',sha(ENTRY)==old['source']['interface_sha256'])
    # Hash feature/score artifacts only, never any outcome-related artifact.
    for name in [Path(spec['retained_quality']).name,'scores.csv']:
        file=(c.FRAMEWORK/spec['retained_manifest']).parent/name
        check(f'retained_file_binding:{factor_id}:{name}',sha(file)==old['files'][name],path=str(file))

# Coverage and full cross-sectional rank verification; no full feature rebuild.
elig=pd.read_parquet(paths['eligibility'],columns=['permaticker','score_month','eligible'])
ekeys=elig.score_month.to_numpy(dtype='int64')*100000000+elig.permaticker.to_numpy(dtype='int64')
order=np.argsort(ekeys);ekeys=ekeys[order];eligible_flags=elig.eligible.to_numpy()[order]
del elig,order
coverage=[];reason_tables=[];example_views=[]
for factor_id,spec in c.REGISTRY.items():
    path=c.FRAMEWORK/spec['retained_quality']
    cols=['permaticker','score_month','security_id','eligible','raw_value','oriented_value','score','factor_input_reason','signal_available_at']
    cols += ['input_start_date','input_end_date'] if factor_id=='Mom12m' else ['date','date_prior','reportperiod','reportperiod_prior']
    q=pd.read_parquet(path,columns=cols)
    keys=q.score_month.to_numpy(dtype='int64')*100000000+q.permaticker.to_numpy(dtype='int64');s=np.argsort(keys)
    check(f'exact_v2_keys:{factor_id}',np.array_equal(keys[s],ekeys) and np.array_equal(q.eligible.to_numpy()[s],eligible_flags) and len(np.unique(keys))==len(keys),rows=len(q))
    check(f'native_identity:{factor_id}',q.security_id.eq('SHARADAR:'+q.permaticker.astype(str)).all())
    check(f'no_outcome_schema:{factor_id}',not any('label' in x.lower() or x.lower() in c.FORBIDDEN for x in pq.ParquetFile(path).schema.names))
    finite=np.isfinite(q.raw_value)
    check(f'validity_score_reason_agree:{factor_id}',(finite==q.score.notna()).all() and q.loc[finite,'factor_input_reason'].eq('').all() and q.loc[~finite,'factor_input_reason'].ne('').all() and q.loc[~q.eligible,'score'].isna().all())
    check(f'orientation_once_full:{factor_id}',np.allclose(q.loc[finite,'oriented_value'],q.loc[finite,'raw_value']*spec['direction'],rtol=0,atol=0))
    expected_clocks={int(m.replace('-','')):(pd.Timestamp(sessions.loc[sessions.session_date.eq(d),'close_at'].iloc[0])+pd.Timedelta(seconds=1)).isoformat() for m,d in month_ends.items()}
    check(f'score_clocks_full:{factor_id}',q.signal_available_at.eq(q.score_month.map(expected_clocks)).all())
    input_dates=q.input_end_date if factor_id=='Mom12m' else q.date
    unique_dates=pd.Series(input_dates.dropna().unique())
    readiness=dict((d,ref_available(d)) for d in unique_dates)
    latest=input_dates.map(readiness)
    if factor_id=='Mom12m':
        start={m:month_ends[str(pd.Period(str(m),freq='M')-12)] for m in q.score_month.unique()}
        end={m:month_ends[str(pd.Period(str(m),freq='M')-1)] for m in q.score_month.unique()}
        check('exact_month_end_window_full:Mom12m',q.input_start_date.eq(q.score_month.map(start)).all() and q.input_end_date.eq(q.score_month.map(end)).all())
    else:
        prior_ready={d:ref_available(d) for d in q.date_prior.dropna().unique()}
        latest=pd.concat([latest,q.date_prior.map(prior_ready)],axis=1).max(axis=1)
    check(f'input_available_by_score_full:{factor_id}',latest.loc[finite].notna().all() and (latest.loc[finite]<=pd.to_datetime(q.loc[finite,'signal_available_at'],utc=True)).all())
    rank_error=0.0
    for month,group in q.loc[finite].groupby('score_month'):
        values=group.raw_value.to_numpy()*spec['direction'];ordered=np.sort(values)
        # Independent counting formula, no pandas rank or production scoring call.
        expected=(np.searchsorted(ordered,values,'left')+1+np.searchsorted(ordered,values,'right'))/(2*len(values))
        rank_error=max(rank_error,float(np.max(np.abs(expected-group.score.to_numpy()))))
    check(f'independent_all_scores:{factor_id}',rank_error<1e-14,max_absolute_error=rank_error,score_rows=int(finite.sum()))
    for month,g in q.groupby('score_month'):
        input_present=(g.factor_input_reason.ne('missing_or_invalid_exact_endpoint') if factor_id=='Mom12m' else g.date.notna() & g.date_prior.notna()) & g.eligible
        coverage.append(dict(factor_id=factor_id,period_id=str(month),source_keys=len(g),eligible_keys=int(g.eligible.sum()),input_pair_observed=int(input_present.sum()),valid_raw=int(np.isfinite(g.raw_value).sum()),scored=int(g.score.notna().sum())))
    reasons=q.groupby(['score_month','eligible','factor_input_reason'],dropna=False).size().rename('security_months').reset_index();reasons['factor_id']=factor_id;reason_tables.append(reasons)
    # Real multi-name/multi-period numeric samples plus naturally missing windows.
    selection=q.loc[q.permaticker.isin(quote_ids)&q.score_month.isin([201001,201203,201803,201904,201905,201906,202002,202512])]
    missing=q.loc[q.eligible & q.raw_value.isna()].groupby('factor_input_reason',sort=False).head(2)
    selection=pd.concat([selection,missing]).drop_duplicates(['permaticker','score_month'])
    needed_ids=selection.permaticker.unique().tolist()
    price_sample=pd.read_parquet(paths['quotes'],filters=[('permaticker','in',needed_ids)]) if factor_id=='Mom12m' else None
    for row in selection.itertuples():
        clock=pd.Timestamp(row.signal_available_at)
        f=(price_sample if factor_id=='Mom12m' else annual)
        f=f.loc[f.permaticker.eq(row.permaticker)].copy()
        if f.empty:
            # No direct input is a real local exclusion, not a fabricated security.
            check(f'real_no_input:{factor_id}:{row.permaticker}:{row.score_month}',pd.isna(row.raw_value))
            continue
        ref,detail=(reference_mom(f,row.score_month,clock,exceptions) if factor_id=='Mom12m' else reference_assets(f,clock))
        result=c.calculate_one(factor_id,f,row.score_month,clock,sessions,notices=notices,overlay=overlay,exceptions=exceptions)
        ok=numeq(ref,row.raw_value) and numeq(ref,result['raw_value'])
        check(f'real_arithmetic:{factor_id}:{row.permaticker}:{row.score_month}',ok)
        samples.append(dict(kind='real_source',factor_id=factor_id,security_id=row.security_id,period_id=str(row.score_month),signal_available_at=str(clock),reference=detail,independent_raw=ref,retained_raw=None if pd.isna(row.raw_value) else float(row.raw_value),new_interface_raw=None if pd.isna(result['raw_value']) else float(result['raw_value']),retained_reason=row.factor_input_reason,new_reason=result['exclusion_reason'],passed=ok))
    del q,keys,s,price_sample;gc.collect()
    # Consumer-facing actual feature sample uses identical read-only interface for both types.
    view=c.bound_features(factor_id,[201905,201906,202002]);view=view.loc[view.eligible]
    valid=view.score.notna()
    check(f'export_timing:{factor_id}',view.loc[valid,'latest_input_available_at'].notna().all() and (view.loc[valid,'latest_input_available_at']<=pd.to_datetime(view.loc[valid,'signal_available_at'],utc=True)).all())
    example_views.append(view)

pd.DataFrame(coverage).to_csv(OUT/'coverage_by_month.csv',index=False)
pd.concat(reason_tables).to_csv(OUT/'coverage_reasons.csv',index=False)
example=pd.concat(example_views,ignore_index=True)
rescored=c.score_features(example)
check('both_types_share_score_interface',np.allclose(rescored.score,example.score,equal_nan=True))
example.to_parquet(OUT/'feature_interface_sample.parquet',index=False)
example.loc[example.score.notna(),['period_id','security_id','factor_id','definition_version','raw_value','oriented_value','score','signal_available_at','latest_input_available_at','snapshot_id']].to_csv(OUT/'score_interface_sample.csv',index=False)

# Explicit fault perturbations on real rows are program tests, never research observations.
aapl=annual.loc[annual.canonical_ticker.eq('AAPL')].copy()
aapl_q=quotes.loc[quotes.permaticker.eq(199059)].copy()
clock=pd.Timestamp('2020-02-28T21:00:01Z')
base=aapl.loc[pd.to_datetime(aapl.available_after_close_utc,utc=True).le(clock)].sort_values('reportperiod').tail(2).copy()
normal=c.calculate_one('AssetGrowth',base,'202002',clock,sessions,notices=notices.iloc[:0],overlay=overlay)
for name,mutate,expected in [
    ('zero_denominator',lambda f:f.assign(assets=[0,float(f.assets.iloc[1])]),'invalid_assets'),
    ('missing_fiscal_year',lambda f:f.iloc[1:].copy(),'nonconsecutive_annual_periods'),
    ('MRY_rejected',lambda f:f.assign(dimension='MRY'),'no_available_ARY'),
    ('future_filing_rejected',lambda f:f.assign(date='2021-03-01'),'no_available_ARY'),
    ('currency_mismatch',lambda f:f.assign(currency_metadata_at_snapshot=['USD','EUR']),'annual_period_or_currency_mismatch'),
    ('duplicate_vintage',lambda f:pd.concat([f,f.tail(1)],ignore_index=True),'ambiguous_available_annual_vintages'),
]:
    changed=mutate(base.copy())
    result=c.calculate_one('AssetGrowth',changed,'202002',clock,sessions,notices=notices.iloc[:0],overlay=overlay)
    check('fault:'+name,pd.isna(result['raw_value']) and result['exclusion_reason']==expected,kind='explicit_fault_perturbation',actual=result['exclusion_reason'],expected=expected)

# Future records and MR can coexist with valid ARY but cannot alter a known signal.
future=base.tail(1).copy();future['date']='2022-01-01';future['fiscalperiod']='2021-FY';future['reportperiod']='2021-12-31';future['assets']=1e20
mr=future.copy();mr['dimension']='MRY';mr['date']='2019-01-01'
for name,extra in [('future_append',future),('MR_append',mr)]:
    result=c.calculate_one('AssetGrowth',pd.concat([base,extra]),'202002',clock,sessions,notices=notices.iloc[:0],overlay=overlay)
    check('fault:'+name,numeq(result['raw_value'],normal['raw_value']),kind='explicit_fault_perturbation')

valid_dates=[month_ends[str(m)] for m in pd.period_range('2019-02','2020-01',freq='M')]
window=aapl_q.loc[aapl_q.date.astype(str).str[:10].isin(valid_dates)].copy().sort_values('date')
for name,changed in [('missing_middle_month',window.drop(window.index[5])),('zero_endpoint',window.assign(closeadj=[0]+window.closeadj.tolist()[1:])),('nan_middle_month',window.assign(closeadj=[float('nan') if i==5 else x for i,x in enumerate(window.closeadj)]))]:
    result=c.calculate_one('Mom12m',changed,'202002',clock,sessions,exceptions=exceptions)
    check('fault:'+name,pd.isna(result['raw_value']),kind='explicit_fault_perturbation',reason=result['exclusion_reason'])
for name,changed in [('duplicate_quote',pd.concat([window,window.head(1)])),('wrong_native_id',window.assign(security_id='SHARADAR:1')),('mixed_native_class',pd.concat([window,window.head(1).assign(permaticker=198508)])),('outcome_in_input',window.assign(forward_return=1))]:
    try:
        c.calculate_one('Mom12m',changed,'202002',clock,sessions)
        rejected=False
    except ValueError:
        rejected=True
    check('fault:'+name,rejected,kind='explicit_fault_perturbation')
# Corrected KHC input version is gated locally, price feature and later unrelated annual pairs survive.
khc=annual.loc[annual.permaticker.eq(165518)]
for date,expected,amount in [('2018-03-29T20:00:01Z','EXACT_PRIMARY_ORIGINAL',overlay['original_assets']),('2019-05-31T20:00:01Z','KNOWN_NONRELIANCE_HOLD',overlay['original_assets']),('2019-06-28T20:00:01Z','EXACT_PRIMARY_CORRECTION_AFTER_DELAY',overlay['corrected_assets'])]:
    clean=c.inputs.clean_facts(khc,sessions,paths['annual_assets'],date,notices,overlay)
    row=clean.loc[clean.reportperiod.eq(pd.Timestamp(overlay['reportperiod']))].iloc[0]
    check('real_KHC_version:'+date,row.version_rule==expected and row.assets==amount and (row.assets_ready==(expected!='KNOWN_NONRELIANCE_HOLD')),version_rule=row.version_rule,assets=float(row.assets),source_assets=float(row.assets_source),available_at=str(row.available_at))
# Separate from full-rank scan, controlled ties establish direction once for both factors.
for factor,direction in [('Mom12m',1),('AssetGrowth',-1)]:
    toy=pd.DataFrame(dict(period_id=['202002']*4,security_id=['SHARADAR:'+str(i) for i in range(1,5)],permaticker=[1,2,3,4],factor_id=factor,raw_value=[0.1,0.1,0.2,np.nan],eligible=True,source_representation='raw',signal_available_at='2020-02-28T21:00:01Z',latest_input_available_at='2020-02-03T21:00:00Z'))
    ranked=c.score_features(toy).sort_values('permaticker')
    expected=[0.5,0.5,1.0] if direction==1 else [5/6,5/6,1/3]
    check('fault:direction_once_average_ties:'+factor,np.allclose(ranked.score.iloc[:3],expected) and pd.isna(ranked.score.iloc[3]) and np.allclose(ranked.oriented_value.iloc[:3],np.array([.1,.1,.2])*direction),kind='explicit_fault_perturbation',scores=ranked.score.iloc[:3].tolist())
    toy['source_representation']='signed'
    try:
        c.score_features(toy); rejected=False
    except ValueError:
        rejected=True
    check('fault:signed_rejected:'+factor,rejected,kind='explicit_fault_perturbation')
    try:
        c.score_features(toy.drop(columns='eligible').assign(source_representation='raw')); rejected=False
    except ValueError:
        rejected=True
    check('fault:missing_eligibility:'+factor,rejected,kind='explicit_fault_perturbation')
    for name,changes in [('future_feature',dict(latest_input_available_at='2020-03-02T21:00:00Z')),('missing_input_clock',dict(latest_input_available_at=None)),('naive_signal',dict(signal_available_at='2020-02-28T21:00:01'))]:
        try:
            c.score_features(toy.assign(source_representation='raw',**changes));rejected=False
        except ValueError:
            rejected=True
        check('fault:'+name+':'+factor,rejected,kind='explicit_fault_perturbation')

# First session after a Friday can be a Tuesday (US holiday); no same-close availability.
check('calendar_weekend_holiday',str(ref_available('2018-02-16'))=='2018-02-20 21:00:00+00:00')

bindings=[]
source_manifest_paths=[ENTRY.parent/'manifest.json',ENTRY.parent.parent/'review_batch_v2/manifest.json',ENTRY.parent.parent/'review_batch_v1_manifest.json']
source_receipts={}
for manifest_path in source_manifest_paths:
    manifest=json.loads(manifest_path.read_text())
    for item in manifest.get('artifacts',[])+manifest.get('bindings',[]):
        source_receipts[item['path']]=item
for name in ['eligibility','quotes','annual_assets']:
    f=Path(paths[name]);pf=pq.ParquetFile(f)
    expected=source_receipts[str(f)]
    # These derived files are 3/6/73 MB; checking them does not touch GB raw packages.
    actual=sha(f)
    check('derived_input_binding:'+name,f.stat().st_size==expected['bytes'] and actual==expected['sha256'])
    bindings.append(dict(role=name,path=str(f),bytes=f.stat().st_size,parquet_rows=pf.metadata.num_rows,sha256=actual,binding='derived-only hash and existing source receipt; no raw daily/archive read'))
small=[ENTRY,*source_manifest_paths,c.FRAMEWORK/'framework.py',Path(paths['financial_reliability_notices']),Path(paths['KHC_asset_version_overlay']),Path(paths['rights_use_exceptions']),P/'研究数据/Sharadar研究适用性审查_2026-12-01/rights_support_v1/batch_interface.json',OUT.parent/'A_指标数据映射/first_batch_support.json',OUT.parent/'B_数据适配/cleaning_contract.json',OUT.parent/'B_数据适配/data_readiness.json',OUT.parent/'B_数据适配/adapter.py',OUT.parent/'C_程序规则/reuse_inventory.json',OUT.parent/'C_程序规则/pre_registration_draft.json',P/'中控/新中控接手_2026-12-01/A_指标映射中控验收.json',P/'中控/新中控接手_2026-12-01/B_数据适配中控验收.json']
failed=[x for x in checks if not x['passed']]
dump('independent_numeric_checks.json',dict(status='PASS' if not failed else 'ISSUES',checks=len(checks),passed=sum(x['passed'] for x in checks),failed=failed,details=checks,real_samples=samples,independence='Decimal price endpoint ratio / fiscal pair and bisect calendar reference; all cross-sectional scores use counting formula, not same function twice',not_run=['outcome construction','IC','group returns','backtest','blend','final historical effect review']))
dump('input_interface.json',dict(status='READ_ONLY_BINDING_CONTROLLER_FREEZE_PENDING',registry=str(OUT/'factor_specs.json'),module=str(OUT/'calculator.py'),functions=['calculate_one','score_features','bound_features'],key=['period_id','security_id','factor_id'],feature_columns=example.columns.tolist(),coverage=str(OUT/'coverage_by_month.csv'),per_key_reasons='bound_features(factor_id,periods): all source keys retained with eligibility/exclusion_reason; never infer missing row as zero',score_consumer='select eligible and finite score, preserve both factor namespaces; native ID, not ticker or PERMNO',retained=[dict(factor_id=k,quality=str(c.FRAMEWORK/v['retained_quality']),manifest=str(c.FRAMEWORK/v['retained_manifest'])) for k,v in c.REGISTRY.items()],source_bindings=bindings,small_file_bindings=[dict(path=str(f),sha256=sha(f)) for f in small],code_bindings=code_receipts,actions_override='rights_support_v1/actions_native_inputs_units_v2.parquet; bound as current action source, not numerically consumed by these two feature kernels; dependent rights use exceptions consumed',time='period_id is score month; signal_available_at is decision clock; latest_input_available_at is input readiness, input_cutoff_date is latest observation/filing, not score clock',complete_batch='192 score months; full v2 source denominator preserved in bound views; feature sample is explicitly three months only',forbidden_outcome_fields=sorted(c.FORBIDDEN)))
files={f.name:dict(bytes=f.stat().st_size,sha256=sha(f)) for f in OUT.iterdir() if f.is_file() and f.name!='manifest.json'}
dump('manifest.json',dict(status='PASS' if not failed else 'ISSUES',scope='D first two native features numeric correctness and reusable interface only',python=sys.version,executable=sys.executable,platform=platform.platform(),pandas=pd.__version__,command=f'.venv-qlib/bin/python -B "{OUT}/verify_delivery.py"',checks=len(checks),failed=len(failed),real_sample_count=len(samples),retained_not_newly_rebuilt=['455904 Mom12m scores','409504 AssetGrowth scores'],new_work='independent sampled arithmetic; exhaustive key/validity/orientation/rank checks; thin feature interface and timing projection',full_feature_rebuild=False,old_directories_written=False,outcomes_read_or_computed=False,freeze_owner='controller REF_REDACTED',files=files))
print(json.dumps(dict(status='PASS' if not failed else 'ISSUES',checks=len(checks),failed=failed,real_samples=len(samples)),ensure_ascii=False,default=str))
