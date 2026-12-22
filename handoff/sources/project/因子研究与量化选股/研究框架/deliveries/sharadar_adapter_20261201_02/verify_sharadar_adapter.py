"""Real AAPL source rows; engineering checks only, no factor evaluation."""
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from sharadar_adapter import UNIT_MODE, available_after, mom12m, asset_growth, split_adjusted_wealth, METADATA_ACTIONS

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT.parent/'研究数据/Sharadar全历史_2026-12-01'
OUT = ROOT/'sharadar_engineering_v2'


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    OUT.mkdir(exist_ok=False)
    # Predicate projection of one real class, not a duplicate whole-market QA sweep.
    prices = pq.read_table(SOURCE/'clean/stocks.parquet', filters=[('ticker', '=', 'AAPL'), ('date', '>=', '2018-01-01'), ('date', '<=', '2021-12-31')]).to_pandas()
    facts = pq.read_table(SOURCE/'clean/fundamentals.parquet', filters=[('ticker', '=', 'AAPL'), ('reportperiod', '>=', '2017-01-01'), ('reportperiod', '<=', '2021-12-31')]).to_pandas()
    actions = pq.read_table(SOURCE/'clean/actions.parquet', filters=[('ticker', '=', 'AAPL'), ('date', '>=', '2020-06-01'), ('date', '<=', '2020-09-01')]).to_pandas()
    tickers = pq.read_table(SOURCE/'clean/tickers.parquet', filters=[('ticker', '=', 'AAPL')]).to_pandas()
    metadata = tickers.loc[tickers.table.eq('fundamentals')]
    assert len(metadata) == 1
    facts['currency'] = metadata.currency.iloc[0]
    facts['issuer_key'] = metadata.permaticker.iloc[0]  # Same AAPL class, no inferred cross-class bridge.
    calpath = ROOT.parent/'研究数据/首对实验数据阻断补证_2026-11-30/derived/calendar_2018_2021_input.csv'
    sessions = pd.read_csv(calpath).rename(columns={'close':'close_at'})
    for name, frame in [('prices',prices), ('facts',facts), ('actions',actions), ('metadata',tickers)]:
        frame.to_csv(OUT/(name+'.csv'), index=False)
    checks = []
    def check(name, condition):
        assert condition, name
        checks.append({'check':name, 'status':'PASS'})
    clock = pd.Timestamp('2020-08-31T20:00:00Z')
    m = mom12m(prices, clock, '202008', sessions)
    check('actual 12 calendar endpoints yield 11-return Mom12m', m['status']=='computed_engineering' and len(m['input_dates'])==12)
    endpoints = prices.loc[prices.date.isin(m['input_dates'])].sort_values('date')
    expected = float(endpoints.closeadj.iloc[-1])/float(endpoints.closeadj.iloc[0])-1
    check('product matches direct real endpoint ratio', abs(m['raw_value']-expected)<1e-12)
    removed = prices.loc[~prices.date.eq(m['input_dates'][3])]
    check('removed real month-end quote is missing, never replaced by prior day', mom12m(removed,clock,'202008',sessions)['status']=='missing_or_unavailable_month_endpoint')
    stamp = available_after(pd.Series(['2020-08-31']),sessions).iloc[0]
    check('actual month-end bar cannot enter same-close information set', stamp>clock and '2020-08-31' not in m['input_dates'])
    a = asset_growth(facts,clock,sessions)
    check('real consecutive ARY pair computes with current/previous direction kept separate', a['status']=='computed_engineering' and a['direction']==-1)
    ary = facts.loc[facts.dimension.eq('ARY')].copy()
    dates = available_after(ary.date,sessions)
    future = ary.loc[dates.notna() & dates.gt(clock)]
    check('future filing records exist and cannot alter earlier factor', len(future)>0 and asset_growth(facts.loc[~facts.index.isin(future.index)],clock,sessions)['raw_value']==a['raw_value'])
    mr = facts.loc[facts.dimension.eq('MRY')]
    check('real revised MRY rows cannot substitute for ARY', not mr.empty and asset_growth(mr,clock,sessions)['status']=='no_available_ARY')
    duplicate = pd.concat([facts, facts.loc[facts.dimension.eq('ARY') & facts.date.isin(a['filing_dates'])].head(1)], ignore_index=True)
    check('real-row duplicate vintage is not silently selected', asset_growth(duplicate,clock,sessions)['status']=='ambiguous_available_annual_vintages')
    older = facts.loc[facts.dimension.eq('ARY') & facts.reportperiod.lt(min(a['reportperiods']))].head(1)
    check('unrelated old-year duplicate does not block selected pair', not older.empty and asset_growth(pd.concat([facts,older],ignore_index=True),clock,sessions)['raw_value']==a['raw_value'])
    entry = prices.loc[prices.date.eq('2020-06-01')].iloc[0].to_dict()
    exit = prices.loc[prices.date.eq('2020-09-01')].iloc[0].to_dict()
    snapshot_id = 'source_snapshot_pending_purpose_acceptance'
    stock_meta=tickers.loc[tickers.table.eq('stocks')].iloc[0]
    for quote in [entry,exit]:
        quote.update(security_id=str(stock_meta.permaticker),snapshot_id=snapshot_id,unit_mode=UNIT_MODE)
    actions['security_id']=str(stock_meta.permaticker)
    actions.attrs.update(snapshot_id=snapshot_id,unit_mode=UNIT_MODE)
    wealth = split_adjusted_wealth(entry,exit,actions,unit_mode=UNIT_MODE,snapshot_id='source_snapshot_pending_purpose_acceptance')
    direct = (float(exit['open'])+pd.to_numeric(actions.loc[actions.action.eq('dividend'),'value']).sum())/float(entry['open'])-1
    check('real split-plus-dividend interval uses consistent normalized units', wealth['status']=='computed_engineering' and abs(wealth['forward_return']-direct)<1e-12 and wealth['split_events_observed']>0)
    no_split = split_adjusted_wealth(entry,exit,actions.loc[~actions.action.eq('split')],unit_mode=UNIT_MODE,snapshot_id='source_snapshot_pending_purpose_acceptance')
    check('real split event does not multiply adjusted shares twice', no_split['forward_return']==wealth['forward_return'] and wealth['split_quantity_multiplier']==1)
    try:
        split_adjusted_wealth(entry,exit,actions,unit_mode='nominal_units',snapshot_id='x')
    except ValueError:
        mode_refused=True
    else:
        mode_refused=False
    check('nominal mode rejected by separate adjusted-unit adapter', mode_refused)
    bad_exit=dict(exit,snapshot_id='different_snapshot')
    try:
        split_adjusted_wealth(entry,bad_exit,actions,unit_mode=UNIT_MODE,snapshot_id=snapshot_id)
    except ValueError:
        refused=True
    else:
        refused=False
    check('real quote copy with wrong source snapshot refused',refused)
    check('metadata action family distinct from economic rights', {'namechangeto','relation','sicchangeto','tickerchangeto'}.issubset(METADATA_ACTIONS) and 'spinoff' not in METADATA_ACTIONS)
    bindings={}
    for name in ['stocks','fundamentals','actions','tickers']:
        audit=SOURCE/('clean/'+name+'.audit.json');info=json.loads(audit.read_text())
        bindings[name]={'audit_path':str(audit),'audit_sha256':digest(audit),'declared_parquet_sha256':info.get('parquet_sha256'),'full_hash_recomputed_here':False}
    result={'scope':'real_source_engineering_only','checks':checks,'Mom12m':m,'AssetGrowth':a,'wealth':wealth,
            'formal_research':False,'whole_Nasdaq_claim':False,'source_bindings':bindings,
            'calendar':{'path':str(calpath),'sha256':digest(calpath)},
            'method':{'path':str(ROOT.parent/'中控/Sharadar首对研究方法独立裁定_v1.json'),'sha256':digest(ROOT.parent/'中控/Sharadar首对研究方法独立裁定_v1.json')},
            'adapter_sha256':digest(ROOT/'sharadar_adapter.py'),'test_sha256':digest(Path(__file__)),
            'extracts':{p.name:digest(p) for p in OUT.glob('*.csv')},
            'unverified':['purpose batch acceptance','historical universe and class eligibility','AR vendor backfill/vintage truth','full terminal-event wealth','formal labels to evaluation']}
    (OUT/'RESULT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'checks':len(checks),'scope':result['scope'],'results':str(OUT/'RESULT.json')},ensure_ascii=False))


if __name__=='__main__':main()
