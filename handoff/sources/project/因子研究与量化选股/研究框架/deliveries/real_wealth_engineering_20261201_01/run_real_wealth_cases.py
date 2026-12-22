"""Real Apple quote/action arithmetic; no claim of formal Nasdaq or source-price acceptance."""
from datetime import datetime, timezone
from decimal import Decimal
import csv
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from event_wealth import replay_wealth, engineering_return_label
from readiness import ROOT, digest


def main():
    board=ROOT.parent
    f4=board/'研究数据/首对实验数据阻断补证_2026-11-30'
    action_path=f4/'derived/AAPL_official_action_history.csv'
    issuer_page=f4/'raw/AAPL_dividend_history.html'
    actions=list(csv.DictReader(action_path.open()))
    assert 'Dividend amounts not split adjusted.' in issuer_page.read_text()
    assert all(event['source_sha256']==digest(issuer_page) for event in actions)
    vendor_path=board/'核查/OSAP_High52_2026-11-30/AAPL_yahoo.json'
    vendor=json.loads(vendor_path.read_text())['chart']['result'][0]
    times=[datetime.fromtimestamp(t,timezone.utc).astimezone(ZoneInfo('America/New_York')).date().isoformat() for t in vendor['timestamp']]
    yahoo=dict(zip(times,vendor['indicators']['quote'][0]['open']))
    raw_path=board/'研究数据/纳斯达克免费数据获取_2026-11-30/raw/kibot/raw/AAPL.csv'
    kibot={datetime.strptime(r[0],'%m/%d/%Y').date().isoformat():r[1] for r in csv.reader(raw_path.open())}
    # Fixed real calendar intervals, not optimized by outcomes; each is a source arithmetic case only.
    cases=[{'id':'AAPL_202001_3m_cash','entry':'2020-01-02','exit':'2020-04-01','h':3},
           {'id':'AAPL_202006_3m_cash_split','entry':'2020-06-01','exit':'2020-09-01','h':3},
           {'id':'AAPL_202009_1m_no_action','entry':'2020-09-01','exit':'2020-10-01','h':1}]
    destination=ROOT/'research_labels/engineering_AAPL2020_source_cases_v2'
    if destination.exists():raise FileExistsError('immutable case output already exists')
    source_refs={str(p.resolve()):{'sha256':digest(p),'bytes':p.stat().st_size} for p in [action_path,issuer_page,vendor_path,raw_path]}
    security='CASE_ONLY:AAPL_COMMON_SOURCE_2020_NOT_LIFETIME_ID'
    policy={'policy_id':'engineering_AAPL2020_unit_share_nominal_claims_v1',
            'distribution':'uninvested_nominal_economic_claim','cash_settlement_assumed':False,
            'scope':'source arithmetic, not approved study policy or price/universe acceptance',
            'reinvestment':False,'costs_or_taxes_included':False,
            'event_date_semantics':'cash nominal right recognized at issuer payable date for continuous pre-announcement holding through payable; record date never substituted for ex-date; split at first split-adjusted trading date'}
    wealth_rows=[];labels=[];proof=[]
    for case in cases:
        events=[]
        for action in actions:
            if action['split_numerator']:
                day=action['first_split_adjusted_trade_date']
                if case['entry']<day<=case['exit']:
                    events.append({'event_id':'issuer_split_'+day,'security_id':security,'event_type':'split',
                                   'effective_date':day,'sequence':0,'new_shares_per_old':float(action['split_numerator'])/float(action['split_denominator']),
                                   'source_ref':str(issuer_page.resolve())+'#table-row-'+action['source_row_index']})
            elif action['cash_USD_per_held_share_nominal']:
                day=action['payable_date']
                if case['entry']<day<=case['exit']:
                    # Only these cases hold before announcement and continuously through reference/pay dates.
                    assert case['entry']<action['announcement_date']<=action['record_date']<=day<case['exit']
                    events.append({'event_id':'issuer_cash_'+day,'security_id':security,'event_type':'cash_distribution',
                                   'effective_date':day,'sequence':1,'cash_per_entitled_share':float(action['cash_USD_per_held_share_nominal']),
                                   'entitled_current_shares_per_initial_share':1.0,
                                   'entitlement_basis':'model holds one initial common share continuously before issuer announcement through reference and payable dates; this is not actual investor settlement',
                                   'source_ref':str(issuer_page.resolve())+'#table-row-'+action['source_row_index']})
        for vendor_name in ['Kibot_requested_raw','Yahoo_quote_split_scale_reexpressed']:
            def quote(day):
                if vendor_name=='Kibot_requested_raw':return float(kibot[day])
                # Explicit source-basis engineering transformation, not a declaration that every vendor bar is true nominal price.
                return float(yahoo[day])*(4 if day<'2020-08-31' else 1)
            entry=quote(case['entry']);exit=quote(case['exit'])
            basis={'vendor':vendor_name,'currency_convention':'USD',
                   'entry_open_quote':entry,'exit_open_quote':exit,
                   'opening_quote_vs_auction':'not independently settled; vendor differences retained',
                   'Yahoo_basis':'2020 pre-split open quote times official4; post-split quote times1; no full-price-truth certification',
                   'source_ref':str((raw_path if vendor_name=='Kibot_requested_raw' else vendor_path).resolve())}
            wealth=replay_wealth(security_id=security,entry_date=case['entry'],exit_date=case['exit'],
                                 entry_price=entry,exit_price=exit,events=events,quote_basis=basis,policy=policy)
            label=engineering_return_label(wealth,case_id=case['id']+'__'+vendor_name,horizon_months=case['h'])
            label['quote_vendor']=vendor_name
            # Independently encode the actual source-specific cash and split arithmetic using Decimal.
            split=Decimal('4') if case['id']=='AAPL_202006_3m_cash_split' else Decimal('1')
            cash=Decimal('0.77') if case['id']=='AAPL_202001_3m_cash' else Decimal('0.82') if split==4 else Decimal('0')
            expected=(split*Decimal(str(exit))+cash)/Decimal(str(entry))-1
            assert abs(Decimal(str(label['forward_return']))-expected)<Decimal('1e-12')
            assert abs(wealth['ending_quantity']-float(split))<1e-12
            assert abs(wealth['uninvested_economic_claim_value']-float(cash))<1e-12
            wealth_rows.append(dict(case_id=label['case_id'],**wealth));labels.append(label)
            proof.append({'case_id':label['case_id'],'decimal_expected_return':str(expected),
                          'computed_return':label['forward_return'],'absolute_difference':abs(float(expected)-label['forward_return']),
                          'event_count':len(events),'check':'PASS_source_arithmetic_only'})
    destination.mkdir(parents=True)
    (destination/'source_receipts.json').write_text(json.dumps(source_refs,ensure_ascii=False,indent=2)+'\n')
    (destination/'wealth_paths.json').write_text(json.dumps(wealth_rows,ensure_ascii=False,indent=2)+'\n')
    frame=pd.DataFrame(labels);frame.to_csv(destination/'engineering_labels.csv',index=False,float_format='%.17g')
    # Descriptive summaries only: no IC, group thresholds, HAC or adopted-universe inference.
    description=frame.groupby(['quote_vendor','horizon_months']).forward_return.agg(['count','mean','std','min','max']).reset_index()
    description.to_csv(destination/'descriptive_by_vendor_horizon.csv',index=False,float_format='%.17g')
    difference=frame.pivot(index=['entry_date','exit_date','horizon_months'],columns='quote_vendor',values='forward_return').reset_index()
    difference['Kibot_minus_Yahoo']=difference.Kibot_requested_raw-difference.Yahoo_quote_split_scale_reexpressed
    difference.to_csv(destination/'source_quote_differences.csv',index=False,float_format='%.17g')
    (destination/'independent_decimal_checks.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2)+'\n')
    files={p.name:digest(p) for p in destination.iterdir() if p.is_file()}
    manifest={'scope':'real source/actions engineering wealth -> labels -> descriptive summaries, not formal factor research',
              'driver_sha256':digest(Path(__file__)),'event_replay_sha256':digest(ROOT/'event_wealth.py'),
              'source_receipts':source_refs,'policy':policy,'files':files,'labels':len(labels),
              'supported_positive_events':['split','cash_distribution'],'unresolved_event_types':['cash_merger','stock_exchange','CVR','price_scale_unresolved'],'cash_quantity_unit':'eligible current shares per initial one share','distinct_underlying_cases':len(cases),'vendors_are_alternatives_not_independent_observations':True,
              'formal_factor_input_allowed':False,'formal_signal_time_known':False,'formal_Nasdaq_eligibility_accepted':False,
              'price_truth_or_auction_certified':False,'IC_or_group_or_HAC_run':False,
              'unresolved_limits':['exact source quote/auction convention and segment unit certification',
                                   'historical continuous qualification','actual factor input availability',
                                   'cash entitlement versus actual receipt; no reinvestment',
                                   'cases selected for source arithmetic, not representative research sample']}
    (destination/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
    print(frame[['case_id','entry_wealth','exit_wealth','forward_return']].to_string(index=False))
    print(destination.resolve())


if __name__=='__main__':main()
