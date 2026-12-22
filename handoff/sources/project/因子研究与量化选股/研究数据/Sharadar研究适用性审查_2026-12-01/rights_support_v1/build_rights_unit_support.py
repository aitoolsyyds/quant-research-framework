"""Bounded local unit evidence for seven verified entitlements;no wealth labels."""
import csv,json,hashlib
from pathlib import Path
from datetime import date,timedelta
from decimal import Decimal
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent
V1=ROOT.parent
SRC=V1.parent/'Sharadar全历史_2026-12-01'

def main():
    if (ROOT/'rights_units_v1.json').exists():raise FileExistsError('Frozen output exists')
    rights=json.loads((V1/'derived/primary_verified_terminal_rights_native_ids.json').read_text())
    target=pq.read_table(V1/'derived/representative_daily_prices.parquet').to_pylist()
    receiver={'XLNX':'AMD','CELG':'BMY','ALXN':'AZN'}
    dates={r['SEC_completed_event_date'] for r in rights if r['ticker'] in receiver}
    rc=pq.read_table(SRC/'clean/stocks.parquet',columns=['ticker','date','close','closeunadj','lastupdated'],filters=[('ticker','in',list(receiver.values())),('date','in',sorted(dates))]).to_pylist()
    meta={x['ticker']:x for x in csv.DictReader((V1/'derived/security_master_native.csv').open())}
    actions=pq.read_table(V1/'derived/actions_native_inputs.parquet').to_pylist()
    def future_splits(sym,day):
        return [x for x in actions if x['ticker']==sym and x['date']>day and x['action']=='split']
    results=[]
    results=[]
    for r in rights:
        ticker=r['ticker'];event=r['SEC_completed_event_date'];eligible=[x for x in target if x['ticker']==ticker and x['date'].isoformat()<event]
        anchor=max(eligible,key=lambda x:x['date'])
        ft=Decimal(str(anchor['closeunadj']))/Decimal(str(anchor['close']))
        assert ft>0
        right=r['consideration_right'];cash=right.get('cash_USD');ratio=right.get('stock_ratio');recv=receiver.get(ticker)
        recv_quote=next((x for x in rc if x['ticker']==recv and x['date']==event),None)
        fr=Decimal(recv_quote['closeunadj'])/Decimal(recv_quote['close']) if recv_quote else None
        row=dict(security_id=r['security_id'],ticker=ticker,economic_event_date=event,target_quote_date=anchor['date'].isoformat(),target_close=str(anchor['close']),target_closeunadj=str(anchor['closeunadj']),target_future_split_factor=str(ft),nominal_cash_USD_per_event_target_share=cash,cash_USD_per_snapshot_target_unit=str(Decimal(str(cash))/ft) if cash is not None else None,nominal_receiver_ratio=ratio,receiver_ticker=recv,receiver_quote=recv_quote,receiver_future_split_factor=str(fr) if fr is not None else None,receiver_snapshot_units_per_snapshot_target_unit=str(Decimal(str(ratio))*fr/ft) if ratio is not None and fr is not None else None,source_primary=r['historical_listing_and_event_source'],right_components=right,terminal_wealth_status='WAIT_FULL_RIGHTS_VALUATION_AND_HORIZON',cash_receipt_status='NOT_OBSERVED_NOT_REQUIRED_FOR_ECONOMIC_RIGHT_ONLY',limitations=['Factor derived from same-snapshot closeunadj/close;not independent action certification','Target anchor is last supplied quote strictly before SEC completion date;intraday effective time not inferred','Nominal holder exceptions,withholding,fractional shares,elections follow primary filing','Cash entitlement valuation/accrual timing and future successor marks require separate framework policy;not supplied labels'])
        if right.get('CVR'):row['terminal_wealth_status']='WAIT_CVR_COMPONENT_NOT_ZERO'
        if ticker=='ALXN':row['limitations'].append('Receiver quote is AZN ADS;do not substitute ordinary share election or infer ADS ratio from CIK')
        row['receiver_security_id']=meta[recv]['security_id'] if recv else None
        row['receiver_currency_snapshot']=meta[recv]['currency'] if recv else None
        row['receiver_category_snapshot_not_backfilled']=meta[recv]['category'] if recv else None
        row['vendor_nominal_components']=[x for x in actions if x['ticker']==ticker and x['action'] in ['acquisitioncash','acquisitionstock']]
        row['target_future_standard_split_events']=future_splits(ticker,anchor['date'].isoformat())
        row['receiver_future_standard_split_events']=future_splits(recv,event) if recv else []
        product=Decimal(1)
        for x in row['target_future_standard_split_events']:product*=Decimal(x['value'])
        assert product==ft,(ticker,product,ft)
        if recv:
            product=Decimal(1)
            for x in row['receiver_future_standard_split_events']:product*=Decimal(x['value'])
            assert product==fr,(ticker,recv,product,fr)
            lhs=Decimal(str(ratio))*Decimal(recv_quote['closeunadj'])/ft
            rhs=Decimal(row['receiver_snapshot_units_per_snapshot_target_unit'])*Decimal(recv_quote['close'])
            assert abs(lhs-rhs)<Decimal('0.00000001')
            row['same_date_nominal_vs_normalized_receiver_value_difference_USD']=str(lhs-rhs)
            row['receiver_overlapping_ADR_ratio_events_not_multiplied_again']=[x for x in actions if x['ticker']==recv and x['action']=='adrratiosplit' and x['date']>event]
        row['unit_check_status']='PASS_SAME_SOURCE_QUOTE_FACTOR_STANDARD_SPLIT_PRODUCT_AND_NOMINAL_COMPONENT_MAPPING_ONLY'
        results.append(row)
    (ROOT/'rights_units_v1.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n')
    # Actual BBBYQ holding horizons remain fixed even after original venue exit.
    sched=list(csv.DictReader((V1/'review_batch_v2/derived/monthly_schedule_inputs.csv').open()))
    bymonth={int(x['score_month']):x for x in sched};cancel=json.loads((V1/'derived/BBBYQ_primary_cancellation_right.json').read_text())
    px=[x for x in target if x['ticker']=='BBBYQ'];horizons=[]
    for month in [202301,202302,202303,202304]:
        for h in [1,3,6]:
            yy,mm=divmod(month,100);serial=yy*12+mm-1+h;endmonth=(serial//12)*100+serial%12+1
            entry=bymonth[month]['first_following_session'];exit=bymonth[endmonth]['first_following_session']
            entryrow=next((x for x in px if x['date'].isoformat()==entry),None);exitrow=next((x for x in px if x['date'].isoformat()==exit),None)
            cancelled=exit>=cancel['economic_event_date']
            status='ENTRY_QUOTE_MISSING' if entryrow is None else ('PRIMARY_ZERO_RIGHT_AFTER_CANCELLATION_SUBJECT_TO_OTHER_RIGHTS_REVIEW' if cancelled else ('EXIT_QUOTE_PRESENT_NOT_FULL_WEALTH_CERTIFICATION' if exitrow else 'OTC_INTERMEDIATE_EXIT_MARK_MISSING'))
            horizons.append(dict(security_id=cancel['security_id'],score_month=month,horizon_months=h,planned_entry_session=entry,planned_exit_session=exit,nasdaq_last_trade_date='2023-05-02',planned_exit_not_truncated_at_universe_exit=True,entry_quote_present=entryrow is not None,exit_quote_present=exitrow is not None,cancellation_effective=cancel['economic_event_date'],cancellation_effective_by_planned_exit=cancelled,data_support_status=status,missing_mark_imputed_zero=False,not_a_computed_return=True))
    with (ROOT/'BBBYQ_holding_horizon_support.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(horizons[0]));w.writeheader();w.writerows(horizons)
    print(json.dumps(dict(rights=len(results),receiver_event_quotes=len(rc),horizon_cases=len(horizons),unit_factors={r['ticker']:dict(target=r['target_future_split_factor'],receiver=r['receiver_future_split_factor']) for r in results}),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
