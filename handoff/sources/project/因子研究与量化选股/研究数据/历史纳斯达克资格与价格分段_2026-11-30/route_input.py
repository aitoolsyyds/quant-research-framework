"""Read-only consumer gate: no scores, imputation, price repair or factor experiment."""
import argparse,csv,gzip,json
from datetime import date
from pathlib import Path

ROOT=Path(__file__).resolve().parent

def route(ticker,day,target_class_key,purpose='close_price',mode='split'):
    date.fromisoformat(day)
    if purpose not in ['close_price','ohlc','price_volume','total_return']:raise ValueError('unknown purpose')
    if mode not in ['raw','split','full']:raise ValueError('unknown vendor mode')
    # A hard negative rule supported by issuer's actual first-trading statement.
    if target_class_key=='ENACT:1823529:common' and day<'2021-09-16':
        return dict(state='EXCLUDE',reason='Enact common had not commenced Nasdaq trading; ACT was reused by other securities.',source='Enact_2021_10K.html')
    if target_class_key.startswith('ADICET:') and day<'2020-09-16':
        return dict(state='EXCLUDE_FROM_POSTMERGER_CLASS',reason='Earlier public ticker was TORC or a different ACET issuer; explicit predecessor bridge required.',source='ACET_new_0001193125-20-249151.html')
    ss=json.loads((ROOT/'derived/price_segments.json').read_text())
    if any(s['ticker']==ticker and s['start_date']<=day<=s['end_date'] and s['class_episode_key'] is None for s in ss):
        return dict(state='WAIT_BOUNDARY_ISSUER_EPISODE',reason='Event date daily bar has no verified intraday issuer switch; lineage bridge is not a class episode.')
    ss=[s for s in ss if s['ticker']==ticker and s['start_date']<=day<=s['end_date'] and s['class_episode_key']==target_class_key]
    if not ss:return dict(state='WAIT',reason='No class-specific date segment established; do not join by ticker/CIK alone.')
    s=ss[0]
    if s['close_feature_status']=='EXCLUDE_FROM_NAMED_COMMON_CLASS':return dict(state='EXCLUDE',reason=s['limitation'])
    with gzip.open(ROOT/'derived/close_date_routes.csv.gz','rt') as f:
        r=next((r for r in csv.DictReader(f) if r['segment_id']==s['segment_id'] and r['date']==day and r['mode']==mode),None)
    if r is None:return dict(state='WAIT_NO_PRICE_ROW',reason='No actual vendor row for this class/date/mode; no forward fill.')
    if r['routing_state']!='CONDITIONAL_ENGINEERING_ONLY':
        return dict(state=r['routing_state'],reason=r['reason'],source_sha256=r['source_sha256'])
    if purpose=='ohlc':state=s['high_low_status']
    elif purpose=='price_volume':state=s['price_volume_status']
    elif purpose=='total_return' or mode=='full':state=s['total_return_status']
    else:state=s['close_feature_status']
    return dict(state=state,segment_id=s['segment_id'],source_ids=s['source_ids'],
                source_sha256=r['source_sha256'],close_numeric_valid=r['close_numeric_valid'],
                continuous_qualification_verified=False,limitation=s['limitation'],
                allowed_use='Data preparation only; formal factor calculations/tests require subsequent user authorization.')

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('ticker');p.add_argument('date');p.add_argument('class_key')
    p.add_argument('--purpose',default='close_price');p.add_argument('--mode',default='split');a=p.parse_args()
    print(json.dumps(route(a.ticker,a.date,a.class_key,a.purpose,a.mode),ensure_ascii=False,indent=2))
