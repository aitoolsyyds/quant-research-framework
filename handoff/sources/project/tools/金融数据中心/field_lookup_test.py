"""Exercise the local B07 diagnostic reader without allowing research queries."""
from pathlib import Path
import sys
from collections import Counter
from center import M,guard,read,sha,V,check,external_output_lock
from governance import RULE,PLAN,WORK
from evidence import save_new
from normalize import connect,quote
from field_lookup import Review,load,registered
from field_state_check import OUT as REVIEW
from catalog import get_version,check_eligibility

SCRIPT=Path(__file__)
OUT=WORK/'字段状态查询试验'/sha(SCRIPT)[:16]

def rejected(call):
    try:call()
    except ValueError:return 1
    raise ValueError('unearned pass')
def run(online):
    guard(OUT,1<<30)
    h=sha(REVIEW/'字段及用途边界.json')
    audit=Review(None if online else h)
    cases={}
    purpose=['MOM12_1','GP_AT','ROC10','NATR14','RETURN_LABELS']
    def lookup(label,t,key,fields=None):
        obj=audit.resolve(t,key,fields)
        check(obj['status']=='AUDIT_ONLY' and obj['key']==key and not obj['eligible'] and
              not any(x['eligible'] for x in obj['fields'].values()) and obj['receipt']==h,'release')
        for p in [*obj['evidence'].values(),*obj['tasks'].values()]:
            check(sha(Path(p['path']))==p.get('digest',p.get('sha256')),'proof')
        cases[label]=dict(dataset=t,partition=obj['partition'],ordinal=obj['ordinal'],labels=obj['row_labels'],
            causes=sorted(obj['reasons']),fields=len(obj['fields']),tasks=len(obj['tasks']))
        return obj
    with connect() as db:
        db.execute('set threads=1')
        for t,meta in audit.inv.items():
            part=next(p for p in audit.cfg['parts'].values() if p['table']==t)
            original=db.execute("select * from read_parquet(?,hive_partitioning=false) limit 1",[part['path']]).fetchall()[0]
            check(len(original)==len(meta['fields']),'raw width')
            row=dict(zip(meta['fields'],original,strict=True))
            key={item:row[item] for item in meta['pk']}
            obj=lookup(t,t,key)
            check({c:v['raw'] for c,v in obj['fields'].items()}==row,'round trip '+t)
        pk=audit.inv['insiders']['pk']
        path=audit.cfg['parts']['insiders/year=2008']['path']
        samples={
          'no_trade':"securityadcode in ('D','N') and transactiondate='' and sharesownedbeforetransaction<>''",
          'no_balance':"securityadcode in ('D','N') and transactiondate='' and sharesownedbeforetransaction=''",
          'contradiction':"securityadcode in ('D','N') and transactiondate<>''",
          'after':"transactiondate>date and securityadcode not in ('D','N')",
          'price':"nullif(transactionpricepershare,'')::decimal(38,12)<0"}
        for label,condition in samples.items():
            row,=db.execute('select '+','.join(map(quote,pk))+' from read_parquet(?,hive_partitioning=false) where '+condition+' limit 1',[path]).fetchall()
            o=lookup(label,'insiders',dict(zip(pk,row,strict=True)))
            fields=o['fields']
            if label.startswith('no_'):
                check(fields['transactiondate']['display']=='C' and fields['transactiondate']['raw']=='' and
                    fields['sharesownedfollowingtransaction']['display']=='P' and o['row_display']=='P','C escaped')
            if label=='contradiction':check(fields['transactiondate']['labels']==['E','P'] and fields['ticker']['display']=='P','code')
            if label=='after':check('DATE_LATE' in fields['transactiondate']['reasons'],'time')
            if label=='price':check('NEGATIVE' in fields['transactionpricepershare']['reasons'],'price')
        for label,cond in [('zero',"s.volume::decimal(38,19)=0"),('legacy','b.legacy_screen and not b.decimal_screen')]:
            folder=Path(audit.cfg['inputs']['行情交叉范围']['path']).parent
            path=audit.cfg['parts']['stocks/year=2024']['path']
            cross=read(folder/'stocks-2024.json')
            check(sha(Path(cross['file']))==cross['sha256'],'quote')
            key,=db.execute('select ticker,date from read_parquet(?,hive_partitioning=false) s join read_parquet(?) b using(ticker,date) where '+cond+' limit 1',[path,cross['file']]).fetchall()
            o=lookup(label,'stocks',dict(zip(['ticker','date'],key,strict=True)),['volume','close'])
            check(('ZERO' if label=='zero' else 'FLOAT_ONLY') in o['reasons'],'quote check')
    key=dict(ticker='CNTM',dimension='ARQ',date='2024-12-16',reportperiod='2024-09-30')
    o=lookup('original','fundamentals',key,['equity','revenue'])
    check(o['fields']['equity']['display']=='E' and o['fields']['revenue']['display']=='P','field leak')
    rest=lookup('restated','fundamentals',dict(key,dimension='MRQ',date='2024-09-30'),['equity'])
    check(rest['fields']['equity']['display']=='P','restatement leak')
    amended=lookup('amended','fundamentals',dict(ticker='ASBP',dimension='MRT',date='2025-03-31',reportperiod='2025-03-31'),['equity'])
    check('AMENDED_equity' in amended['reasons'] and amended['fields']['equity']['display']=='P','amended')
    err=lookup('cost','fundamentals',dict(ticker='KRSL',dimension='MRQ',date='2002-12-31',reportperiod='2002-12-31'),['cor','revenue'])
    check(err['fields']['cor']['display']=='E' and err['fields']['revenue']['display']=='P','cost')
    missing=audit.resolve('fundamentals',dict(key,ticker='NO_SUCH_KEY_000'))
    check(missing['status']=='UNOBSERVED' and missing['expected'] is None and not missing['eligible'],'not found')
    faults=[lambda:audit.resolve('fundamentals',dict(key,ticker=23)),
       lambda:audit.resolve('fundamentals',{'ticker':'CNTM'}),lambda:audit.resolve('fundamentals',key,['not_a_column']),
       lambda:audit.resolve('fundamentals',key,['equity','equity']),lambda:audit.resolve('fundamentals',key,snapshot='OLD'),
       lambda:audit.resolve('fundamentals',dict(key,date='1900-01-01')),lambda:audit.resolve('unknown',key),
       lambda:Review('0'*64),lambda:load(REVIEW/'范围.json','f'*64)]
    mutations=sum(rejected(call) for call in faults)
    check(len(cases)==25 and mutations==9,'test scope')
    check(get_version()['status']=='UNPUBLISHED' and all(not check_eligibility(k)['eligible'] for k in purpose),'publication')
    if online:check(h==registered(),'registered')
    OUT.mkdir(parents=True,exist_ok=True)
    p=OUT/('登记后.json' if online else '登记前.json')
    payload=dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),reader=sha(SCRIPT.with_name('field_lookup.py')),
          receipt=h,registered=online,tests=cases,invalid_inputs=mutations,unobserved=1,
          usage_denied=purpose,eligible=False)
    if online:
        before=read(OUT/'登记前.json')
        check(before==dict(payload,registered=False),'reader regression')
    print(p,save_new(p,payload),len(cases),mutations)
if __name__=='__main__':
    with external_output_lock(M/'字段查询测试.lock'):run('--registered' in sys.argv)
