"""Test two discrepancy explanations against original filings and other quarters. Never correct here."""
import csv
import io
from pathlib import Path
from decimal import Decimal
import sys
import zipfile

from center import M,V,guard,sha,check,read,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from evidence import acquisition,save_new
from form13_match import OUT as MATCH,verify_master
from form13_index import OUT as INDEX,ROOT,verify,binding,receipt
from form13_original import RECENT,RAW,case,parse
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓差异验证'/sha(SCRIPT)[:16]
DISCOVERY='2026-06-30'
TESTS={'VANGRD':'0002100119-26-001527','SGAMER':'0001313360-26-000003'}
LIMITS={'status':'INVESTIGATE','corrections':0,'eligible':False,
 'scope':'2026-06-30 发现的口径线索。其余季度为回溯检验，不推断供应商实际处理。历史季度按申报日选择单位。',
 'unit':'仅测试面值差额超界且数量吻合的记录。金额乘千后进入闭区间只作调查线索，不能确定何方正确。',
 'class':'仅测试同管理人同申报号的 02079K305 与 02079K107，均为 SH，后者在供应商无对应键。对价和数量同时吻合仍不能拼接证券。',
 'coverage':'比较依据为包内可比键。合报、修订、同键多报和标识疑点等仍须单独核对。'}

def check_source(ds):
    source=MATCH/ds/'逐键.parquet'
    rec=MATCH/ds/'比对.json'
    data=read(rec)
    cfg=MATCH/'规则与范围.json'
    package=read(cfg)['schedule'][ds]['package']
    check(data['policy']==sha(cfg) and data['source']==sha(INDEX/package/'原表回读.json') and
          data['day']==ds and sha(source)==data['stats']['sha256'],'input drift')
    return source,sha(rec)

def originals(db,online):
    src=acquisition()['tables']['holdings']
    target=Path(read(SNAP)['holdings']['path'])
    check(src['sha256']==sha(target),'vendor ZIP')
    cfg=binding()
    check(read(INDEX/'规则与范围.json')==cfg,'index')
    meta=receipt(ROOT/(RECENT+'.zip'),cfg['packages'][RECENT])
    verify(RECENT,sha(INDEX/'规则与范围.json'),meta['sha256'])
    for name,file in [('reports','报告'),('info','INFOTABLE')]:
        db.read_parquet(str(INDEX/RECENT/(file+'.parquet')),hive_partitioning=False).create_view(name)
    result={}
    source,link=check_source(DISCOVERY)
    db.read_parquet(str(source),hive_partitioning=False).create_view('examples')
    with zipfile.ZipFile(target) as z,z.open(z.namelist()[0]) as f:
        records=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
        check(next(records)==['ticker','investorid','securitytype','date','value','units'],'headers')
        vendor={}
        for ticker,person,kind,day,cash,qty in records:
            if day<DISCOVERY:
                break
            if day==DISCOVERY and person in TESTS and kind=='SHR':
                key=person,ticker
                check(key not in vendor,'duplicate')
                vendor[key]=(Decimal(cash)*1000000,Decimal(qty)*1000)
    for person,acc in TESTS.items():
        report=case(db,acc,'MATCH',online)
        facts,xml=parse((RAW/report['path']).read_bytes())
        check(db.execute('select investorid from managers where cik=?',[facts['cik']]).fetchall()==[(person,)],'manager')
        check(facts['period']==DISCOVERY.replace('-','') and facts['usd_factor']==1,'filing scope')
        symbols={'GOOGL':'02079K305','GOOG':'02079K107','NVDA':'67066G104'}
        values={}
        for ticker,secid in symbols.items():
            check(db.execute('select ticker from cusip_index where cusip=?',[secid]).fetchall()==[(ticker,)],'CUSIP')
            ((v,q,n),)=[(int(v),int(q),n) for (c,v,q,t,p),n in xml.items() if (c,t,p)==(secid,'SH','')]
            check(n==1,'instrument multiplicity')
            values[ticker]=(v,q)
        check((person,'GOOG') not in vendor,'unexpected second class key')
        comparison={}
        for ticker in ['NVDA','GOOGL']:
            raw_cash,raw_qty=values[ticker]
            v,u=vendor[person,ticker]
            observed=db.execute("""select sec_cash,sec_units,vendor_cash,vendor_units,diagnostic
                 from examples where accession_number=? and ticker=? and investorid=? and securitytype='SHR'""",
                 [acc,ticker,person]).fetchall()
            check(len(observed)==1 and observed[0][:4]==(raw_cash,raw_qty,v,u),'original to comparison')
            other_cash,other_qty=values['GOOG'] if ticker=='GOOGL' else (0,0)
            tests={str(scale):[int((raw_cash+other_cash)*scale-v),int(raw_qty+other_qty-u)] for scale in (1,1000)}
            check(abs(tests['1' if person=='VANGRD' else '1000'][0])<=50000 and
                  abs(tests['1'][1])<=50 and abs(tests['1000' if person=='VANGRD' else '1'][0])>50000,'controls')
            comparison[ticker]=dict(base=observed[0][4],delta_by_scale=tests)
        result[acc]=dict(filing=report,comparison=comparison)
    return dict(archive=src['sha256'],match=link,results=result)

def study(db,ds,policy):
    path,link=check_source(ds)
    final=OUT/(ds+'.json')
    if final.exists():
        old=read(final)
        check(old['source']==link and old['policy']==policy and old['day']==ds,'stale result')
        return old
    db.read_parquet(str(path),hive_partitioning=False).create_view('diag',replace=True)
    db.execute("""create or replace temp table scales as
      select accession_number,investorid,count(*) value_gaps,
       count(*) filter(abs(sec_cash*1000-vendor_cash)<=50000) possible_scale
      from diag where diagnostic='VALUE_OUTSIDE' group by 1,2""")
    # Require the second line to be a distinct share class. No other class or instrument is substituted.
    db.execute("""create or replace temp table classes as
      select a.accession_number,a.investorid,a.diagnostic,
       abs(a.sec_cash+b.sec_cash-a.vendor_cash)<=50000 and
       abs(a.sec_units+b.sec_units-a.vendor_units)<=50 as possible_group
      from diag a join diag b using(accession_number,investorid,family)
      where a.family='SH' and a.cusip='02079K305' and b.cusip='02079K107'
        and a.ticker='GOOGL' and b.ticker='GOOG' and a.securitytype='SHR' and b.securitytype is null
        and b.diagnostic='SEC_ONLY_KEY' and b.shared_lines=0 and b.class_count=1
        and a.diagnostic in ('BOTH_OUTSIDE','UNITS_OUTSIDE','VALUE_OUTSIDE')""")
    count,vs,us,both=db.sql("""select count(*),countif(diagnostic='VALUE_OUTSIDE'),
       countif(diagnostic='UNITS_OUTSIDE'),countif(diagnostic='BOTH_OUTSIDE') from diag where securitytype is not null""").fetchall()[0]
    managers,gaps,scaled,all_scaled=db.sql("""select count(*),coalesce(sum(value_gaps),0),coalesce(sum(possible_scale),0),
        countif(value_gaps=possible_scale) from scales""").fetchall()[0]
    groups,combined,unique,known=db.sql("""select count(*),count(*) filter(possible_group),
        count(distinct accession_number),count(possible_group) from classes""").fetchall()[0]
    check(vs==gaps and groups==unique==known and count==read(MATCH/ds/'比对.json')['stats']['vendor'],'reconcile')
    result=dict(policy=policy,source=link,day=ds,sample='discovery' if ds==DISCOVERY else 'historical',
        rows=count,value_only=vs,units_only=us,both=both,managers=managers,scale_compatible=scaled,
        scale_counterexamples=vs-scaled,all_scaled_managers=all_scaled,
        paired_classes=groups,combined_compatible=combined,class_counterexamples=groups-combined,
        class_test='OBSERVED' if groups else 'NO_APPLICABLE_PAIR',
        by_filing={k:[person,n,m] for k,person,n,m in db.sql('select * from scales order by 1').fetchall()},
        classes={k:[person,kind,match] for k,person,kind,match in db.sql('select * from classes order by 1').fetchall()})
    save_new(final,result)
    return result

def run(online=False):
    guard(OUT,3<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=read(MATCH/'规则与范围.json')
    with connect() as db:
        check(db.execute("""select count(*),count(*) filter(possible_group) from
           (select false possible_group where false)""").fetchall()==[(0,0)],'empty cohort regression')
        check(cfg['identity']==verify_master(db) and cfg['plan']==sha(PLAN),'scope')
        scope=save_new(OUT/'差异验证范围.json',dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),
             match=sha(MATCH/'规则与范围.json'),limits=LIMITS,examples=TESTS))
        cases=OUT/'差异原件.json'
        checks=originals(db,online)
        save_new(cases,dict(policy=scope,inputs=checks))
        for f in sorted(MATCH.glob('*/比对.json'),reverse=True):
            r=study(db,f.parent.name,scope)
            print(r['day'],r['scale_compatible'],r['value_only'],r['combined_compatible'],r['paired_classes'],flush=True)

if __name__=='__main__':
    with external_output_lock(M/'机构持仓取证.lock'):
        check(sys.argv[1:] in ([],['--fetch']),'command')
        run('--fetch' in sys.argv)
