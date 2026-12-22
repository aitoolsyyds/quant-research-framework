"""Recheck price and amount diagnostics with raw quarter-end quotes and exact decimals."""
from collections import Counter
import csv,hashlib
from decimal import Decimal
from pathlib import Path
from zipfile import ZipFile
from center import M,read,sha,guard,check,V,external_output_lock
from governance import RULE,PLAN,SNAP,WORK
from evidence import acquisition,save_new
from normalize import connect
from form13_value_basis import OUT as VALUE,KB,kb,source,POLICY as BASE,COMMON,RAW,QUARTER
from form13_quarter_axes import base,KEYS,DAY,REVIEW

SCRIPT=Path(__file__)
OUT=WORK/'持仓金额原始行情复算'/sha(SCRIPT)[:16]/VALUE.parent.name
REPORT=VALUE/'普通股/对照.json'
POLICY=dict(BASE,目标='从两个报价源原文件独立重放全部普通股单位诊断，保留无法以千美元整额四舍五入解释的反例。',
 容差='以十进制和每行半单位检验。恰好半单位、极小金额、与负值分别处理。截断只作反例分析。',
 输入='Sharadar 原始行情 ZIP、Kibot 未调整原始文件与回执、原件数量和金额校验层。')
def prices():
    snapshot=read(SNAP)
    zipfile=Path(snapshot['stocks']['path'])
    check(sha(zipfile)==acquisition()['tables']['stocks']['sha256'],'行情原件')
    quotes={}
    with ZipFile(zipfile) as z,z.open('stocks.csv') as rows:
        check(rows.readline().decode().strip().split(',')==snapshot['stocks']['fields'],'表头')
        for line in rows:
            if b',2026-09-30,' not in line:continue
            fields=next(csv.reader([line.decode()]))
            if fields[1]!=DAY:continue
            check(len(fields)==10 and fields[0] not in quotes,'当日证券')
            quotes[fields[0]]=Decimal(fields[8])
    second={};n=0
    refs=read(KB/'规则与范围.json')['sources']['raw']
    for ticker,meta in refs.items():
        data=(kb.BRANCH/'raw/kibot/raw'/(ticker+'.csv')).read_bytes()
        check(hashlib.sha256(data).hexdigest()==meta['sha256'],'Kibot 原件')
        lines=data.splitlines()
        check(len(lines)==meta['rows'],'日线行数')
        n+=len(lines)
        for j,line in enumerate(lines,1):
            if not (line.startswith(b'09/30/2026,') or line.startswith(b'9/30/2026,')):continue
            opening,high,low,close,vol=map(Decimal,line.decode().split(',')[1:])
            check(ticker not in second and 0<low<=min(opening,close)<=max(opening,close)<=high
                and vol>0 and vol==vol.to_integral_value(),'独立参照')
            second[ticker]=(j,close)
    check(len(quotes)==6340 and len(second)==3716,'参照范围')
    return quotes,second,dict(primary=len(quotes),files=len(refs),rows=n,secondary=len(second))
def tests(px,units,amount,lines):
    if px is None:return (None,None)
    v=px*units
    margin=Decimal(lines)/2
    return (abs(v-amount)<=margin,abs(v/1000-amount)<=margin)
def run():
    guard(OUT,6<<30)
    check(tests(Decimal('1.5'),1,1,1)==(True,False) and tests(Decimal('1500'),1,1,1)==(False,True)
          and tests(Decimal('1500.001'),1,1,1)==(False,False) and tests(Decimal('1'),1,1,2)==(True,True)
          and tests(None,1,1,1)==(None,None),'边界')
    cfg=source()
    check(sha(REPORT)=='7e1fbfc0c20a943f74e8d3d738907d179e2d1b9514e37d561311747eae47f9ea'
         and read(VALUE/'条件.json')==cfg and read(REPORT)['binding']==sha(VALUE/'条件.json')
         and all(sha(REPORT.parent/n)==h for n,h in read(REPORT)['files'].items()),'原版诊断')
    first,second,proof=prices()
    print(proof,flush=True)
    labels={line[:9] for line in (RAW/(QUARTER+'.txt')).read_text().splitlines()
            if line[67:70]!='*D*' and line[40:67].strip() in COMMON}
    people={r['vendor']['id']:r for r in read(REVIEW/'管理人.json').values()}
    with connect() as db:
        db.read_parquet(list(cfg['files']['tickers']),hive_partitioning=False).create_view('master')
        db.read_parquet(list(base()['paths']['holdings']),hive_partitioning=False).create_view('holds')
        db.read_parquet(str(KEYS)).create_view('evidence')
        db.read_parquet(str(REPORT.parent/'review.parquet')).create_view('alerts')
        db.read_parquet(str(REPORT.parent/'documents.parquet')).create_view('filings')
        q=db.execute
        stocks={x[0] for x in q("""select ticker from master where "table"='stocks' and contains(category,'Common Stock')""").fetchall()}
        compare={(r[0],r[1]):r[2:] for r in q('select * from alerts').fetchall()}
        docs={x[0]:Counter() for x in q('select accession_number from filings').fetchall()}
        ledger=Counter();price=Counter();exc=Counter();limits=Counter();impact=Counter()
        cursor=q("""select investorid,ticker,accession_number,cusip,method,cast(value as decimal(21,1)),
                cast(units as decimal(21,1)),cash_delta,unit_delta,n_lines,n_shared,classes
                from evidence join holds using(investorid,ticker,securitytype)
                where securitytype='SHR' and date=?""",[DAY])
        while chunk:=cursor.fetchmany(32768):
            for i,t,a,c,method,v,u,dv,du,n,h,classes in chunk:
                px=first.get(t)
                ordinal,other=second.get(t,(None,None))
                match='NO_SHARADAR' if px is None else 'NO_KIBOT' if other is None else 'SAME' if px==other else 'DIFFERENT'
                price[match]+=1
                if not a:
                    ledger['NO_POSITION']+=1
                    continue
                qty=int(u*1000)+du
                amount=int(v*1000000)+dv
                dollar,thousands=tests(px,qty,amount,n)
                reason='NONPOSITIVE' if min(qty,amount)<=0 else 'NO_PRICE' if px is None else {
                       (True,True):'BOTH',(True,False):'DOLLAR_ONLY',(False,True):'THOUSANDS_ONLY',(False,False):'NEITHER'}[dollar,thousands]
                ledger[reason]+=1
                if abs(dv)<=50000 and abs(du)<=50:continue
                k1,k2=tests(other,qty,amount,n)
                ident=t in stocks and c in labels
                tight=bool(match=='SAME' and ident and h==0 and classes==1 and not people[i]['risks']
                       and method=='DIRECT' and min(qty,amount)>0 and abs(du)<=50)
                scaled=abs(int(v*1000000)-1000*amount)<=50000+500*n and abs(du)<=50 and abs(dv)>50000
                check(compare.pop((i,t))==(a,c,match,ordinal,ident,tight,scaled,reason,dollar,thousands,k1,k2),'试验差异 '+i+' '+t)
                exc[reason]+=1
                row=docs[a]
                row['n']+=1;row['price_thousands']+=reason=='THOUSANDS_ONLY';row['price_dollars']+=reason=='DOLLAR_ONLY'
                row['scaled']+=scaled;row['tight']+=tight;row['tight_scaled']+=tight and scaled and reason=='THOUSANDS_ONLY'
                if tight:
                    impact[a]+=1
                    if reason=='NEITHER':
                        gap=px*qty/1000-amount
                        limits['multi_line' if n>1 else 'floor_compatible' if 0<gap<1 else
                            'ceil_compatible' if -1<gap<0 else 'other']+=1
        report=read(REPORT)['stats']
        check(not compare and price==report['price'] and ledger==report['explanation'] and exc==report['anomalies'],'全表')
        for a,*vals in q('select * from filings').fetchall():
            expected=docs.pop(a)
            check(vals==[expected[k] for k in ('n','price_thousands','price_dollars','scaled','tight','tight_scaled')],'申报差异')
        check(not docs,'申报范围')
    f=OUT/'价格重放.json'
    OUT.mkdir(parents=True,exist_ok=True)
    stats=dict(raw=proof,quarter=sum(price.values()),disputed=sum(exc.values()),tested=sum(impact.values()),
       filings=len(impact),untied=dict(limits),corrected=0)
    print(f,save_new(f,dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,
       source=sha(REPORT),stats=stats,eligible=False)),stats)
if __name__=='__main__':
    with external_output_lock(M/'原始行情与持仓重放.lock'):run()
