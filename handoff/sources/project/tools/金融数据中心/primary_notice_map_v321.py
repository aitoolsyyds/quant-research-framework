"""Index endpoint exceptions, separating disclosures, timing and execution evidence."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from tempfile import TemporaryDirectory
import csv
from event_primary_v321 import BASE,QUEUE,PROOF,EVENTS,RAW,LINKS,verify_doc,connect
from prior_listing_v321 import PROOF as PRIOR
from verify_listing_hold_v321 import AUDIT
from listing_hold_v321 import REPORT as UPDATE
from terminal_clauses_v32 import REPORT as CLAUSE,compact,clean
from settlement_index_check import review_xml
from comparison_scope_v321 import CAL
from trial_v32 import bind,task_check,record,csvfile
from center import Path,M,external_output_lock,guard,sha,check,read,write
CODE=Path(__file__).resolve()
OUT=BASE/('公告逐窗-'+sha(CODE)[:12])
REPORT=OUT/'复核.json'
CASES={
 'SPRT':('2021-09-14','公司确认盘后暂停','was suspended after the close of trading on nasdaq on september 14, 2021'),
 'NEOS':('2021-03-22','公司确认开盘暂停','as of open of business on march 22, 2021, trading of the shares of company common stock on nasdaq was suspended'),
 'HDP':('2019-01-03','公司确认开盘前停牌','was halted before the opening of trading on january 3, 2019'),
 'MMDM':('2019-09-11','公司确认原证券开盘前暂停，分券待核','prior to the opening of trading on the nasdaq stock market on september 11, 2019, each of the mmac securities was suspended from trading'),
 'RDBX':('2022-08-11','公司确认交割日开盘前暂停，须核成交场所','introduction on august 11, 2022, redbox entertainment inc.', 'completed its previously announced mergers','was suspended prior to the opening of nasdaq on the closing date'),
 'PRKR':('2018-08-17','计划开盘暂停','will be suspended effective at the open of business on august 17, 2018'),
 'VPCO':('2016-02-17','计划开盘暂停','will be suspended from the nasdaq capital market at the open of business on wednesday, february 17, 2016'),
 'FREDQ':('2019-09-18','有条件，需核上诉结果','unless the company requests an appeal of this determination, trading of the securities will be suspended at the opening of business on september 18, 2019')}
def run(db,tmp):
    task_check()
    pins={}
    for p,h in [(PROOF,'a26581378b8103b27f5a5f21e8a9d593619095153ef149d7f26dd981ddb2c161'),
            (QUEUE,read(PROOF)['plan']),(PRIOR,'49ef238ca08d459c5203569b8cba563d1d12fea985bf9f05d8ec892b1a3c87b9'),
            (EVENTS,read(QUEUE)['pins'][str(EVENTS)]),(LINKS,read(QUEUE)['pins'][str(LINKS)]),
            (CLAUSE,'cc7e2ced78ede653212fc8820730062606dce3bf4ccea52895e1b030f3f98227'),
            (AUDIT,'2f50b6788c9b72336c5646ab8ceab6e4dd87fc031690a5bdd076ae7a1980fcfc'),
            (UPDATE,read(AUDIT)['pins'][str(UPDATE)]),(CAL,read(UPDATE)['pins'][str(CAL)])]:bind(p,h,pins)
    def file(meta,n):return bind(meta.parent/n,read(meta)['files'][n],pins)
    gaps=file(EVENTS,'逐窗事件.csv')
    with open(gaps,encoding='utf-8-sig') as f:
        rows=[r for r in csv.DictReader(f) if any(r[k] and int(r[k])<=20 for k in ('r1','r2','r3'))]
    db.execute("set timezone='UTC'")
    q=db.execute
    new=file(UPDATE,'受影响观察.parquet')
    check(not q("""select signal_day from read_parquet(?) where horizon=1 and least(rise,fall)<=20
        and (entry_key is distinct from 'ONE_KEY' or exit_key is distinct from 'ONE_KEY')""",[new]).fetchall(),'replacements')
    cal={(k,d):(c,e,x) for k,d,c,e,x in q("""select freq,signal_day::varchar,cutoff,entry,endpoint
        from read_parquet(?) where horizon=1 and reason='IN_PERIOD' and not opened""",[file(CAL,'观察起止时间.parquet')]).fetchall()}
    scope=read(QUEUE)['scope']
    ids={v['sid']:v['cik'] for v in scope.values()}
    forms=defaultdict(set)
    query=q('select * from read_parquet(?)',[file(LINKS,'交易所原件.parquet')])
    names=[v[0] for v in query.description]
    for vals in query.fetchall():
        r=dict(zip(names,vals))
        if ids.get(r['sid'])==r['issuer_cik'] and r['registry_ok']:
            review_xml(r)
            forms[r['sid']].add(r['accession']+' '+str(r['title_kind']))
    legs=defaultdict(set)
    for sid,acc,leg in q('select distinct sid,acc,leg from read_parquet(?) where leg is not null',[file(CLAUSE,'原件条款定位.parquet')]).fetchall():
        if sid in ids:legs[sid,acc].add(leg)
    files=read(PROOF)['files']
    docs=defaultdict(list)
    matches={}
    detail=[['代码','永久编号','CIK','申报编号','SEC接收UTC','申报事项','条款线索非结算','核实时点说明','原件','SHA256']]
    for r in read(QUEUE)['filings']:
        s,i,rel,a=r['ticker'],r['sid'],r['path'],r['acc']
        check(scope[s]['sid']==i and ids[i]==r['cik'] and files[rel]==verify_doc(rel),'receipt')
        txt=compact(clean((RAW/rel).read_text(encoding='utf-8',errors='replace'))).lower()
        note=''
        if s in CASES and all(p in txt for p in CASES[s][2:]):
            check(s not in matches,'ambiguous')
            matches[s]=a
            note=' '.join(CASES[s][:2])
        docs[i].append((datetime.fromisoformat(r['accepted'].replace('Z','+00:00')),a))
        detail.append([s,i,ids[i],a,r['accepted'],r['items'],'|'.join(sorted(legs[i,a])),note,'https://www.sec.gov/Archives/edgar/data/'+rel,files[rel]['sha256']])
    check(set(matches)==set(CASES) and len(docs)==103 and len(detail)==129,(matches,len(docs)))
    result=[['口径','信号日','代码','永久编号','CIK','截止UTC','拟入场UTC','拟终点UTC','起点键','终点键','事件线索','截止前SEC接收','截止后至入场前SEC接收','入场及以后SEC接收','交易所申报线索非生效日','定位申报','暂停日期线索','原件含义','与观察期关系','核验重点','实际执行与结算']]
    prior=read(PRIOR)['forms']
    for v in prior.values():check(all(v[k]==h for k,h in verify_doc(v['rel']).items()),'prior')
    for r in rows:
        s,i=r['ticker_hint'],int(r['sid'])
        check(scope[s]['sid']==i and scope[s]['day']==r['first_event'],'join')
        c,e,x=cal['short' if r['ver']=='日线' else 'long',r['signal_day']]
        t,u=r['t1'],r['t2']
        check(str(e.date())==t and str(x.date())==u and c<e<x,'clock')
        bins=[[],[],[]]
        for time,acc in sorted(docs[i]):bins[0 if time<c else 1 if time<e else 2].append(acc)
        date,note,relation,action='','','未定位','核停复牌、证券延续与结算'
        if s=='INOW':
            note='挂牌冲突，原始行留存'
            action='已隔离，见前序挂牌原始证据'
        elif s in matches:
            date,note=CASES[s][:2]
            after=s=='SPRT'
            relation='拟入场前或开盘' if date<t or (date==t and not after) else '持有期或终点开盘' if date<u or (date==u and not after) else '终点后'
            if relation=='拟入场前或开盘' and r['k1']=='ONE_KEY':action='优先核实交易场所及开盘可成交性'
            elif relation=='持有期或终点开盘':action='核对股类、现金或换股、支付时间'
            elif relation=='终点后':action='该日期不能解释此前缺行'
        result.append([r['ver'],r['signal_day'],s,i,ids[i],*[z.isoformat() for z in (c,e,x)],r['k1'],r['k2'],r['types'],*['|'.join(v) for v in bins],'|'.join(sorted(forms[i])),matches.get(s,''),date,note,relation,action,'未放行'])
    csvfile(tmp/'逐窗核实.csv',result)
    csvfile(tmp/'申报索引.csv',detail)
    a=q("""select count(*),count(distinct 永久编号),count(distinct (永久编号,信号日)),count(*) filter(where 定位申报 is not null),
         count(*) filter(where 截止前SEC接收 is not null),count(*) filter(where 交易所申报线索非生效日 is not null)
         from read_csv_auto(?,all_varchar=true) where 代码!='INOW'""",[str(tmp/'逐窗核实.csv')]).fetchall()[0]
    check(a[:3]==(140,103,132) and len(result)==142,'scope')
    expected={(r['ver'],r['signal_day'],int(r['sid']),t) for r in rows for _,t in docs[int(r['sid'])]}
    back=q("""select 口径,信号日,永久编号::bigint,unnest(string_split(concat_ws('|',截止前SEC接收,截止后至入场前SEC接收,入场及以后SEC接收),'|'))
        from read_csv_auto(?,all_varchar=true) where 代码!='INOW'""",[str(tmp/'逐窗核实.csv')]).fetchall()
    check(len(back)==len(expected) and set(back)==expected,'round trip')
    return dict(pins=pins,code=sha(CODE),files={f.name:sha(f) for f in tmp.iterdir()},active_rows=a[0],issuers=a[1],issuer_days=a[2],timed=a[3],sec_before=a[4],exchange_refs=a[5],forms=len(files),priority=sorted({r[2] for r in result[1:] if r[-2].startswith('优先')}),scope='主期限前20端点缺口。两套长线有交叠。未证供应商送达、实际成交、结算或复牌。保留已隔离 INOW 原行。',formal=False,returns_read=False,labels_released=0)
if __name__=='__main__':
    guard(OUT,3<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=BASE) as td:
        tmp=Path(td)
        data=run(db,tmp)
        write(tmp/REPORT.name,data)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==data and all(sha(OUT/n)==h for n,h in data['files'].items()),'readback')
        record('04',REPORT)
        print(OUT,sha(REPORT),{k:v for k,v in data.items() if k not in ('files','pins')})
