"""Offline audit of report availability. Group retrieval work by source, never by stock-month."""
import re
from collections import Counter,defaultdict
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock,Path
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from research_gp_links import DATA,REPORT as LINKS,POLICY as BASE,VERSION,inputs
from window_exceptions import RAW
from review_amounts import clean
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
FOLDER=OUT/'优先核验'
REPORT=FOLDER/'按原行汇总.json'
POLICY=dict(BASE,目标='独立回查所有观察与原行，按原行聚合待核工作，先处理已出值的时间倒挂。',
 输入='原行号、SEC候选、截止点、观察键与历史分支、早期8-K和附表、后期10-Q时间证明。',
 输出='不重复的原行核查队列、分支回查计数、已知晚到对应的原始公开金额证据。原始证据不变时复用。',
 判断规则='逐项复查接收时间、冲突、修订、联合主体、表单与版本。按最早受限日期定位时间例外。分类优先次序为迟到、无对应、版本或主体、常规批量。没有证据的时点不补填。',
 独立验收='用Python从候选与原序号重建各分支风险，核对DuckDB按用途投影和反向引用。提取原件两张表的第一列，核对币种、单位、会计恒等及对应报告期。')
def original(p,h,pins):
    side=Path(str(p)+'.json')
    r=read(side)
    check(sha(p)==r['sha256']==h and r['url']=='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(RAW)),'SEC原件')
    pins[str(p)]=h;pins[str(side)]=sha(side)
    return clean(p.read_bytes().decode('utf8','replace'))
def early(db,pins,late):
    root=RAW/'1075531/000107553115000033'
    page=original(root/'0001075531-15-000033-index.htm','a8931778ef6911cfbad9e279cfe66c7744f8dec99e9d9d98693058c1a5a0b5b4',pins)
    body=original(root/'ex99133115.htm','e100fb29471df55d512472f72c367aef8b83f5b592d5d68f303b85490ef7fa9c',pins)
    check(all(x in page for x in ['CIK : 0001075531','0001075531-15-000033','Item 2.02','ex99133115.htm EX-99.1']),'SEC索引')
    t=re.search(r'Filing Date 2015-05-07 Accepted ([0-9 :-]+) Documents',page).group(1)
    instant=datetime.fromisoformat(t).replace(tzinfo=ZoneInfo('America/New_York')).astimezone(timezone.utc)
    check('NASDAQ: PCLN' in body and 'May 7, 2015' in body,'历史代码')
    bs,op,cf=[body.index('UNAUDITED CONSOLIDATED '+x) for x in ('BALANCE SHEETS','STATEMENTS OF OPERATIONS','STATEMENTS OF CASH FLOWS')]
    check(bs<op<cf and '(In thousands, except share and per share data) March 31, 2015' in body[bs:op]
          and '(In thousands, except per share data) Three Months Ended March 31, 2015' in body[op:cf],'单位和期间')
    def amount(section,key):
        n=re.findall(key+r' (?:\$ )?([0-9,]+) ',section)
        check(len(n)==1,'金额唯一')
        return int(n[0].replace(',',''))*1000
    values=[amount(body[op:cf],k) for k in ['Total revenues','Cost of revenues','Gross profit']]+[amount(body[bs:op],'Total assets')]
    check(values[0]-values[1]==values[2],'毛利')
    db.read_parquet(inputs()[1]).create_view('facts')
    check(db.execute("""select revenue::bigint,cor::bigint,gp::bigint,assets::bigint from facts where ordinal=3166491
        and security_id='SHARADAR:196456' and currency='USD' and reportperiod='2015-03-31' and dimension='ARQ'""").fetchall()==[tuple(values)],'输入差异')
    check(len(late)==6 and all(x[0]=='SHARADAR:196456' and x[3]==3166491 and x[4]=='0001075531-15-000074'
        and instant<datetime.fromisoformat(x[5])<datetime.fromisoformat(x[6]) for x in late),'其他异常待核')
    return dict(accession='0001075531-15-000033',exhibit='99.1',accepted=instant.isoformat(),prior_ticker='PCLN',ticker='BKNG',
        period='2015-03-31',usd=dict(zip(['revenue','cor','gp','assets'],values)),late=late,
        limits='该8-K附表与四项金额一致。不能用它覆盖10-Q原时间，或推断供应商交付时点及全部依赖可用。')
def replay(db,expected_late):
    evidence=defaultdict(list)
    for idx,acc,received,dispute,amend,n,versions,dim,form in db.execute('select idx,accession,received_from,clock_conflict,amended,subjects,multiple_versions,dimension,form from ev').fetchall():
        invalid=bool(acc and form not in (('10-K','20-F','40-F','10-KT') if dim=='ARY' else ('10-Q','10-QT')))
        evidence[idx].append((acc,received,dispute,amend,(n or 0)>1,versions,invalid))
    risks={}
    for idx,rows in evidence.items():
        instants=[r[1] for r in rows if r[0]]
        risks[idx]=(not instants,len(instants)>1,*(any(r[i] for r in rows) for i in range(2,7)),max(instants,default=None))
    tally=Counter();late=[];hits=Counter();finite=Counter()
    cur=db.execute("""select security_id,d,phase,cutoff,ids,n,missing_count,ambiguous,disputed,revisions,joint,versions,form_review,has_late
       from ob""")
    while batch:=cur.fetchmany(4096):
        for sid,d,phase,cut,ids,n,*expected in batch:
            check(len(ids)==n,'输入数量')
            tally[phase]+=1
            if not ids:continue
            total=[0]*8
            for i in ids:
                hits[i]+=1
                if phase=='FINITE':finite[i]+=1
                flags=risks[i]
                for j in range(7):total[j]+=flags[j]
                if flags[-1] and flags[-1]>cut:
                    total[7]+=1
                    late.extend([sid,d,phase,i,a] for a,r,*_ in evidence[i] if r and r>cut)
            if total[0]==n:
                for j in (2,3,4,6,7):total[j]=None
            check(expected==total,'引用风险重建')
    check(sorted(late)==sorted(x[:5] for x in expected_late) and sum(tally.values())==447559,'迟报')
    check(set(hits)==set(evidence) and len(hits)==155999,'反向依赖')
    return hits,finite
def run():
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    h='7def3fa3328677c25d0b41f1ee4d4c4c6d5c3c4e06feda4e4b86eee2cc086552'
    check(sha(LINKS)==h,'分支变更')
    doc=read(LINKS);pins={str(LINKS):h,**{str(DATA/k):v for k,v in doc['files'].items()},**inputs()[2]}
    check(all(sha(Path(k))==v for k,v in pins.items()),'输入变更')
    with connect() as db, TemporaryDirectory(dir=OUT) as tmp:
        db.read_parquet(str(DATA/'原报时间引用.parquet')).create_view('ev')
        db.read_parquet(str(DATA/'观察与限制.parquet')).create_view('ob')
        proof=early(db,pins,doc['late'])
        hits,finite=replay(db,doc['late'])
        q=db.execute
        q("""create temp table classified as with refs as (
          select unnest(ids) idx,phase,cutoff from ob), coverage as (
          select idx,count(*) branches,countif(phase='FINITE') used_count,min(cutoff) earliest,min(cutoff) filter(phase='FINITE') first_used
          from refs group by idx), info as (
          select idx,security_id,cik,dimension,ticker,filed,reportperiod,count(accession) matches_n,max(received_from) receipt,
          bool_or(clock_conflict or amended or subjects>1 or multiple_versions or
          if(dimension='ARY',form not in ('10-K','20-F','40-F','10-KT'),form not in ('10-Q','10-QT'))) alert
          from ev group by all)
          select *,case when receipt>earliest then 'EARLY_PUBLICATION_CHECK' when matches_n=0 then 'NO_EXACT_LINK'
          when matches_n>1 or alert or receipt is null then 'REVIEW' else 'BATCH' end risk,false eligible
          from info join coverage using(idx)""")
        dest=Path(tmp)/'按源去重.parquet'
        q("copy (select * from classified order by idx) to ? (format parquet,compression zstd)",[str(dest)])
        db.read_parquet(str(dest)).create_view('check_saved')
        keys=q("select idx,branches,used_count from check_saved").fetchall()
        check(len(keys)==len(hits) and {i:b for i,b,f in keys}==hits and {i:f for i,b,f in keys if f}==finite,'反向回查')
        for a,b in [('classified','check_saved'),('check_saved','classified')]:
            check(not q(f'select * from {a} except all select * from {b} limit 1').fetchall(),'文件读回')
        stats=[list(x) for x in q("select risk,count(*),countif(used_count>0),sum(used_count) from classified group by risk order by 1").fetchall()]
        result=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,policy=POLICY,source=pins,
            files={dest.name:sha(dest)},proof=proof,columns=['risk','sources','finite_sources','finite_references'],stats=stats,
            applied=0,eligible=False)
        if not FOLDER.exists():
            save_new(Path(tmp)/REPORT.name,result);Path(tmp).rename(FOLDER)
        check(read(REPORT)==result and sha(FOLDER/dest.name)==result['files'][dest.name],'恢复')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
