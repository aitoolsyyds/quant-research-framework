"""Reconcile filing dates and New York acceptance dates against the underlying EDGAR submission arrays."""
import json,zipfile
from collections import defaultdict,Counter
from zoneinfo import ZoneInfo
from research_reliability_check import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
    connect,VERSION,TemporaryDirectory,REPORT as VALID,RISK,R,persist,POLICY as BASE,dt)
from research_reliability import IE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'通知双日期'
REPORT=DEST/'申报接收与登记日.json'
NY=ZoneInfo('America/New_York')
POLICY=dict(BASE,目标='对同一天未找到申报或找到多份的通知核对两种日期定义。保留所有匹配和同档多证券。',
 范围='全部2263条通知和索引中每一条同主体4.02申报候选。原件回查原申报人包及历史数组。',
 输入='SEC历史归档、已绑定索引、季度及年度实际输入引用、供应商通知和历史月末。',
 判断规则='只在同一候选CIK和4.02项下，精确匹配SEC申报日期或纽约接收日期。不按相邻天数替代。多份及同申报重用须单列。',
 输出='原申报号和数据源行、两个日期、申报表、时点、通知行及受影响证券月。保留原同日结果。供补充调查使用。',
 业务边界='接收日命中不证明实际公开、供应商到达、影响期间或金额。4.02包括财报及审计意见等不同范围。不得替换原申报日或作为选股输入。',
 独立验收='按索引扫描全部4.02表单，用原始压缩包中的主表和历史数组复验候选集合与所有字段。检验纽约夏令时和换日。',
 完成条件='原始数组双向一致，全部通知保留，旧匹配、扩展命中、一对多和共享申报单列。')
def load(db):
    check(sha(VALID)=='db42cc7ddcd165a69d7cb4c52ee414048f6c80b9628edff911331a12337a0444'
       and sha(RISK)=='959506f0922ebb32719884f87e42a6b553f3461e6e9a1d87909964168a05dd9c','核验版本')
    doc=read(RISK)
    pins={**doc['source'],str(VALID):sha(VALID),str(RISK):sha(RISK)}
    for k,h in doc['files'].items():pins[str(R/k)]=h
    rule=IE/'规则.json'
    check(sha(rule)==read(IE/'发行人索引.json')['rule'],'索引')
    pins[str(rule)]=sha(rule)
    archive=read(rule)['source'];pins[archive['path']]=archive['digest']
    check(all(sha(Path(k))==h for k,h in pins.items()),'索引变动')
    db.read_parquet(str(R/'通知证据.parquet')).create_view('r')
    db.read_parquet(str(R/'实际依赖.parquet')).create_view('h')
    db.read_parquet([k for k in pins if k.endswith('/filings.parquet')],hive_partitioning=False).create_view('e')
    return pins,archive['path']
def match(db):
    q=db.execute
    q("""create temp table n as select security_id,cik,notice_line,filing_date,model_time,count(accession) old_count,
       any_value(link_state) identity_state from r group by 1,2,3,4,5""")
    q("""create temp table candidates as with x as (
       select cik,member,ordinal::int source_index,accessionNumber accession,form,items,filingDate filed,reportDate period_date,
       acceptanceDateTime received,primaryDocument document,
       strftime(acceptanceDateTime::timestamptz at time zone 'America/New_York','%Y-%m-%d') ny
       from e where form in ('8-K','8-K/A') and list_contains(string_split(replace(items,' ',''),','),'4.02'))
       select n.*,x.* exclude(cik),case when filed=ny then 'BOTH' when filed=filing_date then 'FILED'
       else 'ACCEPTED_NY' end basis,false eligible from n join x using(cik) where filed=filing_date or ny=filing_date""")
    check(not q("""select notice_line,accession from r where accession is not null except all
        select notice_line,accession from candidates where basis!='ACCEPTED_NY'""").fetchall(),'旧命中遗漏')
    check(not q("""select notice_line,accession from candidates where basis!='ACCEPTED_NY' except all
        select notice_line,accession from r where accession is not null""").fetchall(),'旧命中重复')
def independent(db,archive):
    q=db.execute
    expected=Counter(q("""select notice_line,cik,member,source_index,accession,form,items,filed,period_date,received,document,ny
       from candidates""").fetchall())
    by=defaultdict(lambda:defaultdict(list))
    for line,cik,day in q('select notice_line,cik,filing_date from n').fetchall():
        by[cik][day].append(line)
    names=['accessionNumber','form','items','filingDate','reportDate','acceptanceDateTime','primaryDocument']
    found=Counter();count=0;parts=0
    with zipfile.ZipFile(archive) as z:
        for cik,days in by.items():
            main='CIK'+cik+'.json';body=json.loads(z.read(main))
            check(str(body['cik']).zfill(10)==cik,'主档身份')
            array=body['filings']
            for part in [main]+[v['name'] for v in array['files']]:
                v=array['recent'] if part==main else json.loads(z.read(part))
                parts+=1
                check(len({len(v[c]) for c in names})==1,'申报数组')
                for j,f in enumerate(v['form']):
                    if f not in ('8-K','8-K/A') or '4.02' not in [x.strip() for x in v['items'][j].split(',')]:continue
                    count+=1
                    ny=dt(v['acceptanceDateTime'][j]).astimezone(NY).date().isoformat()
                    for day in {ny,v['filingDate'][j]}:
                        for line in days.get(day,()):
                            found[line,cik,part,j,*(v[k][j] for k in names),ny]+=1
    check(found==expected,'原始数组双向差异 '+str((sum((found-expected).values()),sum((expected-found).values()))))
    return [len(by),parts,count,sum(found.values())]
def analyze(db):
    q=db.execute
    q("""create temp table summary as with nums as (
      select accession,count(distinct security_id) owners,count(distinct notice_line) referenced from candidates group by 1)
      select notice_line,security_id,filing_date,old_count,identity_state,count(*) hits,
      countif(basis='ACCEPTED_NY') by_receipt,bool_or(received::timestamptz>model_time) after_model,
      bool_or(owners>1) shared,bool_or(referenced>1) reused,false eligible
      from candidates join nums using(accession) group by 1,2,3,4,5""")
    check(q("""select count(*),count(distinct notice_line),countif(old_count=0),
          countif(old_count=0 and hits=1 and by_receipt=1) from summary""").fetchall()==[(2263,2263,114,114)],'完整性')
    check(q("""select accession,received,ny,filed from candidates where notice_line=519""").fetchall()==[
      ('0001820721-23-000023','2023-03-02T02:55:59.000Z','2023-03-01','2023-03-02')],'纽约换日')
    return dict(basis=[list(x) for x in q("""select basis,count(*),count(distinct accession) from candidates group by 1 order by 1""").fetchall()],
      totals=list(q("""select count(*),countif(hits=1),countif(hits>1),countif(after_model),countif(shared),
          countif(reused),countif(identity_state='E') from summary""").fetchall()[0]),
      linked=[list(x) for x in q("""select old_count=0,hits=1,count(distinct notice_line),
           count(distinct (h.security_id,h.d)),count(distinct h.idx) from h join summary using(notice_line)
           group by 1,2 order by 1,2""").fetchall()])
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs,p=load(db);match(db);tested=independent(db,p);stats=analyze(db)
        files=persist(db,Path(tmp),[('通知关联','candidates','notice_line,accession,member,source_index'),('状态','summary','notice_line')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=refs,
          policy=POLICY,files=files,stats=stats,tested=tested,columns=['notifications','unique','multiple','late','shared','reused','identity_conflict'],
          control='https://www.sec.gov/Archives/edgar/data/1820721/000182072123000023/0001820721-23-000023-index.htm',
          eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'读回')
        print(REPORT,sha(REPORT),tested,stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
