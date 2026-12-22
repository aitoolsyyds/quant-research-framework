"""Pin and retrieve all unresolved period-shift filings in priority order, including large originals."""
import argparse,hashlib,json,os,re,time,zipfile
from pathlib import Path
from collections import Counter,defaultdict
from urllib.request import Request,urlopen
from center import M,V,now,guard,read,sha,check,external_output_lock
from evidence import save_new
from normalize import connect
from governance import WORK,PLAN,RULE
from filing_end_alignment import REPORT,DATA,Z
from filing_end_replay import PROOF,POLICY as BASE
from fiscal_amounts import LK
from sec_snapshot import PACKAGE,RECEIPT
from symbol_filings import RAW,path,accepted,FIELDS as SF
SCRIPT=Path(__file__)
OUT=WORK/'财务期间例外原件'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
FILES=OUT/'原件.json'
POLICY=dict(BASE,目标='逐件核查归整不能充分解释的全部申报，包括并列最近月末、主体、修订、金额与真实期间问题。',
 范围='全部未解释或有歧义的994个日期差异位置，按176个申报号取件。按旧归档试算引用先后取证，优先级不影响覆盖。',
 失败恢复='按SEC索引声明大小逐块写盘。下载失败保留故障现场和重试依据，限流和拒绝立即停。无参仅验证，新增取件显式限定请求件数。',
 独立验收='按提交索引主件与附表、申报完整长度、接收时间、正文日期、金额、计量与版本分别核对。缺证不修正。')
def locate(entries):
    by=defaultdict(set)
    for x in entries:by[x['cik']].add(x['possible_id'])
    tasks={};missing=[]
    with zipfile.ZipFile(PACKAGE) as z:
        for c,accs in sorted(by.items()):
            m='CIK'+c+'.json'
            if m not in z.NameToInfo:missing.extend(sorted(accs));continue
            doc=json.loads(z.read(m))
            check(int(doc['cik'])==int(c),'注册号')
            for member in [m]+[p['name'] for p in doc['filings']['files']]:
                b=doc['filings']['recent'] if member==m else json.loads(z.read(member))
                for j,k in enumerate(b['accessionNumber']):
                    if k in accs:
                        check(k not in tasks,'同号多主体')
                        tasks[k]=dict(cik=c,member=member,ordinal=j,**{f:b[f][j] for f in SF})
            missing.extend(sorted(accs-tasks.keys()))
    return tasks,missing

def scope():
    check(sha(PROOF)=='b5f8d40d59e47e107e019bcfa4d39cebf8932a779ddda1cc8ed78fe6a8d6aa32' and
       sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','证据')
    check(sha(LK/'依据.json')=='b5085f2e262770d4e5655652a0e566540ab5bb77d16c384f07f2f80527893987','归档')
    d=read(PROOF);ref=read(LK/'依据.json')
    check(sha(REPORT)==d['source'] and sha(DATA)==read(REPORT)['data'] and sha(Z)==read(REPORT)['source'] and
       sha(Path(ref['fact']['path']))==ref['fact']['sha256'] and all(sha(Path(f))==h for f,h in
       {**ref['months'],**read(Z)['parts']}.items()),'分区')
    with connect() as db:
        db.read_parquet(list(read(Z)['parts']),hive_partitioning=False).create_view('a')
        db.read_parquet(str(DATA),hive_partitioning=False).create_view('s')
        db.read_parquet(list(ref['months']),hive_partitioning=False).create_view('obs')
        db.read_parquet(ref['fact']['path'],hive_partitioning=False).create_view('h')
        sql=db.execute
        sql("""create temp table cases as select a.*,s.assessment from a join s using(pack,num_line)
             where s.gap>0 and s.assessment<>'SUPPORTED_ROUNDING'""")
        cur=sql('select * from cases order by pack,num_line,ticker,dimension,date,reportperiod')
        entries=[dict(zip([v[0] for v in cur.description],r)) for r in cur.fetchall()]
        check(Counter((x['pack'],x['num_line'],x['assessment']) for x in entries)==
           Counter({(y[0],y[1],y[6]):y[-1] for y in d['positions']}),'差集')
        sql("""create temp table usage as with m as
          (select security_id,observation_date,route,exact,reportperiod anchor,unnest(quarter_ordinals) as ordinal from obs
          union all select security_id,observation_date,route,exact,reportperiod,unnest(annual_ordinals) from obs)
          select m.*,h.ticker,h.dimension,h.reportperiod,h.date from m join h using(security_id,ordinal)""")
        cur=sql("""select distinct possible_id,security_id,observation_date,ordinal,field,
           case when exact is null then 'NO_VALUE' when route<>dimension then 'OTHER_BRANCH'
             when anchor=reportperiod then 'SAME_PERIOD' else 'WINDOW' end as dependency
           from usage join cases using(security_id,ticker,dimension,date,reportperiod)
           order by 1,2,3,4,5""")
        uses=[list(x) for x in cur.fetchall()]
    tasks,missing=locate(entries)
    check(not missing and len(entries)==994 and sorted(tasks)==d['exception_accessions'] and
        all((tasks[x['possible_id']]['reportDate'],tasks[x['possible_id']]['filingDate'])==(x['reportperiod'],x['date']) for x in entries),'索引')
    rank=defaultdict(lambda:4)
    for k,_,_,_,field,reason in uses:
        if field=='assets':rank[k]=min(rank[k],['SAME_PERIOD','WINDOW','OTHER_BRANCH','NO_VALUE'].index(reason))
    order=sorted(tasks,key=lambda k:(rank[k],tasks[k]['size'],k))
    return dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(PROOF),table=sha(DATA),inputs=sha(LK/'依据.json'),
        index=sha(RECEIPT),archive=sha(PACKAGE),tasks=tasks,order=order,rank={k:rank[k] for k in order},fields=entries,uses=uses,eligible=False)
def acquire(row,binding):
    f=path(row)
    guard(f,4<<30)
    f.parent.mkdir(exist_ok=True,parents=True)
    meta=f.with_suffix('.txt.json')
    piece=f.with_suffix('.part')
    check(not f.exists() and not meta.exists() and not piece.exists(),'已存在的原件或中断件')
    relative=str(f.relative_to(RAW))
    check(re.fullmatch(r'\d+/\d{18}/\d{10}-\d\d-\d{6}\.txt',relative),'路径')
    url='https://www.sec.gov/Archives/edgar/data/'+relative
    time.sleep(1.1)
    n=row['size'];digest=hashlib.sha256()
    with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=65) as r:
        length=r.headers.get('Content-Length')
        check(r.status==200 and r.geturl()==url and (not length or int(length)==n),'响应')
        with piece.open('xb') as w:
            while block:=r.read(1<<20):
                check(w.tell()+len(block)<=n,'原件超长')
                if not w.tell():check(b'<SEC-DOCUMENT>' in block and row['accessionNumber'].encode() in block,'正文')
                w.write(block)
                digest.update(block)
            w.flush();os.fsync(w.fileno())
    guard(f,3<<30)
    with piece.open('rb') as data:
        data.seek(-256,2)
        check(data.read().rstrip().endswith(b'</SEC-DOCUMENT>'),'尾部缺失')
    check(piece.stat().st_size==n and sha(piece)==digest.hexdigest() and not f.exists(),'申报摘要')
    save_new(meta,dict(at=now(),sha256=digest.hexdigest(),bytes=n,url=url,length=length,binding=binding,program=sha(SCRIPT)))
    piece.rename(f)
def run(limit):
    guard(OUT,4<<30)
    cfg=scope()
    OUT.mkdir(parents=True,exist_ok=True)
    h=save_new(SCOPE,cfg);refs={};start=0
    print(len(cfg['tasks']),Counter(cfg['rank'].values()),len(cfg['uses']),flush=True)
    for k in cfg['order']:
        j=cfg['tasks'][k]
        if not path(j).exists():
            if start>=limit or list(OUT.glob(k+'-failed-*.json')):continue
            start+=1
            try:acquire(j,h)
            except Exception as e:
                delay=getattr(e,'headers',{}).get('Retry-After')
                status=getattr(e,'code',None)
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),binding=h,key=k,kind=type(e).__name__,code=status,retry_after=delay))
                raise
        refs[k]=accepted(j)
        check(refs[k]['same_length'],'长度')
        if len(refs)%10==0:print(len(refs),k,flush=True)
    if refs.keys()==cfg['tasks'].keys():
        check(scope()==cfg,'漂移')
        print(save_new(FILES,dict(binding=h,files=refs,eligible=False)))
    print('verified',len(refs),'pending',len(cfg['tasks'])-len(refs))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit
    check(0<=n<=176,'请求数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
