"""Verify the additional company members and arrays against the unfiltered Companyfacts archive."""
from concurrent.futures import ProcessPoolExecutor
from collections import defaultdict,Counter
from pathlib import Path
import hashlib,json,zipfile
from governance import PLAN,WORK,RULE
from center import M,V,guard,check,external_output_lock,read,sha
from evidence import save_new
from filing_flow_extend import SCOPE,SUMMARY,source,POLICY as BASE
from filing_flow_replay import FREEZE,REPORT as FIRST
from filing_period_audit import expected,SCRIPT as VERIFY
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'补充原报定位独立复查'/sha(SCRIPT)[:16]
PROOF=OUT/'核对.json'
POLICY=dict(BASE,独立验收='独立从原始日期键筛选季度及年度申报候选，减掉全部已定位过的申报号集合。逐成员逐数组从原始 JSON 对照补充定位。')
def audit(arg):
    path,mapping,tags=arg
    p=Path(path);rec=read(p);pack=p.with_name('定位.parquet')
    check(sha(pack)==rec['file'] and rec['members'].keys()==mapping.keys(),'重取范围')
    records=defaultdict(dict)
    with connect() as db:
        for c,a,ns,t,u,i,start,end,day,form,x in db.execute("select * from read_parquet(?)",[str(pack)]).fetchall():
            check((ns,t,u,i) not in records[c] and c in mapping,'重复原件')
            records[c][ns,t,u,i]=(a,start,end,day,form,x)
    counts=Counter();hits=set()
    with zipfile.ZipFile(source) as z:
        for c,ids in mapping.items():
            meta,facts=expected(z,c,ids,tags)
            check(facts==records[c] and meta==rec['members'][c],'重核 '+c)
            counts['rows']+=len(facts)
            counts['missing' if meta is None else 'hit' if facts else 'no_tags']+=1
            hits.update((c,v[0]) for v in facts.values())
    counts['accessions']=len(hits)
    return dict(counts),str(pack),sha(pack)
def run():
    guard(OUT,6<<30)
    cfg=read(SCOPE);summary=read(SUMMARY)
    check(sha(SUMMARY)=='52619167cdbb35824083213d6df88c34bc7fa3151476c124b8ace4a209c00f17' and
       summary['source']==sha(SCOPE) and sha(source)==cfg['archive'] and read(FIRST)['source']==sha(FREEZE),'范围')
    data=read(FREEZE)
    with connect() as db:
        db.read_parquet(list(data['mapped']),hive_partitioning=False).create_view('m')
        vals=db.execute("""select cik,possible_id,countif(dimension in ('ARY','ARQ') and field='assets')*3 n from m
          where possible_id is not null group by 1,2 having count(num_line)=0 and n>0 order by 1,2""").fetchall()
    check(hashlib.sha256(json.dumps([(*r,r[2]) for r in vals]).encode()).hexdigest()==cfg['signature'],'原始差集')
    groups=defaultdict(set)
    for c,a,n in vals:groups[c].add(a)
    with zipfile.ZipFile(source) as z:
        names=set(z.namelist())
        check(sorted(c for c in groups if 'CIK'+c+'.json' not in names)==cfg['missing'],'缺成员')
        for c,ids in cfg['excluded'].items():
            check(groups.pop(c)==set(ids) and 'cik' not in json.loads(z.read('CIK'+c+'.json')),'缺身份')
    tasks=[]
    for path,h in summary['parts'].items():
        p=Path(path);rec=read(p)
        check(sha(p)==h and rec['binding']==sha(SCOPE),'回执')
        tasks.append((path,{c:groups.pop(c) for c in rec['members']},cfg['tags']))
    check(not groups,'遗漏主体')
    totals=Counter();parts={}
    with ProcessPoolExecutor(max_workers=3) as pool:
        for counts,path,h in pool.map(audit,tasks):
            totals.update(counts);parts[path]=h
            if len(parts)%4==0:print(len(parts),totals['rows'],flush=True)
    check(totals==summary['totals'] and len(parts)==16,'独立覆盖')
    OUT.mkdir(exist_ok=True,parents=True)
    result=dict(program=sha(SCRIPT),verifier=sha(VERIFY),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),source=sha(SUMMARY),
       parts=parts,totals=dict(totals),eligible=False,corrected=0)
    print(save_new(PROOF,result),totals)
    check(read(PROOF)==result,'复读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
