"""One public SEC cover per flagged security spell. Files and retries are resumable on T7 only."""
import argparse,re
from collections import Counter
from urllib.error import HTTPError,URLError
from center import M,V,guard,check,read,sha,external_output_lock,Path,now
from governance import WORK,PLAN,RULE
from research_unit_windows import REPORT as WIN,VERSION,connect,save_new,POLICY as BASE
from research_venue import PACKAGE,RECEIPT,ZipFile,lookup
from research_span import MASTER
from window_exceptions import RAW
from filing_history import fetch
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
SCOPE=OUT/'发行人封面范围.json'
REPORT=OUT/'封面原件归档.json'
POLICY=dict(BASE,目标='用发行人原申报封面独立核对旧ROC及月动量资格日的证券种类。按证券历史代码区间取一次，避免逐观察重新请求。',
 范围='只取旧试算有值且资格日在产品风险区间内的全部键。优先区间内首份8-K，缺少时用首份季度或年度报告。无相应申报保留缺口。',
 输入='认定的历史区间、主档CIK候选、受理索引、原始HTML。仅向SEC按公开申报路径获取缺件。',
 判断规则='申报日期在区间内不代表已在观察时可见。必须分别检查代码、证券名称、发行人、历史有效区间和受理时刻。',
 输出='冻结案例、代表性原件位置、受理时间和SHA256。目录记录和原件分别回查。无发布许可。',
 业务边界='同一主体可有多种证券。不能以主体编号或最新普通股类别直接定性，空白不视为通过。',
 独立验收='逐个受理号和原始封面核对应股类。对已查和未查例分别复读。原件不回填历史可用时间。',
 失败恢复='默认只重读。单线程按上限补取，拒绝、限流或有部分件时停查。暂时网络故障留据，下一次明确补取，单件总计不超过三次。',
 完成条件='原模型分母和已取原件核对。仅完成选定原件回读，不扩大到全部证券日期。')
def setup(db):
    pins={}
    def add(p,h):
        check(sha(p)==h,'输入变化 '+p.name);pins[str(p)]=h
    add(WIN,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed')
    add(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0')
    add(PACKAGE,read(RECEIPT)['digest'])
    add(MASTER,read(WIN)['source'][str(MASTER)])
    db.read_parquet(str(MASTER)).create_view('master')
    for k,t in [('用途影响','imp'),('窗口反查','refs'),('证据区间','seg')]:
        p=WIN.parent/(k+'.parquet');add(p,read(WIN)['files'][p.name]);db.read_parquet(str(p)).create_view(t)
    group=db.execute("""select i.id,s.sym,s.lo,s.hi,m.cik,count(*),min(i.asof_day),max(i.asof_day)
      from imp i join refs r using(id,d,monthly) join seg s using(id,lo) join master m on m.permaticker=s.id
      where i.purpose in ('ROC10','MOM12_1') and i.old_state='VALID' and i.admission and r.at_decision
      group by 1,2,3,4,5 order by 6 desc,1,3""").fetchall()
    check(len(group)==112 and sum(x[5] for x in group)==35638,'观察键')
    cases=[];files={};catalog={}
    with ZipFile(PACKAGE) as z:
        for i,s,lo,hi,cik,n,first,last in group:
            if cik not in catalog:catalog[cik]=list(lookup(z,int(cik)))
            options=[x for x in catalog[cik] if x[1] in ('8-K','10-Q','10-K','6-K','20-F') and
              lo<=x[0]<min(hi,'2026-01-03') and re.fullmatch(r'\d+/\d{18}/[\w.-]+\.htm',x[3])]
            options.sort(key=lambda x:(x[1]!='8-K',x[0],x[4],x[3]))
            choice=None
            if options:
                r=options[0];choice=r[3];files[choice]=list(r)
            cases.append(dict(id=i,sym=s,lo=lo,hi=hi,cik=cik,n=n,first=first,last=last,options=len(options),primary=choice))
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,policy=POLICY,
        cases=cases,documents=files,stats=dict(cases=len(cases),issuers=len(catalog),documents=len(files),
        no_document=sum(not r['primary'] for r in cases)),eligible=False,applied=0)
def run(limit):
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db:scope=setup(db)
    save_new(SCOPE,scope);check(read(SCOPE)==scope,'取证范围')
    print(SCOPE,sha(SCOPE),scope['stats'],flush=True)
    pins={str(SCOPE):sha(SCOPE)};missing=[];done=sent=errors=0
    for rel in scope['documents']:
        p=RAW/rel;meta=p.with_suffix('.htm.json')
        if not p.is_file():
            if sent>=limit:missing.append(rel);continue
            guard(p,5<<30)
            check(not meta.exists() and not p.with_suffix('.part').exists(),'原件已部分写入')
            failures=sorted(OUT.glob('异常-'+rel.split('/')[1]+'-*.json'))
            check(len(failures)<3 and not any(read(x)['stop'] for x in failures),'拒绝或多次失败')
            sent+=1
            try:fetch(rel)
            except (HTTPError,URLError,TimeoutError,ConnectionError) as err:
                code=getattr(err,'code',None);stop=code is not None and code not in (500,502,503,504)
                if isinstance(err,HTTPError) and err.headers.get('Retry-After'):stop=True
                save_new(OUT/('异常-'+rel.split('/')[1]+'-'+str(len(failures)+1)+'.json'),
                      dict(file=rel,error=type(err).__name__,code=code,at=now(),stop=stop))
                missing.append(rel);errors+=1
                print('open',rel,type(err).__name__,code,flush=True)
                if stop or errors>=3:break
                continue
        r=read(meta);check(sha(p)==r['sha256'] and p.stat().st_size==r['bytes'] and
           r['url']=='https://www.sec.gov/Archives/edgar/data/'+rel,'SEC原件')
        pins[str(meta)]=sha(meta);pins[str(p)]=r['sha256'];done+=1;errors=0
        if done%10==0:print(done,'of',len(scope['documents']),flush=True)
    print('complete',done,'remaining',len(scope['documents'])-done,flush=True)
    if done==len(scope['documents']):
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,stats=scope['stats'],eligible=False,applied=0)
        save_new(REPORT,doc);check(read(REPORT)==doc,'回读')
        print(REPORT,sha(REPORT))
if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--fetch-limit',type=int,default=0)
    n=parser.parse_args().fetch_limit
    check(0<=n<=112,'补取上限')
    with external_output_lock(M/'机构持仓取证.lock'),external_output_lock(M/'申报.lock'):run(n)
