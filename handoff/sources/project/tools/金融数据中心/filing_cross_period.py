"""Freeze all matching financial periods across all forms and years before acquiring missing filings."""
import argparse,time,zipfile,hashlib
from pathlib import Path
from collections import Counter,defaultdict
from datetime import datetime,timezone
from decimal import Decimal
from center import M,V,guard,read,check,sha,now,external_output_lock
from evidence import save_new
from governance import PLAN,WORK,RULE
from normalize import connect
from filing_family_complete import FS,REPORT as ALL,SCOPE as FAMILY,OUT as RECORDS
from filing_amendment_facts import OUT as AMT,REPORT as FR,SCOPE as FC,source,FLOW,TAGS
from filing_amendment_family import PAIRS,locate,path,PACKAGE,retrieve,accepted,structure,retryable
from filing_amendment_cutoffs import PROOF as BEFORE,POLICY as BASE
from filing_family_zip_check import K,REPORT as ZIP
SCRIPT=Path(__file__)
OUT=WORK/'跨期比较栏全集'/sha(SCRIPT)[:16]
SCOPE=OUT/'原始范围.json'
POLICY=dict(BASE,目标='从冻结的公司事实库查找同一财报期间出现在其他报送中的全部直接金额和近义标签，分开原件身份及金额变动。',范围='既有 758 个锚点引用，覆盖所有表单、后续比较年份及额外修订。相同主体、字段、期间和币种重复出现时保留每条位置。',输入='16 份全部标签分区、公司事实归档、申报索引归档和历史核实的原报与修订件。',判断规则='主体、概念、币种、期间完全一致才比较金额。替代概念、未来期间、实际申报表单与源标签冲突分别标记，不用于补值。仅比较到原始快照。',独立验收='独立按 ZIP 中每一事实位置和 SEC 原索引复核分母与时间。按原件核 XML、实际单位和可用精度，声明与比较栏的证据分别保留。',业务边界='仅核报送事实。Companyfacts 和申报原件属于同源。按申报时点分别保存，不能反写先前版本或用作证券连续性依据。',输出='按原始引用和去重后申报号分别登记，按已提交成功文件集固定回执。',失败恢复='沿用原路径及已认证原件。临时网关故障或传输中断带退避重试，每件至多三次，拒绝和限流停止。MCY 保留已核对的 ZIP 来源。',完成条件='所有事件必须保留。尚未取原件、解析失败、不可比和缺证单列，不触发自动更正。')
def extract(r):
 with connect() as db:
  db.execute('create temp table t(rid int,issuer varchar,begin_day varchar,reportperiod varchar,item varchar,standard varchar,concept varchar,currency varchar)')
  db.executemany('insert into t values(?,?,?,?,?,?,?,?)',[(v['rid'],v['cik'],v['begin_day'],v['reportperiod'],v['item'],v['ns'],v['tag'],v['currency']) for v in r])
  db.execute('create temp table tags(item varchar, tag varchar)')
  db.executemany('insert into tags values(?,?)',[(i,u) for i,a in TAGS.items() for u in a]+[('revenue',n) for n in FLOW if not any(n in v for v in TAGS.values())])
  db.read_parquet([str(AMT/('%02d'%i)/'金额.parquet') for i in range(16)]).create_view('f')
  q=db.execute("""select t.rid,f.cik,f.member_cik,f.ns,f.tag,f.unit,cast(f.pos as bigint) pos,f.start_day,f.end_day,f.acc,f.filed,f.form,f.raw_value,
    case when f.cik is distinct from t.issuer then 'ISSUER' when f.unit<>t.currency then 'UNIT' when f.ns<>t.standard or f.tag<>t.concept then 'CONCEPT' else 'EXACT' end as scope
    from t join tags on t.item=tags.item join f on f.member_cik=t.issuer and f.start_day=t.begin_day and f.end_day=t.reportperiod and f.tag=tags.tag
    order by t.rid,f.filed,f.acc,f.ns,f.tag,f.unit,cast(f.pos as bigint)""")
  return [dict(zip([c[0] for c in q.description],v)) for v in q.fetchall()]
def freeze():
    basis=read(FS);family=read(FAMILY);parts=read(FR);prior=read(ALL)
    check(sha(BEFORE)=='f6e3320e2e3b9f6558010e048dbf0f3e7d60ae1806e63192b1bd9a5b04682769' and
        sha(ALL)=='338d08f56a34cc98723778a98034ed15af0145a9b3f4769d3c260a932e936fc6' and
        sha(FR)=='12277b1c9ad78df02dba38b15aa41163b7fb6e9244130626d5cf045f085fe649' and
        sha(FS)==family['facts'] and prior['scope']==sha(FAMILY) and sha(PLAN)==family['plan'] and sha(ZIP)==prior['archive']
        and sha(PACKAGE)==family['archive'] and sha(source)==basis['source']==read(FC)['source'] and parts['binding']==sha(FC),'上游')
    for v in parts['parts']:
        root=AMT/('%02d'%v['part'])
        check(sha(root/'逐件.json')==v['meta'] and sha(root/'金额.parquet')==v['file'],'金额分区')
    targets={r['rid']:r for r in basis['rows']};series={a['rid']:a for a in prior['series']}
    check(sha(PAIRS)==family['pairs'],'原始位置')
    with connect() as db:
        db.read_parquet(str(PAIRS)).create_view('pairs')
        positions=dict(db.execute('select rid,cast(pos as bigint) from pairs where rid in (select unnest(?))',[list(targets)]).fetchall())
    check(positions.keys()==targets.keys(),'原始位置覆盖')
    rows=extract(basis['rows']);ids={};orig=set();revised=set()
    for x in rows:
        k=x['acc'];check(ids.setdefault(k,x['member_cik'])==x['member_cik'],'多主体申报')
    tasks,missing=locate([dict(cik=c,possible_id=k) for k,c in ids.items()])
    check(not missing and tasks.keys()==ids.keys() and all(tasks[k]==family['tasks'][k] for k in tasks.keys()&family['tasks'].keys()),'索引')
    priority={};buckets=Counter()
    for x in rows:
        rid=x['rid'];k=x['acc'];t=tasks[k];v=targets[rid];chain=series[rid]
        check(t['filingDate']==x['filed'] and t['form'] in (x['form'],x['form']+'/A') and t['cik']==x['member_cik'],'索引差异')
        exact=x['scope']=='EXACT';amount=Decimal(x['raw_value'])
        if exact and k==v['acc'] and x['pos']==positions[rid]:
            check(amount==Decimal(v['raw_value']),'原数');orig.add(rid)
        if exact and k==v['revised'] and x['pos']==int(v['fact_pos']) and amount==Decimal(v['candidate']):revised.add(rid)
        period=t['reportDate'];end=v['reportperiod'];stamp=t['acceptanceDateTime']
        role='UNKNOWN' if not period else 'LATER' if period>end else 'SAME' if period==end else 'PRIOR'
        cmp='NOT_COMPARABLE' if not exact else 'EQUAL' if amount==Decimal(v['candidate']) else 'DIFFERENT'
        x.update(period=period,role=role,comparison=cmp,stamp=stamp,form_difference=t['form']!=x['form'],family=k in chain['chain'],
          after_target=stamp>v['stamp'],after_original=stamp>v['raw_time'])
        buckets[role+'_'+cmp]+=1
        n=1 if role=='PRIOR' or (not x['family'] and cmp=='DIFFERENT') else 2 if exact else 3
        priority[k]=min(priority.get(k,3),n)
    check(orig==revised==targets.keys()==series.keys() and len(targets)==758 and len(tasks)==1101 and len(rows)==3065,'分母')
    order=sorted(tasks,key=lambda k:(priority[k],tasks[k]['size'],k))
    return dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,source=sha(FS),previous=sha(BEFORE),
        facts=sha(FR),family=sha(ALL),tasks=tasks,events=rows,counts=dict(buckets),priority=priority,order=order,eligible=False,applied=0)
def reference(t):
    k=t['accessionNumber']
    if k==K:
        z=read(ZIP);ref=z['ref'];f=Path(ref['path'])
        check(sha(Path(z['archive']))==z['digest'] and sha(f)==ref['digest'] and sha(f.with_suffix('.txt.json'))==ref['source'],'压缩包')
    else:ref=accepted(t);f=path(t)
    check(ref['same_length'] and structure(f.read_bytes(),k),'结构或长度 '+k)
    return ref
def run(limit):
    guard(OUT,15<<30);OUT.mkdir(parents=True,exist_ok=True)
    cfg=freeze();key=save_new(SCOPE,cfg);files={};jobs=[];count=0
    for k in cfg['order']:
        t=cfg['tasks'][k];f=path(t)
        if k==K or f.exists():files[k]=reference(t)
        else:
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.txt.json').exists(),'残留 '+k)
            jobs.append(k)
    print(key,'复用',len(files),'剩余',len(jobs),Counter(cfg['priority'][k] for k in jobs),cfg['counts'],flush=True)
    if limit:check(not list(OUT.glob('停止-*')),'先查停止记录')
    for attempt in range(3):
        for k in jobs:
            if k in files or count>=limit:continue
            failures=sorted(OUT.glob('网关-'+k+'-*.json'))
            if len(failures)!=attempt:continue
            if failures:
                last=read(failures[-1]);check(last['temporary'] and not last['retry'] and last['binding']==key,'重试依据')
                wait=30*attempt-(datetime.now(timezone.utc)-datetime.fromisoformat(last['at'])).total_seconds()
                if wait>0:time.sleep(wait)
            t=cfg['tasks'][k];f=path(t);guard(f,5<<30);count+=1
            try:
                retrieve(t,key);files[k]=reference(t)
                if count%10==0:print(count,k,len(files),flush=True)
            except Exception as e:
                retry=getattr(e,'headers',{}).get('Retry-After');safe=bool(retryable(e) and not retry)
                dst=OUT/(('网关-' if safe else '停止-')+k+f'-{attempt+1}.json')
                save_new(dst,dict(at=now(),binding=key,kind=type(e).__name__,code=getattr(e,'code',None),retry=retry,temporary=safe))
                print(dst.name,type(e).__name__,getattr(e,'code',None),flush=True)
                if not safe:raise
    available=sorted(files);name=hashlib.sha256('\n'.join(available).encode()).hexdigest()[:16]
    report=OUT/f'原件-{len(files)}-{name}.json'
    print(report,save_new(report,dict(scope=key,files=files,missing=sorted(cfg['tasks'].keys()-files.keys()),eligible=False)),count,flush=True)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit;check(0<=n<=1350,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
