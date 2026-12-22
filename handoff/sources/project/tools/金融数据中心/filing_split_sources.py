"""Reconstruct the four original filings behind each difference without joining by ticker alone."""
import argparse,time
from pathlib import Path
from collections import defaultdict,Counter
from center import M,V,guard,check,external_output_lock,read,sha,now
from governance import PLAN,WORK,RULE
from filing_revision_sources import SCOPE,accepted,path,acquire
from filing_revision_controls import REPORT as C
from filing_revision_quarters import RESULT as R,POLICY as BASE
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'单季与累计披露分解'/sha(SCRIPT)[:16]
BIND=OUT/'原报范围.json'
RAW=OUT/'报送文件.json'
POLICY=dict(BASE,目标='定位五个前三季累计口径差异所涉的全部原报，不用新表替换原报。',
 范围='LAUR、COHR、REGI、AXAS 四个财年，各取四个季度原件。以季度末和申报日、CIK、表单、唯一申报号及 SEC 归档位置对齐。',
 失败恢复='无参只核验原件，显式指定每批上限才取缺件。发生中断、限流或拒绝时保留回执，先查原因。按哈希复用。',
 独立验收='原报四季、前三季累计、年报季度分项和年度值分别复核。原公司股名、会计沿革及供应商实际到达不由 CIK 证明。')
from filing_shift_sources import PACKAGE,RECEIPT,SF
import json,zipfile
def candidates(records,cfg,amounts):
    by=defaultdict(set)
    for r in records:
        cik=cfg['tasks'][r['components']['annual']['accession']]['cik']
        pos=next(z for z in amounts if (z['ordinal'],z['field'])==(r['ordinal'],r['item']))
        for day,pub,*_ in pos['records']['ARQ']:by[cik].add((day,pub))
    tasks={}
    with zipfile.ZipFile(PACKAGE) as z:
        for c,days in by.items():
            m='CIK'+c+'.json'
            doc=json.loads(z.read(m))
            check(int(doc['cik'])==int(c),'主体')
            for member in [m]+[p['name'] for p in doc['filings']['files']]:
                b=doc['filings']['recent'] if member==m else json.loads(z.read(member))
                for j,k in enumerate(b['accessionNumber']):
                    if (b['reportDate'][j],b['filingDate'][j]) in days:
                        check(k not in tasks,'多义')
                        tasks[k]=dict(cik=c,member=member,ordinal=j,**{f:b[f][j] for f in SF})
    return tasks

def freeze():
    check(sha(R)=='4f3b67f8f8ac7b326b1f9b184092db3a388d2c9128a775e0279f7c4efb0eb8c7' and sha(C)==read(R)['source']
       and sha(SCOPE)==read(C)['scope'] and sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','输入')
    cfg=read(SCOPE)
    cases=[r for r in read(C)['fields'] if r['classification']=='DIFF_IS_MR']
    amounts=[r for r in read(R)['items'] if r['classification']=='DIFF_IS_MR']
    tasks=candidates(cases,cfg,amounts)
    check(len(cases)==len(amounts)==5 and len(tasks)==16 and Counter(t['form'] for t in tasks.values())=={'10-Q':12,'10-K':4},'目标')
    keys={}
    for r in cases:
        u=r['components']
        code=r['code']
        t=tasks[u['annual']['accession']]
        ids=sorted([k for k,a in tasks.items() if a['cik']==t['cik']],key=lambda k:tasks[k]['reportDate'])
        check(len(ids)==4 and ids[-2:]==[u['interim']['accession'],u['annual']['accession']] and
            all(tasks[k]['form']=='10-Q' for k in ids[:3]) and tasks[ids[-1]]['form']=='10-K','范围')
        check([tasks[k]['acceptanceDateTime'] for k in ids]==sorted(tasks[k]['acceptanceDateTime'] for k in ids),'顺序')
        check(code not in keys or keys[code]==ids,'期间')
        keys[code]=ids
    return dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=sha(R),archive=sha(PACKAGE),
         policy=POLICY,keys=keys,tasks=tasks,amounts=amounts,cases=cases,eligible=False)
def run(limit):
    guard(OUT,4<<30)
    cfg=freeze()
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(BIND,cfg)
    refs={};new=0
    for k,t in cfg['tasks'].items():
        f=path(t)
        if not f.is_file():
            if new>=limit:continue
            check(not list(OUT.glob(k+'-失败*')),'先复核失败件')
            try:acquire(t,binding);new+=1
            except Exception as e:
                save_new(OUT/(k+'-失败-'+str(time.time_ns())+'.json'),dict(at=now(),key=k,binding=binding,
                     error=type(e).__name__,code=getattr(e,'code',None),delay=getattr(e,'headers',{}).get('Retry-After')))
                raise
        ref=accepted(t);check(ref['same_length'],'长度')
        refs[k]=ref
    print(len(refs),new,binding,flush=True)
    if len(refs)==16:
        result=dict(snapshot=V,plan=sha(PLAN),version=RULE,program=sha(SCRIPT),source=binding,files=refs,eligible=False)
        print(save_new(RAW,result),flush=True)
        check(read(RAW)==result,'读回')
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit;check(0<=n<=16,'件数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
