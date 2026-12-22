"""Reconcile all receipt versions including pending-to-observed transitions."""
from pathlib import Path
from collections import Counter
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from first_price_tape import OUT as RAW
from first_price_review import OUT as INDEP, PLAN_ID
from first_price_history import OUT as SRC
from first_price_history_check import OUT as REVIEW,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'首日报送全量对账'/sha(SCRIPT)[:16]
REPORT=OUT/'全量核对.json'
FULL='0fd8e40456d58bef'
DOCUMENT=SRC/FULL/'历史代码.json'
POLICY=dict(BASE,目标='三段所有日报原件及中间批次对账，复核代码重用、次日对照及未获支持的日期。无报送不推定无交易。')

def run():
    guard(OUT,3<<30)
    check(sha(RAW/'计划.json')==PLAN_ID,'计划')
    tasks=read(RAW/'计划.json')['tasks']
    refs={}
    stages=[]
    for n,expected in enumerate([36,676,379],1):
        part=RAW/('分段'+str(n)+'.json')
        review=INDEP/('独立核对'+str(n)+'.json')
        doc=read(review)
        items=read(part)['refs']
        check(read(part)['binding']==doc['queue']==PLAN_ID and doc['source']==sha(part) and doc['files']==items
              and len(items)==expected and doc['plan']==sha(PLAN)
              and set(items)=={k for k,v in tasks.items() if v['stage']==n},'分段')
        check(not refs.keys()&items.keys(),'重复分段')
        refs.update(items)
        stages.append(dict(stage=n,rows=doc['rows'],files=len(items),scope=sha(part),review=sha(review)))
    check(len(refs)==1091 and set(refs)=={p.stem for p in (RAW/'逐日').glob('*.json')},'覆盖')
    for k,h in refs.items():
        p=RAW/'逐日'/(k+'.json')
        sub=read(p)['meta']
        f=Path(sub['source']['path'])
        check(sha(p)==h and sha(f)==sub['source']['sha256'] and sha(f.with_suffix('.json'))==sub['meta'],'原件')
    current=read(DOCUMENT)
    check(sha(DOCUMENT)=='70a26412877f960308fe7681879a5af942dd72c5df0b832dd21de7ac7a8c937d'
          and read(SRC/FULL/'来源.json')['files']==refs and not current['pending'],'完整版本')
    versions={}
    for key in ['c276f8c60228c0e0','eaeeb5d388647e50',FULL]:
        manifest=SRC/key/'来源.json'
        source=manifest.with_name('历史代码.json')
        proof=REVIEW/key/'复核.json'
        prior=read(source)
        verify=read(proof)
        check(verify['result']==sha(source) and verify['source']==prior['binding']==sha(manifest)
              and verify['checks']==10032 and read(manifest)['files'].items()<=refs.items(),'版本关联')
        changed=Counter()
        for x,y in zip(prior['records'],current['records'],strict=True):
            for side in ('day','first'):
                if x[side]!=y[side]:
                    check(set(x[side]['states'].values())=={'PENDING'} and 'PENDING' not in y[side]['states'].values(),'替代范围')
                    changed[side]+=1
                    x[side]['states']=y[side]['states']
            check(x==y,'已知证据变化')
        check(all(current['evidence'][k]==v for k,v in prior['evidence'].items()),'原行漂移')
        versions[key]=dict(history=sha(source),proof=sha(proof),source=sha(manifest),added=dict(changed))
    check(versions['eaeeb5d388647e50']['added']=={'first':352},'观察日不变')
    OUT.mkdir(parents=True,exist_ok=True)
    data=dict(program=sha(SCRIPT),plan=sha(PLAN),rule=RULE,snapshot=V,queue=PLAN_ID,policy=POLICY,
        stages=stages,raw_rows=sum(r['rows'] for r in stages),files=len(refs),versions=versions,counts=current['counts'],
        eligible=False,corrected=0)
    print(REPORT,save_new(REPORT,data),data['raw_rows'],versions[FULL],flush=True)
if __name__=='__main__':
    with external_output_lock(M/'首日报送对账.lock'):
        run()
