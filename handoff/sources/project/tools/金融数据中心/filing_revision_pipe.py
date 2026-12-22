"""Bounded foreground acquisition. Original source checks and output paths are unchanged."""
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
from threading import Event
import argparse,time
from pathlib import Path
from center import M,V,check,guard,read,sha,external_output_lock,now
from evidence import save_new
from filing_revision_resume import failures,run as reconcile,SCOPE,OUT,path,scope,accepted,acquire
from filing_revision_sources import DOWNLOADER
SCRIPT=Path(__file__)
LOC=OUT/('续取-'+sha(SCRIPT)[:16])
def run(limit):
    guard(LOC,12<<30)
    check(sha(SCOPE)=='e6852d643859025f25e300f2ed99f8086fb88c1c60355e82ba52a432ef97db84','任务')
    cfg=read(SCOPE);check(scope()==cfg,'范围')
    errors=failures(cfg)
    todo=[];before={}
    for k in cfg['order']:
        r=cfg['tasks'][k];p=path(r)
        if p.exists():
            ref=accepted(r)
            check(ref['same_length'],'长度')
            before[k]=ref
        else:
            check(not p.with_suffix('.part').exists() and not p.with_suffix('.txt.json').exists(),'中断件 '+k)
            check(k not in errors,'未处理的失败请先单件核查 '+k)
            todo.append(k)
    check(len(set(path(t) for t in cfg['tasks'].values()))==len(before)+len(todo)==421,'写入冲突')
    jobs=todo[:limit]
    print('rechecked',len(before),'new',len(jobs),flush=True)
    if not jobs:return
    LOC.mkdir(exist_ok=True)
    binding=sha(SCOPE)
    task=LOC/('计划-'+str(len(before))+'-'+str(limit)+'.json')
    digest=save_new(task,dict(snapshot=V,binding=binding,program=sha(SCRIPT),download=sha(DOWNLOADER),
         previous=before,tasks=jobs,min_spacing=1.35,max_inflight=3,eligible=False))
    stop=Event()
    def get(k):
        if stop.is_set():return None
        try:
            row=cfg['tasks'][k]
            acquire(row,binding)
            ref=accepted(row)
            check(ref['same_length'],'原件长度')
            return ref
        except Exception as e:
            stop.set()
            problem=dict(at=now(),key=k,binding=binding,reason=type(e).__name__,code=getattr(e,'code',None),
              delay=getattr(e,'headers',{}).get('Retry-After'),message=str(e)[:140],program=sha(SCRIPT))
            save_new(LOC/('失败-'+str(time.time_ns())+'.json'),problem)
            print('failure',k,problem['code'],problem['reason'],flush=True)
            raise
    started=time.monotonic();last=0;done={};pending={};fail=[];cursor=0
    with ThreadPoolExecutor(max_workers=3) as pool:
        while pending or (cursor<len(jobs) and not stop.is_set()):
            send=cursor<len(jobs) and not stop.is_set() and len(pending)<3
            delay=max(0,last+1.35-time.monotonic())
            if send and not delay:
                k=jobs[cursor]
                guard(path(cfg['tasks'][k]),10<<30)
                if not stop.is_set():
                    pending[pool.submit(get,k)]=k
                    cursor+=1;last=time.monotonic()
                continue
            if not pending:
                stop.wait(delay);continue
            for f in wait(pending,timeout=delay if send else None,return_when=FIRST_COMPLETED).done:
                k=pending.pop(f)
                if f.exception():fail.append(k);stop.set()
                elif f.result():
                    done[k]=f.result()
                    if len(done)%10==0:print(len(before)+len(done),k,flush=True)
    elapsed=time.monotonic()-started
    print('acquired',len(done),'bytes',sum(v['bytes'] for v in done.values()),'seconds',round(elapsed,1),'failures',fail,flush=True)
    save_new(LOC/('回读-'+digest[:16]+'-'+str(len(done))+'.json'),dict(source=digest,files=done,failed=sorted(fail),eligible=False))
    reconcile(0)
    check(not fail and set(done)==set(jobs),'已停止新请求，复核失败回执')
if __name__=='__main__':
    cli=argparse.ArgumentParser()
    cli.add_argument('--fetch-limit',type=int,required=True)
    n=cli.parse_args().fetch_limit;check(0<n<=421,'数量')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
