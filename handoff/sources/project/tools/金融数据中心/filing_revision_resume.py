"""Restart the frozen filing queue from validated raw files after transient server errors."""
import argparse,time
from datetime import datetime,timezone
from pathlib import Path
from center import M,V,guard,read,sha,external_output_lock,check,now
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_revision_sources import SCRIPT as ORIGINAL,SCOPE,OUT,ALL,PRIORITY,scope,accepted,acquire,path
SCRIPT=Path(__file__)
REC=OUT/('续取-'+sha(SCRIPT)[:16])
def failures(cfg):
    errors={}
    for f in sorted([*OUT.glob('失败-*.json'),*OUT.glob('续取-*/失败-*.json')]):
        item=read(f)
        check(item['binding']==sha(SCOPE) and item['key'] in cfg['tasks'],'未识别失败')
        errors.setdefault(item['key'],[]).append((f,item))
    return errors
def transient(item):
    return item['code'] in (502,503,504) or item['reason'] in ('TimeoutError','ConnectionResetError','RemoteDisconnected')
def run(limit):
    guard(OUT,10<<30)
    cfg=read(SCOPE);binding=sha(SCOPE)
    check(binding=='e6852d643859025f25e300f2ed99f8086fb88c1c60355e82ba52a432ef97db84' and cfg==scope(),'范围')
    REC.mkdir(exist_ok=True)
    errors=failures(cfg)
    data={};todo=[];attempts=0;failed=0
    for k in cfg['order']:
        r=cfg['tasks'][k];p=path(r)
        if p.exists():
            ref=accepted(r);check(ref['same_length'],'原件长度');data[k]=ref
        elif limit:
            check(not p.with_suffix('.part').exists() and not p.with_suffix('.txt.json').exists(),'有中断件 '+k)
            err=errors.get(k,[])
            if err:
                check(all(transient(v) and v['delay'] is None for f,v in err),'限流、拒绝或待核异常')
                elapsed=(datetime.now(timezone.utc)-max(datetime.fromisoformat(v['at']) for f,v in err)).total_seconds()
                if len(err)>=3 or elapsed<30*len(err):continue
            todo.append(k)
    print('verified',len(data),'retry keys',len(errors),flush=True)
    for k in todo[:limit]:
        r=cfg['tasks'][k];attempts+=1
        try:acquire(r,binding)
        except Exception as e:
            problem=dict(at=now(),key=k,binding=binding,reason=type(e).__name__,code=getattr(e,'code',None),
              delay=getattr(e,'headers',{}).get('Retry-After'),message=str(e)[:140],program=sha(SCRIPT))
            save_new(REC/('失败-'+str(time.time_ns())+'.json'),problem)
            print('failure',k,problem['code'],problem['reason'],flush=True)
            failed+=1
            if not transient(problem) or problem['delay'] is not None or path(r).with_suffix('.part').exists():raise
            if failed>=2:break
            time.sleep(5)
            continue
        failed=0
        ref=accepted(r);check(ref['same_length'],'申报长度')
        data[k]=ref
        if attempts%4==0 or k in errors:print('read',k,len(data),flush=True)
    for p,order in [(PRIORITY,cfg['priority']),(ALL,cfg['order'])]:
        if set(order)<=data.keys():
            obj=dict(snapshot=V,plan=sha(PLAN),version=RULE,program=sha(ORIGINAL),binding=binding,
                files={k:data[k] for k in cfg['order'] if k in order},eligible=False)
            print(p.name,save_new(p,obj),flush=True)
            check(read(p)==obj,'原件汇总')
    status=dict(program=sha(SCRIPT),binding=binding,verified=data,errors={str(f):sha(f) for entries in failures(cfg).values() for f,v in entries},
        remaining=[k for k in cfg['order'] if k not in data],eligible=False,version=RULE,snapshot=V,plan=sha(PLAN))
    name=REC/('断点-'+str(len(data))+'-'+str(len(status['errors']))+'.json')
    print(name.name,save_new(name,status),len(status['remaining']),flush=True)
    check(read(name)==status,'断点')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit;check(0<=n<=421,'请求数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
