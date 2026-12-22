"""Use the original SEC lock and verifier, keep transport exceptions separate from unattempted filings."""
from argparse import ArgumentParser
from pathlib import Path
import time
from urllib.error import HTTPError,URLError
from center import M,V,check,guard,read,sha,now,external_output_lock
from governance import PLAN,WORK,RULE
from form13_direct import SCRIPT as CORE,OUT as FD,raw_path,RAW,scope,inspect
from form13_sizes import catalog,job,POLICY as BASE
from filing_history import fetch
from evidence import save_new
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'持仓分开续查'/sha(SCRIPT)[:16]
POLICY=dict(BASE,
  目标='在保存原失败证据的前提下优先处理尚未请求的原件，单件网关超时单独核实，不重复下载已有原件。',
  范围='原机构持仓申报目标全表。仅请求单一主体、索引长度在原入口范围内和未完成的申报。限定件数，默认不联网。',
  判断规则='无失败记录的未完成件先行。仅在明确指定单件且距上次普通 5xx 超过 300 秒时允许重试该件。不自动重试拒绝、限流或有等待要求的响应。',
  输入='固定任务表、提交时间、长度索引、原下载及回读回执、失败记录。',
  输出='单件原始证据和额外队列回执，原失败记录留存。所有缺件继续计入分母。',
  失败恢复='每次读回已完成回执、原件和元数据。拒绝、限流、非暂时网络异常、响应不符、文件异常或第三个普通超时立即停止。')
def run(limit,one):
    guard(OUT,4<<30)
    check(limit>=0 and (not one or limit==1),'范围')
    path=FD/'申报目标.json'
    binding=sha(path)
    desc=read(path)
    sizes=catalog()
    doc=read(sizes)
    with connect() as db:
        jobs,notices,rows=scope(db)
    check(desc['tasks']==jobs and desc['notices']==notices and desc['positions']==rows and
       desc['program']==sha(CORE) and desc['plan']==sha(PLAN) and desc['version']==RULE and
       desc['snapshot']==V and len(jobs)==8998 and doc['manifest']==binding,'scope')
    OUT.mkdir(exist_ok=True,parents=True)
    version=save_new(OUT/'规则.json',dict(plan=sha(PLAN),snapshot=V,version=RULE,manifest=binding,policy=POLICY,
       sizes=sha(sizes),script=sha(SCRIPT),core=sha(CORE),fetch=sha(SCRIPT.with_name('filing_history.py'))))
    done={}
    failed={}
    wait={}
    pending={}
    for p in sorted(FD.glob('*-failed-*.json')):
        r=read(p)
        check(r['manifest']==binding and r['task']+'-failed-' in p.name,'错误回执')
        failed[r['task']]=p
    for j in jobs:
        k=job(j)
        ref=FD/'逐件'/(k+'.json')
        raw=raw_path(j)
        meta=raw.with_suffix('.txt.json')
        size=doc['items'][k]
        if ref.exists():
            rec=read(ref)
            check(rec['manifest']==binding and rec['job']==j and rec['result']['raw']==sha(raw)
                and rec['result']['metadata']==sha(meta) and raw.stat().st_size==size['bytes'],'progress '+k)
            done[k]=sha(ref)
            continue
        if k in failed:
            p=failed[k]
            r=read(p)
            check(not r['retry_after'] and r['http'] not in (401,403,429),'核实服务限制 '+k)
            if one==k:
                check(r['http'] in (502,503,504) and time.time()-p.stat().st_mtime>=300,'暂不重试 '+k)
            else:
                wait[k]=str(p)
                continue
        if j['owners']!=1 or size['range']!='NORMAL':
            wait[k]='manual_scope'
            continue
        if one and k!=one:continue
        check(not raw.with_suffix('.part').exists() and raw.exists()==meta.exists(),'文件未收尾 '+k)
        pending[k]=j
    if one:check(one in failed and list(pending)==[one],'重试编号')
    else:check(len(done)+len(pending)+len(wait)==len(jobs),'分母')
    print('verified',len(done),'deferred',len(wait),'queue',len(pending),'bound',limit,flush=True)
    if not limit:return
    trial=OUT/('区间-'+str(time.time_ns()))
    trial.mkdir()
    start=save_new(trial/'开始.json',dict(at=now(),binding=version,done=done,deferred=wait,limit=limit,queue=list(pending)))
    errors=0
    saved={}
    for k,j in list(pending.items())[:limit]:
        raw=raw_path(j)
        target=FD/'逐件'/(k+'.json')
        check(sha(SCRIPT)[:16]==OUT.name and sha(CORE)==desc['program'] and not target.exists(),'已变更')
        guard(raw,4<<30)
        try:
            if not raw.exists():
                time.sleep(.8)
                fetch(str(raw.relative_to(RAW)))
            check(raw.stat().st_size==doc['items'][k]['bytes'],'长度与 SEC 索引不一致')
            info=inspect(j,raw)
            check(sha(SCRIPT)[:16]==OUT.name and sha(CORE)==desc['program'] and not target.exists(),'依赖漂移')
            saved[k]=save_new(target,dict(manifest=binding,job=j,result=info,queue=start,usage_approved=False))
        except (URLError,TimeoutError,ConnectionError,ValueError,SyntaxError,UnicodeError) as err:
            status=getattr(err,'code',None)
            delay=err.headers.get('Retry-After') if isinstance(err,HTTPError) else None
            failure=FD/(k+'-failed-'+str(time.time_ns())+'.json')
            save_new(failure,dict(at=now(),task=k,manifest=binding,error=type(err).__name__,http=status,
                     retry_after=delay,detail=str(err)[:160] if isinstance(err,ValueError) else '',queue=start))
            print(k,status,type(err).__name__,flush=True)
            errors+=1
            if status not in (502,503,504) or delay or errors>=3:raise
        if len(saved) and len(saved)%100==0:print('received',len(saved),flush=True)
    check(all(sha(FD/'逐件'/(k+'.json'))==h for k,h in saved.items()),'readback')
    print(trial,save_new(trial/'结果.json',dict(binding=start,new=saved,errors=errors,eligible=False)),
          len(saved),errors,len(jobs)-len(done)-len(saved),flush=True)
if __name__=='__main__':
    p=ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    p.add_argument('--retry-id')
    a=p.parse_args()
    with external_output_lock(M/'机构持仓取证.lock'):run(a.fetch_limit,a.retry_id)
