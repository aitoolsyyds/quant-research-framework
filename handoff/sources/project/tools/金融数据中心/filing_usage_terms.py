"""Validate the original cumulative and previous-period facts for all same-cumulative version bridges."""
import argparse,hashlib,time
from datetime import datetime,timezone
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,guard,check,read,sha,external_output_lock,now
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_usage_bridge_check import PROOF as AUDIT,BRIDGE,SCOPE,POLICY as BASE
from filing_cross_period import locate,reference,path,retrieve,retryable,PACKAGE
from filing_cross_documents import inspect_one
SCRIPT=Path(__file__)
OUT=WORK/'累计差额原件逐项取证'/sha(SCRIPT)[:16]
BIND=OUT/'原件范围.json'
POLICY=dict(BASE,目标='逐件核实所有同一累计金额配不同前段后能复现 AR 与 MR 的情况。',范围='26 个锚点的全部 73 组金额，按不同申报与原始位置核对，分开计算使用时序。',失败恢复='只补缺失，临时网络失败最多三次，遇权限拒绝或限流即停。未取得及不可读者保留。',完成条件='逐原始位置复算 XML 与归档金额、日期、单位和接收时刻。不同版本不能假定当期同时可见。')
def freeze():
    audit=read(AUDIT);rows=read(BRIDGE)['rows'];cfg=read(SCOPE)
    check(sha(AUDIT)=='75a23d1b16e095e0bba8a44e21b142040d778570f974d16f896e948b30b337cd' and
       sha(BRIDGE)==audit['bridge'] and sha(SCOPE)==read(BRIDGE)['source'] and sha(PACKAGE)==cfg['archive'] and sha(PLAN)==cfg['plan'],'范围')
    issuers={};facts={};groups=[]
    for j,c,ar,mr in audit['same_cumulative']:
        a=cfg['anchors'][j];by={z['pos']:z for z in rows[j]['series']}
        for pos in [c,*ar,*mr]:
            x=by[pos];k=x['acc'];check(issuers.setdefault(k,a['cik'])==a['cik'],'主体')
            facts[f'{j}_{pos}']=dict(rid=f'{j}_{pos}',ns=a['ns'],tag=a['tag'],begin_day=x['start'],reportperiod=x['end'],
                currency=a['currency'],raw_value=x['value'],candidate=x['value'],acc=k,form=x['form'],filed=x['filed'])
        groups.append([j,c,ar,mr])
    tasks,missing=locate([dict(cik=c,possible_id=k) for k,c in issuers.items()])
    check(not missing and len(tasks)==115 and len(groups)==73,'索引')
    for x in facts.values():
        t=tasks[x['acc']]
        check(t['filingDate']==x['filed'] and t['form'] in (x['form'],x['form']+'/A'),'申报版本')
    return dict(program=sha(SCRIPT),source=sha(AUDIT),scope=sha(SCOPE),policy=POLICY,snapshot=V,plan=sha(PLAN),version=RULE,
        tasks=tasks,facts=facts,groups=groups,eligible=False)
def run(n):
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=freeze();binding=save_new(BIND,cfg);tasks=cfg['tasks'];requests=defaultdict(list)
    for item in cfg['facts'].values():requests[item['acc']].append(item)
    keys=sorted(tasks,key=lambda k:(tasks[k]['cik']!='0001807887',tasks[k]['size'],k))
    if n:check(not list(OUT.glob('停止-*')),'先查停止记录')
    count=0;files={};statuses={};flags={};pending=[k for k in keys if not path(tasks[k]).is_file()]
    print(binding,len(pending),len(requests),len(cfg['facts']),flush=True)
    for cycle in range(3):
        for k in keys:
            if k in files:continue
            t=tasks[k];f=path(t)
            if not f.is_file():
                if count>=n:continue
                prior=sorted(OUT.glob('网关-'+k+'-*.json'))
                if len(prior)!=cycle:continue
                check(not f.with_suffix('.part').exists() and not f.with_suffix('.txt.json').exists(),'残件')
                if prior:
                    last=read(prior[-1]);check(last['temporary'] and last['binding']==binding,'重试')
                    wait=30*cycle-(datetime.now(timezone.utc)-datetime.fromisoformat(last['at'])).total_seconds()
                    if wait>0:time.sleep(wait)
                count+=1
                try:retrieve(t,binding)
                except Exception as e:
                    retry=getattr(e,'headers',{}).get('Retry-After');safe=bool(retryable(e) and not retry)
                    p=OUT/(('网关-' if safe else '停止-')+k+f'-{cycle+1}.json')
                    save_new(p,dict(at=now(),binding=binding,temporary=safe,kind=type(e).__name__,code=getattr(e,'code',None),retry=retry))
                    print(p.name,type(e).__name__,flush=True)
                    if not safe:raise
                    continue
            ref=reference(t);dest=OUT/(k+'.json')
            if not dest.exists():
                d=inspect_one(k,t,ref,requests[k]);d.update(source=binding);save_new(dest,d)
            d=read(dest);check(d['source']==binding and d['receipt']==ref,'文件')
            by={r['rid']:r['status'] for r in d['results']}
            if d['state']=='READ':check(set(by)=={v['rid'] for v in requests[k]},'证据')
            for v in requests[k]:statuses[v['rid']]=by.get(v['rid'],d['state'])
            if d['flags']:flags[k]=d['flags']
            files[k]=sha(dest)
            if len(files)%20==0:print(len(files),flush=True)
    for i in cfg['facts']:statuses.setdefault(i,'PENDING')
    summary=Counter(statuses.values());check(statuses.keys()==cfg['facts'].keys(),'原件位置')
    suffix=hashlib.sha256('\n'.join(sorted(files)).encode()).hexdigest()[:16]
    p=OUT/f'累计原件-{len(files)}-{suffix}.json'
    obj=dict(program=sha(SCRIPT),source=binding,plan=sha(PLAN),snapshot=V,version=RULE,files=files,flags=flags,states=statuses,
       counts=dict(summary),pending=sorted(tasks.keys()-files.keys()),eligible=False,applied=0)
    print(p.name,save_new(p,obj),summary,count,flush=True);check(read(p)==obj,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit;check(0<=n<=345,'次数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
