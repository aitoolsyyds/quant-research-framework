"""Freeze every filing in the affected families, including shared and earlier versions."""
import argparse,time,ssl
from datetime import datetime,timezone
from http.client import IncompleteRead
from urllib.error import URLError
from pathlib import Path
from center import M,V,guard,read,sha,check,external_output_lock,now
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from filing_amendment_attachments import PROOF as ATT, SCOPE as FS, SOURCE as PRIOR, POLICY as BASE
from filing_amendment_matrix import PAIRS
from filing_statement_siblings import locate,path,enumerate_groups,PACKAGE,retrieve,accepted,structure
from filing_amendment_resume import retryable
SCRIPT=Path(__file__)
OUT=WORK/'修订关联全版本'/sha(SCRIPT)[:16]
SCOPE=OUT/'冻结.json'
POLICY=dict(BASE,目标='对 317 件表单语境冲突，回查其原始锚点和同主体同期间同类申报的所有版本。',输入='申报索引归档及分卷、成对事实明细和实例检查。',输出='关联清单、实际取得的报送和摘要。',范围='309 个起始版本，308 组 660 份。优先修订标记假且金额变化，再覆盖全部变化及其余版本。',判断规则='独立按申报索引重建各组。锚点可能已是修订件，按实际接收时间排序，不凭文件名猜测先后。',失败恢复='仅补缺件。临时网关或传输失败按原地址延时重试，总计上限三次。限流、拒绝、结构或摘要异常立即停止。',完成条件='完整范围和各阶段的申报均有回执，语义和可用时点另验。')
def freeze():
    a=read(ATT);c=read(FS)
    check(sha(ATT)=='309bbb13f4a0d70637b0f53bb705d9c833b948abc6ce7ee68f4fe0a4a4d057d6' and
        a['source']==sha(PRIOR) and read(PRIOR)['binding']==sha(FS) and c['plan']==sha(PLAN)
        and c['archive']==sha(PACKAGE) and sha(PAIRS)=='5bc35b5177d5027b803e75a7fba64b30a552d333fdec1dce865b97bc23335cda','输入')
    anchor={v['acc']:v['cik'] for v in c['rows']}
    with connect() as db:
        db.read_parquet(str(PAIRS)).create_view('p')
        peers=db.execute('select distinct acc,cik,revised from p where acc in (select unnest(?)) order by 1,2,3',[sorted(anchor)]).fetchall()
    ids=dict(anchor);ids.update({k:i for _,i,k in peers})
    tasks,missing=locate([dict(cik=i,possible_id=k) for k,i in ids.items()])
    check(not missing and len(tasks)==len(ids)==660 and len(anchor)==309,'索引')
    siblings=enumerate_groups({k:tasks[k] for k in anchor},PACKAGE)
    groups={};tiers={}
    for acc in sorted(anchor):
        cohort={v[2] for v in siblings[acc]}
        after={k for k in cohort if tasks[k]['acceptanceDateTime']>tasks[acc]['acceptanceDateTime']}
        check(after=={k for u,_,k in peers if u==acc} and len(cohort-after-{acc})==int(acc=='0001393905-14-000184'),'前后版本 '+acc)
        groups[acc]=sorted(cohort,key=lambda k:(tasks[k]['acceptanceDateTime'],k))
        affected=[a['files'][k] for k in cohort if k in a['files'] and a['files'][k]['changed']]
        tiers[acc]=1 if any(t['flag']=='false' for t in affected) else 2 if affected else 3
    check(len(set(tuple(x) for x in groups.values()))==308 and groups['0001393905-14-000184']==groups['0001393905-14-000080'],'归属')
    order=list(dict.fromkeys(k for acc in sorted(groups,key=lambda u:(tiers[u],u)) for k in groups[acc]))
    sizes={str(i):len({k for u in groups if tiers[u]<=i for k in groups[u]}) for i in range(1,4)}
    check(sizes=={'1':20,'2':94,'3':660} and set(tasks)==set(order) and all(tasks[k]==v for k,v in c['tasks'].items()),'范围')
    return dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,archive=sha(PACKAGE),
        source=sha(ATT),facts=sha(FS),pairs=sha(PAIRS),tasks=tasks,groups=groups,tiers=tiers,sizes=sizes,order=order,eligible=False)
def run(tier,n):
    guard(OUT,9<<30);OUT.mkdir(parents=True,exist_ok=True)
    cfg=freeze();key=save_new(SCOPE,cfg);bind=key;count=0;files={}
    if n:check(not list(OUT.glob('停止-*')),'先核实故障')
    for i,k in enumerate(cfg['order'][:cfg['sizes'][str(tier)]],1):
        t=cfg['tasks'][k];f=path(t)
        failures=sorted(OUT.glob('网关-'+k+'-*.json'))
        while not f.exists() and count<n and len(failures)<3:
            if failures:
                last=read(failures[-1])
                check((last['code'] in (502,503,504) or last.get('temporary')) and not last.get('retry'),'重试条件')
                wait=(30*len(failures))-(datetime.now(timezone.utc)-datetime.fromisoformat(last['at'])).total_seconds()
                if wait>0:time.sleep(wait)
            guard(f,5<<30);check(not any(a.exists() for a in (f,f.with_suffix('.part'),f.with_suffix('.txt.json'))),'未获完整文件')
            count+=1
            try:
                retrieve(t,bind)
                check(accepted(t)['same_length'] and structure(f.read_bytes(),k),'新件')
                if count%5==0:print(count,k,flush=True)
                break
            except Exception as e:
                retry=getattr(e,'headers',{}).get('Retry-After');code=getattr(e,'code',None)
                reason=e.reason if isinstance(e,URLError) else e
                eof=isinstance(reason,ssl.SSLEOFError) and reason.reason=='UNEXPECTED_EOF_WHILE_READING'
                safe=retryable(e) and not retry
                dst=OUT/(('网关-' if safe else '停止-')+k+f'-{len(failures)+1}.json')
                save_new(dst,dict(at=now(),binding=bind,scope=key,kind=type(e).__name__,code=code,eof=eof,retry=retry,temporary=bool(safe),received=len(e.partial) if isinstance(e,IncompleteRead) else None))
                if not safe:raise
                failures.append(dst)
        if f.exists():
            ref=accepted(t)
            check(ref['same_length'] and structure(f.read_bytes(),k),'完整性')
            files[k]=ref
        if i in cfg['sizes'].values() and len(files)==i:
            doc=dict(scope=key,files=files,eligible=False)
            print(i,save_new(OUT/f'清单-{i}.json',doc),flush=True)
    print('范围',key,len(files),cfg['sizes'][str(tier)],'请求',count,flush=True)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--tier',type=int,choices=[1,2,3],required=True);p.add_argument('--fetch-limit',type=int,default=0)
    args=p.parse_args();check(0<=args.fetch_limit<=660,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(args.tier,args.fetch_limit)
