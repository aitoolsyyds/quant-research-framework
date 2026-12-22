"""Recover only missing EDGAR directory pages for filings with unresolved counts."""
import argparse,time
from collections import Counter
from pathlib import Path
from center import V,M,guard,sha,check,read,now,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from filing_usage_overlay import FINAL,DOCS
from filing_usage_documents import SCOPE
from filing_cross_precision import END,ATT
from filing_usage_archive import PROOF as TERMS
from filing_directory_match import POLICY as BASE
from filing_amendment_resume import retryable
from filing_history import fetch
from symbol_filings import RAW
SCRIPT=Path(__file__)
OUT=WORK/'引用差异目录原件'/sha(SCRIPT)[:16]
BIND=OUT/'分母.json'
INDEX=OUT/'索引页.json'
POLICY=dict(BASE,目标='按申报号核实既有原件的数量差异，保留声明、目录、原件与时间的独立状态。',范围='全部 511 件中未能解释附件数量的 70 件。与此前 1101 件和累计 115 件按申报号比对。',失败恢复='仅查缺失目录。限流或权限异常停止，传输失败登记后退避，累计最多三次，已存件必须核实原始摘要。')
def scope():
    prior=ATT/('封装复验-'+END)
    check(sha(FINAL)=='dc795c1ff84fa39fbf209c88d37bdcc4e5ce080c42b35750eb9282ab177a61b6' and
       sha(prior)=='dfc82aeaf0c27f1d65942ce4e8e7a5b8ef7e87a9b4a5234ee1ed724895970c6f' and
       sha(TERMS)=='3ecd7897c3a26c85976a38d61303adeb0bbeb8ad8fd836ed7457e259351067ef','前件')
    u=read(FINAL);v=read(prior);w=read(TERMS);tasks=read(SCOPE)['tasks']
    check(sha(SCOPE)==u['source'] and sha(PLAN)==u['plan'] and u['files'].keys()==tasks.keys(),'版本')
    rows={};others=Counter()
    for k,digest in u['files'].items():
        p=DOCS/(k+'.json');check(sha(p)==digest,'核验记录')
        d=read(p);a=d['attachment'];needs=a['state']=='REVIEW'
        check(needs==('ENVELOPE' in u['checks'].get(k,[])) and a['receipt']==d['raw']['receipt'],'分类')
        if not needs:others[a['state']]+=1;continue
        ref=a['receipt'];f=Path(ref['path'])
        check(sha(f)==ref['digest'] and sha(f.with_suffix('.txt.json'))==ref['source'] and f.name==k+'.txt','原件')
        if k in w['receipts']:check(ref==w['receipts'][k],'来源交集')
        rows[k]=dict(task=tasks[k],ref=ref,detail=digest,prior=k in v['files'],cumulative=k in w['receipts'])
    check(len(rows)==70 and len(rows)+sum(others.values())==511,'范围')
    return dict(policy=POLICY,program=sha(SCRIPT),source=sha(FINAL),scope=sha(SCOPE),previous=sha(prior),cumulative=sha(TERMS),
        plan=sha(PLAN),version=RULE,snapshot=V,rows=rows,other=dict(others),eligible=False)
def run(n):
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=scope();key=save_new(BIND,cfg);files={};count=0
    if n:check(not list(OUT.glob('停止-*.json')),'核实前次停止')
    for cycle in range(3):
        for k,row in sorted(cfg['rows'].items()):
            if k in files:continue
            p=Path(row['ref']['path']).with_name(k+'-index.htm');m=Path(str(p)+'.json');rel=str(p.relative_to(RAW))
            if not p.exists():
                if count>=n:continue
                fail=sorted(OUT.glob('网关-'+k+'-*.json'))
                if len(fail)!=cycle:continue
                if fail:
                    check(read(fail[-1])['binding']==key,'网络回执')
                    time.sleep(max(0,cycle*30-(time.time()-fail[-1].stat().st_mtime)))
                check(not p.with_suffix('.part').exists() and not m.exists(),'未提交件')
                count+=1;time.sleep(.7)
                try:fetch(rel)
                except Exception as exc:
                    retry=getattr(exc,'headers',{}).get('Retry-After');safe=bool(retryable(exc) and not retry)
                    dest=OUT/(('网关-' if safe else '停止-')+k+f'-{cycle+1}.json')
                    save_new(dest,dict(binding=key,at=now(),error=type(exc).__name__,code=getattr(exc,'code',None),retry=retry))
                    print(dest.name,flush=True)
                    if not safe:raise
                    continue
            r=read(m);raw=p.read_bytes()
            check(sha(p)==r['sha256'] and len(raw)==r['bytes'] and r['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and
              (k+'.txt').encode() in raw and raw.count(b'<table')==raw.count(b'</table>')>0,'目录 '+k)
            files[k]=dict(path=str(p),digest=sha(p),receipt=sha(m))
            if len(files)%10==0:print(len(files),flush=True)
    if files.keys()==cfg['rows'].keys():print(save_new(INDEX,dict(scope=key,files=files,eligible=False)))
    print(len(files),count,sorted(cfg['rows'].keys()-files.keys())[:5],flush=True)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);n=p.parse_args().fetch_limit
    check(0<=n<=210,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
