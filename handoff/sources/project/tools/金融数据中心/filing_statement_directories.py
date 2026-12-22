"""Retrieve missing original EDGAR index pages for flagged and unflagged filings, under a frozen input."""
import argparse,time
from pathlib import Path
from center import guard,check,sha,read,M,V,external_output_lock,now
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_shift_indexes import RAW
from filing_flow_trace import REPORT as TRACE
from filing_statement_quarters import FREEZE as YEAR,REPORT as QTR
from filing_flow_xml import SCOPE
from filing_directory_match import POLICY as BASE
from filing_history import fetch
SCRIPT=Path(__file__)
OUT=WORK/'金额差异目录回查'/sha(SCRIPT)[:16]
BOUND=OUT/'范围.json'
INDEX=OUT/'全件.json'
POLICY=dict(BASE,范围='218 份金额线索原件与 48 份季度累计原件按申报号去重，覆盖计数相符及不符件。',
    失败恢复='默认离线。仅抓取缺少的官方目录，使用原有 SEC 限速及互斥锁。已失败件记录状态码和重试提示，先诊断再续。')
def config():
    check(sha(TRACE)=='34e443ce0dfb7c0da849501397497d64577f7617affe5fb6e87ec66bd72426a7' and
          sha(QTR)=='6ce89a86a1a01228349c0a863e4db1397c0ccf45a780d4bb7799ff5735f73ead' and
          sha(YEAR)==read(QTR)['source'] and sha(SCOPE)=='823f204724353ae2541874b5531a854202b8bbaabf90ae119df4b8c66b3f1f97','绑定')
    orig=read(TRACE)['docs'];docs={k:v['ref'] for k,v in orig.items()};tasks=read(SCOPE)['tasks']
    for k,v in read(QTR)['files'].items():
        check(docs.get(k,v)==v,'交集')
        docs[k]=v;tasks[k]=read(YEAR)['tasks'][k]
    check(len(docs)==252 and docs.keys()==tasks.keys(),'原件分母')
    keys=sorted(docs,key=lambda k:(k in orig and orig[k]['declared']==orig[k]['actual'], k not in orig or orig[k]['declared']<=orig[k]['actual'],k))
    return dict(program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,plan=sha(PLAN),source=sha(TRACE),quarters=sha(QTR),
        tasks=tasks,docs=docs,order=keys,paths={k:str(Path(docs[k]['path']).with_name(k+'-index.htm')) for k in keys},eligible=False)
def run(n):
    guard(OUT,3<<30)
    c=config()
    OUT.mkdir(exist_ok=True,parents=True)
    key=save_new(BOUND,c)
    started=0;verified={}
    for k in c['order']:
        p=Path(c['paths'][k])
        rec=p.with_suffix('.htm.json')
        rel=str(p.relative_to(RAW))
        f=p.with_name(k+'.txt')
        check(sha(f)==c['docs'][k]['digest'] and sha(f.with_suffix('.txt.json'))==c['docs'][k]['source'],'原件')
        if not p.exists():
            if started>=n or list(OUT.glob(k+'-failed-*.json')):continue
            check(not rec.exists() and not p.with_suffix('.part').exists(),'中断件')
            started+=1
            try:
                time.sleep(.65)
                fetch(rel)
            except Exception as exc:
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),key=k,binding=key,kind=type(exc).__name__,
                      code=getattr(exc,'code',None),retry_after=getattr(exc,'headers',{}).get('Retry-After')))
                raise
        meta=read(rec)
        raw=p.read_bytes()
        check(sha(p)==meta['sha256'] and len(raw)==meta['bytes'] and meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel
              and (k+'.txt').encode() in raw and raw.count(b'<table')==raw.count(b'</table>')>0
              and (raw.rstrip().lower().endswith(b'</html>') or raw.rstrip().endswith(b'<!-- END FILER DIV -->\n</div>')),'目录 '+k)
        verified[k]=dict(path=str(p),hash=sha(p),receipt=sha(rec))
        if len(verified)%20==1:print(len(verified),k,flush=True)
    if len(verified)==252:
        check(config()==c,'绑定')
        print(save_new(INDEX,dict(scope=key,files=verified,eligible=False)))
    print('verified',len(verified),'missing',252-len(verified))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit
    check(0<=n<=252,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
