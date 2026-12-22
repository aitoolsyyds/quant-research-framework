"""Retrieve missing original EDGAR index pages for flagged and unflagged filings, under a frozen input."""
import argparse,time
from pathlib import Path
from center import guard,check,sha,read,M,V,external_output_lock,now
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_shift_review import FULL,SCOPE,POLICY as BASE
from filing_shift_resume import COMPLETE,FILES,RAW
from filing_history import fetch
SCRIPT=Path(__file__)
OUT=WORK/'期间原件目录'/sha(SCRIPT)[:16]
BOUND=OUT/'范围.json'
INDEX=OUT/'全件.json'
POLICY=dict(BASE,目标='逐件核对申报头、官方目录与实际封装中的主文件、附件及登记时间，同时覆盖未报警件。',
  范围='全部176件。申报头或主体存在差异的文件先取，优先级不改变样本。无参只读核验，限流、拒绝和下载失败停止并另记。')
def config():
    check(sha(COMPLETE)=='9c881b2877e03d05a55c8ec2675926a9bf56909cf01889b6a78db29e95a728b6'
      and read(COMPLETE)['files']==sha(FILES) and sha(FULL)=='cb8872316040c458f1529e9839ce40c2d45e87e30c99e3ce1f6524edaf1b30b8'
      and read(FULL)['scope']==sha(SCOPE)==read(FILES)['binding'],'源件')
    cfg=read(FULL)['items'];docs=read(FILES)['files']
    check(len(cfg)==176 and cfg.keys()==docs.keys() and all(cfg[k]['file']==v for k,v in docs.items()),'原件清单')
    keys=sorted(cfg,key=lambda k:('timestamp' not in cfg[k]['flags'],not cfg[k]['flags'],k))
    old=OUT.parent/'c0af083ff4156eff/范围.json'
    check(sha(old)=='a4b7247ea9c8506e1ade894a15cc52fe4a331d0fdda6f558304466d90a7900ba' and read(old)['order']==keys,'目录队列')
    return dict(previous=sha(old),program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,plan=sha(PLAN),source=sha(FULL),proof=sha(COMPLETE),
       order=keys,paths={k:str(Path(docs[k]['path']).with_name(k+'-index.htm')) for k in keys},eligible=False)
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
    if len(verified)==176:
        check(config()==c,'绑定')
        print(save_new(INDEX,dict(scope=key,files=verified,eligible=False)))
    print('verified',len(verified),'missing',176-len(verified))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit
    check(0<=n<=176,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
