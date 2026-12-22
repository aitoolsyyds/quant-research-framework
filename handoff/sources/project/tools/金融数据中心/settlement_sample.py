"""Read the fixed primary filing sample only. No automatic network use or payment inference."""
from pathlib import Path
import sys,time,re
from center import M,V,check,guard,read,sha,external_output_lock,now
from governance import PLAN,RULE,WORK
from evidence import save_new
from settlement_index_check import REPORT,PROOF,VERSION,POLICY as BASE
from symbol_filings import RAW,fetch
SCRIPT=Path(__file__)
OUT=WORK/'V2.2终止事件核查'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
RECEIPT=OUT/'主件.json'
POLICY=dict(BASE,目标='按固定风险样本取证现金、股份、混合、选择权及供应商无对价项目。',
 范围='按原始样本选择回执取十个主件。不扩展到未选择申报。',
 失败恢复='逐个原件和回执可复用，默认只读。取件失败保留原因，不盲重试。')
def scope():
    check(sha(PROOF)=='2c16375a08c8056531028a26634e09f6707291815b829a50fb78438abf56312f' and
          sha(REPORT)==read(PROOF)['source'] and not read(PROOF)['differences'],'原始依据')
    targets={}
    for row in read(REPORT)['selection']['rows']:
        sid,day,kind,cik,acc,primary,n,ticker=row
        check([acc,n] in read(PROOF)['links'][sid] and re.fullmatch(r'[\w.-]+\.htm',primary),'文件')
        targets[ticker]=dict(key=row,relative='/'.join([str(int(cik)),acc.replace('-',''),primary]))
    check(len(targets)==10,'样本')
    return dict(program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),manual=VERSION,policy=POLICY,
       source=sha(PROOF),targets=targets,eligible=False)
def run(download=False):
    guard(OUT,4<<30)
    cfg=scope();OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(SCOPE,cfg)
    files={}
    for ticker,v in cfg['targets'].items():
        rel=v['relative']
        f=RAW/rel;receipt=f.with_suffix('.htm.json')
        if not f.exists():
            check(download,'原件尚未取得 '+ticker)
            check(not receipt.exists() and not f.with_suffix('.part').exists() and not list(OUT.glob(ticker+'-failure-*')),'先查遗留')
            guard(f,3<<30)
            time.sleep(.6)
            try:fetch(rel)
            except Exception as e:
                save_new(OUT/(ticker+'-failure-'+str(time.time_ns())+'.json'),dict(at=now(),binding=binding,
                    error=type(e).__name__,status=getattr(e,'code',None),delay=getattr(e,'headers',{}).get('Retry-After')))
                raise
        item=read(receipt)
        check(item['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and item['sha256']==sha(f)
            and f.stat().st_size==item['bytes'] and b'</html>' in f.read_bytes().lower(),'原文 '+ticker)
        files[ticker]=dict(path=str(f),hash=sha(f),receipt=sha(receipt),url=item['url'])
        print(ticker,f.stat().st_size,flush=True)
    print(save_new(RECEIPT,dict(binding=binding,files=files,eligible=False)))
if __name__=='__main__':
    check(sys.argv[1:] in ([],['--fetch']),'mode')
    with external_output_lock(M/'SEC新增历史包.lock'):run(bool(sys.argv[1:]))
