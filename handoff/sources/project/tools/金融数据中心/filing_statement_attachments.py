"""Cross-check official filing pages and embedded attachment manifests on the priority filing population."""
from collections import Counter
from pathlib import Path
from center import M,V,guard,external_output_lock,check,sha,read
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_statement_directories import BOUND,INDEX,POLICY as BASE
from filing_directory_match import compare
from filing_directory_check import inspect
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'金额差异附件对照'/sha(SCRIPT)[:16]
REPORT=OUT/'全件检查.json'
POLICY=dict(BASE,目标='核对 252 份完整申报、SEC 目录及展示附件，按申报号逐项计数与独立复查。头部与实件数相符时也检查目录是否缺失。',
 判断规则='逐件比对序号、类型、文件名和首件，附加的展示文件须有清单证据。公开目录或完整件与声明数量无法对上时保留未决，独立记录时钟。')
def run():
    guard(OUT,3<<30)
    cfg=read(BOUND);key=sha(BOUND)
    check(len(cfg['order'])==252 and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V,'范围')
    OUT.mkdir(exist_ok=True,parents=True)
    files={};summary=Counter();clocks=[];pending={};matrix=Counter()
    for k in cfg['order']:
        p=Path(cfg['paths'][k]);f=OUT/(k+'.json')
        if not p.exists():continue
        ref=cfg['docs'][k];t=cfg['tasks'][k]
        if not f.exists():
            h,_=parse(t,ref)
            check(all(h['checks'][a] for a in ('bytes','cik','accession','form','filed','primary')),'身份 '+k)
            v=compare(k,p,h)
            out=dict(binding=key,program=sha(SCRIPT),review=v,primary=h['primary'],header=h['checks'],eligible=False)
            save_new(f,out)
        doc=read(f);v=doc['review']
        check(doc['binding']==key and doc['program']==sha(SCRIPT) and v['raw']==ref['digest'] and v['source']==ref['source'],'前件')
        if v['state'] in ('MANIFEST_REVIEW','LISTING_CONFLICT'):
            pending[k]=v['state']
        else:
            state=inspect(k,p,v)
            if state=='COUNT_REVIEW':pending[k]=state
        if not v['header_agrees'] or not v['json_clock_agrees']:clocks.append(k)
        files[k]=sha(f);summary[v['state']]+=1
        matrix[('SAME' if v['declared']==v['container'] else 'DIFFERENT',v['state'])]+=1
        if len(files)%50==0:print(len(files),flush=True)
    print(len(files),summary,len(clocks),flush=True)
    if not INDEX.exists():return
    index=read(INDEX)
    check(index['scope']==key and files.keys()==index['files'].keys()==cfg['docs'].keys(),'完整')
    for k,r in index['files'].items():
        v=read(OUT/(k+'.json'))['review']
        check(r==dict(path=cfg['paths'][k],hash=v['page'],receipt=v['meta']),'页面')
    result=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,scope=key,index=sha(INDEX),counts=dict(summary),
        matrix=[[*k,n] for k,n in sorted(matrix.items())],files=files,pending=pending,clocks=clocks,eligible=False)
    print(save_new(REPORT,result),result['matrix']);check(read(REPORT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
