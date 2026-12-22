"""Freeze the comparison filings needed for three explicit unit discrepancies."""
from pathlib import Path
import argparse,time,json,zipfile
from urllib.error import HTTPError
from center import M,V,read,sha,check,guard,external_output_lock,now
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_statement_positions_check import PROOF,TRACE,POLICY as BASE
from filing_period_index import source
from filing_flow_resume import retrieve,structure,path,accepted,SCRIPT as DOWN
from filing_shift_sources import PACKAGE,locate
SCRIPT=Path(__file__)
OUT=WORK/'单位冲突版本核对'/sha(SCRIPT)[:16]
FREEZE=OUT/'冻结.json'
REPORT=OUT/'原件.json'
POLICY=dict(BASE,目标='原件正文支持标签口径的 RVM、VIVS、PKST 三处。按 SEC 同一事实标识和报告区间回查全部同单位后续申报，不用后报代替原始金额。',
 范围='限定已有 Companyfacts 归档收录的无维度美元原科目，缺少比较列不视为证明没有修订。')
def freeze():
    check(sha(PROOF)=='2810e1297a5fd1156185e0c0303f92db66feb58fdaa225686762b2f1eedad72e' and
      sha(source)=='5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e','版本')
    d=read(TRACE);refs={};nums=sorted(int(n) for n,c in read(PROOF)['items'].items() if c.get('agrees')=='TAG')
    check(nums==[192,248,271],'范围')
    with zipfile.ZipFile(source) as z:
        for n in nums:
            v=d['fields'][n];c=v['cik']
            data=json.loads(z.read('CIK'+c+'.json'))
            for f in data['facts']['us-gaap'][v['tag']]['units']['USD']:
                if f.get('start')!=v['begin'] or f['end']!=v['key'][3]:continue
                k=f['accn'];check(k not in refs,'同件重复')
                refs[k]=dict(cik=c,ordinal=n,fact=f,original=k==v['acc'])
    tasks,missing=locate([dict(cik=r['cik'],possible_id=k) for k,r in refs.items()])
    check(len(tasks)==7 and sum(r['original'] for r in refs.values())==3 and not missing,'缺件')
    for k,r in refs.items():
        t=tasks[k]
        check((t['form'],t['filingDate'],t['cik'])==(r['fact']['form'],r['fact']['filed'],r['cik']),'申报索引')
    return dict(version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,program=sha(SCRIPT),source=sha(PROOF),trace=sha(TRACE),
        facts=sha(source),archive=sha(PACKAGE),retrieval=sha(DOWN),groups=refs,tasks=tasks,order=sorted(tasks),eligible=False)
def run(limit):
    guard(OUT,5<<30);cfg=freeze()
    OUT.mkdir(exist_ok=True,parents=True)
    key=save_new(FREEZE,cfg);files={};n=0
    if limit:check(not list(OUT.glob('*-停止.json')),'待核失败')
    for k in cfg['order']:
        r=cfg['tasks'][k];f=path(r)
        if not f.exists():
            for attempt in range(len(list(OUT.glob(k+'-网关-*.json'))),3):
                if n>=limit:break
                if attempt:time.sleep(attempt*10)
                n+=1
                try:retrieve(r,key);break
                except Exception as e:
                    err=dict(at=now(),key=k,binding=key,reason=type(e).__name__,code=getattr(e,'code',None),
                     retry=getattr(e,'headers',{}).get('Retry-After'),message=str(e)[:130])
                    if isinstance(e,HTTPError) and e.code in (502,503,504) and err['retry'] is None and not f.with_suffix('.part').exists():
                        save_new(OUT/(k+'-网关-'+str(attempt)+'.json'),err);continue
                    save_new(OUT/(k+'-停止.json'),err);raise
        if not f.exists():continue
        ref=accepted(r);check(ref['same_length'] and structure(f.read_bytes(),k),'原件')
        files[k]=ref
        if len(files)%8==0:print(len(files),n,flush=True)
    if len(files)==7:
        result=dict(source=key,files=files,version=RULE,plan=sha(PLAN),snapshot=V,eligible=False)
        print(save_new(REPORT,result));check(read(REPORT)==result,'回读')
    print(key,len(files),n)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);n=p.parse_args().fetch_limit
    check(0<=n<=21,'请求')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
