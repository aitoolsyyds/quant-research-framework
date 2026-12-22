"""Recover all three interim submissions by actual date for each 10-K with a flagged quarter."""
from pathlib import Path
from collections import Counter
import argparse,time
from datetime import date
from urllib.error import HTTPError
from center import M,V,read,sha,check,guard,external_output_lock,now
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from filing_statement_prior import REPORT as FIRST,TRACE,SCOPE,POLICY as BASE
from filing_flow_scan import REPORT as GRID
from filing_flow_resume import retrieve,structure,path,accepted,SCRIPT as DOWN
from filing_shift_sources import PACKAGE,RECEIPT,locate
SCRIPT=Path(__file__)
OUT=WORK/'原报四季合计所涉申报'/sha(SCRIPT)[:16]
FREEZE=OUT/'冻结.json'
REPORT=OUT/'原件.json'
POLICY=dict(BASE,目标='以对应的真实申报原文核实第四季度的列报和归属，检查跨财年标签的误配。',
 范围='全部入选的含单季差异的 10-K，12 个年度、各 3 个季度原件与年报。按实际期末、候选主体与证券键定位，禁止仅按财年拼接。',
 判断规则='年度结束前 311 日内 3 个先行季度的期末和各期原始申报，必须连续，相邻 75 至 105 日。主体、证券键、时间和表单均需核对。仅为同期间核对，不证明证券沿革或首次可用。',
 失败恢复='默认离线。限量取缺件，原件先核摘要；仅无等待指令的短暂上游网关错误最多尝试三次。限流、拒绝或残件停止取件，保留原始结果。')
def freeze():
    check(sha(FIRST)=='6b86221ca188e60b585c9dca0064ce178f12edaa1a8c1643d42d781a797bca3b' and
      sha(GRID)=='27f8d89a17e1cbfc6b1e64712f3218ffdcdc1a2a5070a4d1c267180cf41f5521' and
      all(sha(Path(p))==h for p,h in read(GRID)['files'].items()) and
      sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','依据')
    info=read(TRACE);docs=read(SCOPE)['tasks'];sets={};refs={}
    with connect() as db:
        db.read_parquet(list(read(GRID)['files']),hive_partitioning=False).create_view('w')
        batch=[x for x in info['fields'] if x['key'][1]=='ARQ' and docs[x['acc']]['form']=='10-K']
        for x in batch:
            code,_,day,end,item=x['key'];k=x['acc']
            if k in sets:
                sets[k]['items'].append(item);continue
            cur=db.execute("""select dimension,date,reportperiod,fiscalperiod,cik,acc,original_form,currency,ticker,security_id,
               max(ar) filter(item='revenue') revenue,max(ar) filter(item='cor') cor,max(ar) filter(item='gp') gp
               from w where ticker=? and security_id=? and cik=? and reportperiod::date between ?::date-311 and ?::date
               and (dimension='ARQ' or (dimension='ARY' and reportperiod=?)) group by all order by reportperiod,dimension""",
               [code,x['security_id'],x['cik'],end,end,end])
            cols=[s[0] for s in cur.description]
            rows=[dict(zip(cols,t)) for t in cur.fetchall()]
            check([r['dimension'] for r in rows]==['ARQ']*4+['ARY'] and
               [r['original_form'] for r in rows]==['10-Q']*3+['10-K']*2 and all(r['currency']=='USD' for r in rows)
               and rows[3]['acc']==rows[4]['acc']==k and rows[3]['date']==rows[4]['date']==day,'分期 '+code)
            for a,b in zip(rows[:3],rows[1:4]):
                check(75<=(date.fromisoformat(b['reportperiod'])-date.fromisoformat(a['reportperiod'])).days<=105
                  and a['date']<b['date'] and a['date']>=a['reportperiod'],'连续性')
            for r in rows[:4]:
                check(r['acc'] and r['acc'] not in refs,'冲突');refs[r['acc']]=r
            sets[k]=dict(rows=rows,items=[item],code=code,labels=[r['fiscalperiod'] for r in rows[:4]])
    tasks,missing=locate([dict(cik=r['cik'],possible_id=k) for k,r in refs.items()])
    check(len(sets)==12 and len(refs)==len(tasks)==48 and not missing,'缺件')
    for k,r in refs.items():
        t=tasks[k]
        check((t['form'],t['reportDate'],t['filingDate'],t['cik'])==(r['original_form'],r['reportperiod'],r['date'],r['cik']),'提交索引 '+k)
    order=sorted(tasks,key=lambda k:(refs[k]['ticker']!='UNXLQ',tasks[k]['size'],k))
    return dict(version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,program=sha(SCRIPT),source=sha(FIRST),trace=sha(TRACE),
        grid=sha(GRID),archive=sha(PACKAGE),retrieval=sha(DOWN),groups=sets,tasks=tasks,order=order,eligible=False)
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
    if len(files)==48:
        result=dict(source=key,files=files,version=RULE,plan=sha(PLAN),snapshot=V,eligible=False)
        print(save_new(REPORT,result));check(read(REPORT)==result,'回读')
    print(key,len(files),n)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);n=p.parse_args().fetch_limit
    check(0<=n<=108,'请求')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
