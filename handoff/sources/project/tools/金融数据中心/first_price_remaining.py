"""Collect the remaining positive-report cohort, keeping all earlier frozen cohorts untouched."""
import argparse
import time
from collections import Counter
from pathlib import Path
from urllib.error import HTTPError
from center import M,V,read,guard,check,sha,now,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from first_price_filings import REPORT
from first_price_filings_check import PROOF
from first_price_documents import target, verify, RAW, fetch, public, POLICY as BASE
from first_price_reconcile import DOCUMENT
SCRIPT=Path(__file__)
OUT=WORK/'首日其余正量申报原件'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='查同码已占区间与只有监管正量的全部未决案例，区分单位、类股、发行人变动和历史报价缺失。',
    范围='已核 117 个观察日候选正量中除首次七条和后续 36 个重点案例之外的 74 个。沿用相同日期窗口和表单范围，无目标表单仍保留。',
    判断规则='按永久号及候选主体取证，同一 CIK 不代表同一证券。无行情或无申报均不能反证当日未成交。',
    独立验收='按两批 SEC 索引、逐件原始申报头和证书、证券及变动日、同码反例检查。下载凭证不证明交易或股价正确。')
def scope():
    check(sha(PROOF)=='bb7e334d54bdc2b04c580884aa2a3772fc1aa30314ffa6a32e01eaf6e6d06406'
        and sha(REPORT)==read(PROOF)['source'] and read(PROOF)['plan']==sha(PLAN)
        and sha(DOCUMENT)=='70a26412877f960308fe7681879a5af942dd72c5df0b832dd21de7ac7a8c937d','索引')
    src=read(REPORT)
    ids={x['id'] for x in read(DOCUMENT)['records'] if x['day']['states']['symbol']=='POSITIVE'
        and (x['prior'] or x['day']['kibot']!='POSITIVE')}
    selected=[x for x in src['records'] if x['report']=='POSITIVE' and not x['priority'] and x['previous'] is None]
    check({r['id'] for r in selected}==ids and len(ids)==74 and sum(bool(x['prior']) for x in selected)==38,'分母')
    rows=src['tasks']
    tasks={}
    for c in selected:
        for key in c['files']:
            if rows[key]['form'] in ('CERT','8-K','8-K/A','6-K','6-K/A'):
                tasks.setdefault(key,[]).append(c['id'])
    check(len(tasks)==178 and all(2000<rows[k]['size']<30000000 for k in tasks),'原件数')
    return rows,dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,source=sha(REPORT),
        manifest=sha(PROOF),signals=sha(DOCUMENT),policy=POLICY,ids=sorted(ids),tasks=tasks,
        helpers={k:sha(SCRIPT.with_name(k+'.py')) for k in ('first_price_documents','symbol_filings','filing_history','issuer_basis')})
def run(limit):
    guard(OUT,4<<30)
    rows,cfg=scope()
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(OUT/'原件范围.json',cfg)
    groups=cfg['tasks']
    attempted=failures=0
    docs={}
    for k in sorted(groups,key=lambda k:(rows[k]['form']!='CERT',k)):
        row=rows[k]
        f,url=target(row)
        if not f.exists():
            if attempted>=limit or list(OUT.glob(k+'-failed-*.json')):
                continue
            guard(f,3<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.txt.json' if f.suffix=='.txt' else '.json').exists(),'暂存件')
            time.sleep(1.1)
            attempted+=1
            try:
                if f.suffix=='.pdf':
                    public(f.name,url)
                else:
                    fetch(str(f.relative_to(RAW)))
            except Exception as e:
                code=getattr(e,'code',None)
                delay=e.headers.get('Retry-After') if isinstance(e,HTTPError) else None
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(binding=binding,key=k,at=now(),status=code,retry=delay,error=type(e).__name__))
                print(k,code,type(e).__name__,flush=True)
                failures+=1
                if code not in (502,503,504) or delay or failures>=3:
                    raise
                continue
        failures=0
        docs[k]=verify(f,url,row)
        if len(docs)%10==0:print(len(docs),k,flush=True)
    check(scope()[1]==cfg,'版本漂移')
    print(len(docs),len(groups),attempted,Counter(rows[k]['form'] for k in docs),flush=True)
    for group in ('CERT','EVENT'):
        ids={k for k in groups if (rows[k]['form']=='CERT')==(group=='CERT')}
        if ids<=docs.keys():
            p=OUT/(group+'.json')
            print(p,save_new(p,dict(binding=binding,docs={k:docs[k] for k in sorted(ids)},eligible=False)),flush=True)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit
    check(0<=n<=178,'请求范围')
    with external_output_lock(M/'机构持仓取证.lock'):
        run(n)
