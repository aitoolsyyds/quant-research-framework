"""Acquire full SEC submissions for all three pre-merger discrepancy groups."""
import argparse,json,zipfile,time
from pathlib import Path
from collections import Counter
from center import M,V,guard,read,sha,check,now,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from decimal import Decimal
from merger_disclosures import REPORT as PRIOR,POLICY as BASE,R
from sec_snapshot import PACKAGE,RECEIPT
from symbol_filings import FIELDS,path,accepted,RAW,fetch
SCRIPT=Path(__file__)
OUT=WORK/'合并前财报差异申报'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
REPORT=OUT/'原件.json'
POLICY=dict(BASE,目标='按同一申报中毛利相同但资产不同、跨期毛利相同、原报资产不同三类特征取原件。',
 范围='覆盖筛查后1092个重述键全部三类触发，包含同键多份申报。未识别AR申报号的情况保留，不假设来源。',
 判断规则='优先同一份申报同时观察到的矛盾，独立记录每个期间与期末。原件只按CIK加申报号读取，不改名替换。',
 独立验收='同SEC提交索引核对申报日、头部、大小、时间、文档完整性，另查原表单位、期间和会计前身。')
def targets(d,r):
    items={tuple(x['key']):x for x in d['records']}
    pairs={tuple(y['mrq']):[tuple(k) for k in y['arq']] for y in d['pairs']}
    res={tuple(x['key']):x for x in r['results']}
    facts=r['facts']
    wanted={};claims=[]
    for k,ars in pairs.items():
        m=items[k];y=res[k]
        post={facts[i]['raw']['accn'] for i in y['gp_after']}
        linked=[i for i in y['end_matches'] if facts[i]['tag']=='Assets' and facts[i]['raw']['accn'] in post and
            facts[i]['unit']==m['currency'] and not facts[i]['raw'].get('start') and Decimal(facts[i]['raw']['val'])!=int(m['assets'])]
        codes={facts[i]['raw']['accn'] for i in linked}
        signals=[i for i in y['gp_after'] if facts[i]['raw']['accn'] in codes]
        different=[items[a]['possible_id'] for a in ars if items[a]['result']=='DIFFERENT_NUMBER']
        if not (linked or y['longer'] or different):continue
        accessions={facts[i]['raw']['accn'] for i in [*linked,*y['longer']]}|{items[a]['possible_id'] for a in ars if items[a]['possible_id']}
        for acc in sorted(accessions):
            check(wanted.setdefault(acc,m['cik'])==m['cik'],'注册号')
        claims.append(dict(key=list(k),assets=linked,gp=signals,longer=y['longer'],different=different,accessions=sorted(accessions)))
    return wanted,claims
def scope():
    check(sha(PRIOR)=='054a1c36f56379f156b5d266fc64ee808f1503cc9fd9aa67b240bff74e0e1ab2'
        and sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','来源')
    r=read(PRIOR)
    check(sha(R)==r['source'] and r['plan']==sha(PLAN),'计划')
    wanted,cases=targets(read(R),r)
    rows={}
    with zipfile.ZipFile(PACKAGE) as z:
        for cik in sorted(set(wanted.values())):
            member='CIK'+cik+'.json'
            rec=json.loads(z.read(member))
            check(int(rec['cik'])==int(cik),'注册号')
            for name in [member]+[p['name'] for p in rec['filings']['files']]:
                b=rec['filings']['recent'] if name==member else json.loads(z.read(name))
                for j,acc in enumerate(b['accessionNumber']):
                    if wanted.get(acc)!=cik:continue
                    check(acc not in rows and 2000<b['size'][j]<30000000,'原件范围')
                    rows[acc]=dict(cik=cik,ordinal=j,member=name,**{k:b[k][j] for k in FIELDS})
    check(len(cases)==20 and rows.keys()==wanted.keys() and len(rows)==34,'取件范围')
    return dict(program=sha(SCRIPT),source=sha(PRIOR),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,
        index=sha(RECEIPT),package=read(RECEIPT)['digest'],tasks=rows,claims=cases,eligible=False)
def run(limit):
    guard(OUT,4<<30)
    cfg=scope()
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(SCOPE,cfg)
    data={};started=0
    rows=cfg['tasks']
    print(len(rows),Counter(x['form'] for x in rows.values()),flush=True)
    for acc,row in sorted(rows.items(),key=lambda item:(not item[1]['form'].startswith('8-K'),item[1]['form'].startswith('424'),-int(item[1]['filingDate'].replace('-','')))):
        f=path(row)
        if not f.exists():
            if started>=limit:continue
            guard(f,3<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.txt.json').exists() and not list(OUT.glob(acc+'-failed*.json')),'待诊断 '+acc)
            time.sleep(1.1)
            started+=1
            try:fetch(str(f.relative_to(RAW)))
            except Exception as e:
                save_new(OUT/(acc+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),key=acc,binding=binding,
                    error=type(e).__name__,code=getattr(e,'code',None),delay=getattr(e,'headers',{}).get('Retry-After')))
                raise
        data[acc]=accepted(row)
        check(data[acc]['same_length'],'索引大小 '+acc)
        print(len(data),acc,flush=True)
    if len(data)==len(rows):
        check(scope()==cfg,'漂移')
        print(save_new(REPORT,dict(binding=binding,files=data,eligible=False)))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit
    check(0<=n<=30,'范围')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
