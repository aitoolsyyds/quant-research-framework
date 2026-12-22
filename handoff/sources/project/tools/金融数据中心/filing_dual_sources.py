"""Collect the complete set of simultaneous period and currency flags, not just the first diagnostic."""
import argparse,time,json,zipfile
from pathlib import Path
from collections import Counter
from center import guard,check,sha,M,V,read,external_output_lock,now
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from filing_overlap import REPORT as Z,POLICY as BASE
from sec_snapshot import PACKAGE,RECEIPT
from symbol_filings import RAW,path,accepted,fetch,FIELDS as SF
SCRIPT=Path(__file__)
OUT=WORK/'币种及期末并发取证'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
REPORT=OUT/'原件.json'
POLICY=dict(BASE,目标='核对期末与币种同时不同的全部记录，比较实际报表日、SEC季度归整日、名册币种与流量期间。',
 范围='7m 全量并发检查中位掩码同时含1和16的全部键，以申报号去重。不得按财务金额是否相同过滤。',
 输入='冻结金额分区、SEC全量申报索引、完整申报与附件。原值、重述、原申报期间及全部财务维度隔离。',
 判断规则='注册号、申报号、报告期、登记日、表单与提交索引一致后才定位。主文件、财务附件、标签及完整申报分开验证。未证实历史币种和对应主体前不改金额。',
 失败恢复='逐件单写并按原文件校验恢复。超限或拒绝立即停止，保留成功回执。旧件不得覆盖。')
def locate(keys):
    tasks={}
    with zipfile.ZipFile(PACKAGE) as z:
        for cik in sorted({x['cik'] for x in keys.values()}):
            m='CIK'+cik+'.json'
            doc=json.loads(z.read(m))
            check(int(doc['cik'])==int(cik),'CIK')
            for member in [m]+[x['name'] for x in doc['filings']['files']]:
                r=doc['filings']['recent'] if member==m else json.loads(z.read(member))
                for j,k in enumerate(r['accessionNumber']):
                    if k not in keys:continue
                    x=keys[k]
                    check(k not in tasks and x['cik']==cik and x['date']==r['filingDate'][j] and x['original_form']==r['form'][j] and x['reportperiod']==r['reportDate'][j],'归属 '+k)
                    tasks[k]=dict(member=member,ordinal=j,cik=cik,**{f:r[f][j] for f in SF})
    check(tasks.keys()==keys.keys(),'范围')
    return tasks

def scope():
    check(sha(Z)=='59e696ee4d6889a6a16b0e75d2e5e2c636d9442a91182142bdfd3d157736103d' and
       sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','版本')
    z=read(Z)
    check(z['plan']==sha(PLAN) and all(sha(Path(f))==h for f,h in z['parts'].items()),'输入')
    expected=[x for x in z['overlap'] if x[6]&17==17]
    with connect() as db:
        db.read_parquet(list(z['parts']),hive_partitioning=False).create_view('amt')
        cur=db.execute("""select * from amt where unit<>currency and period<>replace(reportperiod,'-','')
            order by ticker,reportperiod,date,dimension,field""")
        fields=[s[0] for s in cur.description]
        rows=[dict(zip(fields,t)) for t in cur.fetchall()]
    check(sorted(x[:6]+x[7:] for x in expected)==sorted([v[{'primary':'result','accession':'possible_id'}.get(k,k)] for k in z['columns'] if k!='mask'] for v in rows),'双向复验')
    keys={x['possible_id']:x for x in rows}
    tasks=locate(keys)
    check(len(rows)==163 and len({tuple(x[:4]) for x in expected})==80 and len(tasks)==35 and
        all(2000<t['size']<30000000 for t in tasks.values()),'分母')
    return dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,source=sha(Z),
          index=sha(RECEIPT),package=read(RECEIPT)['digest'],tasks=tasks,rows=rows,eligible=False)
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
    check(0<=n<=35,'范围')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
