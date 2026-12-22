"""Pair merger periods with the complete quarterly and annual filing inventory and closing reports."""
import argparse,json,zipfile,time
from pathlib import Path
from collections import Counter
from center import M,V,guard,read,sha,check,now,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from version_alias_impact import REPORT as PRIOR,POLICY as BASE
from sec_snapshot import PACKAGE,RECEIPT
from symbol_filings import FIELDS,path,accepted,RAW,fetch
SCRIPT=Path(__file__)
OUT=WORK/'换码与合并会计原件'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
REPORT=OUT/'原件.json'
POLICY=dict(BASE,目标='查两家已完成换码的合并前后主体差异、报告期、金额单位及财报归属。',
 范围='注册主体2016221和2000775的全部10-K、10-Q及修订，2026年11月起至索引截止所有8-K系列含12B，以及两份最终合并招股文件。',
 判断规则='按SEC原档、登记主体、版本和申报号逐份定位。8-K系列使用前缀，禁止漏掉8-K12B。主档只确定证据搜寻范围，不自动认定连续性。',
 失败恢复='只读复用每件完整申报。临时件、拒绝、限流或响应失败停止，已记失败件单独诊断，禁止无条件重取。',
 独立验收='二次解析原始包、SEC索引和申报时间，逐项核实完整件和缺口。未出现不能视作无披露。')
def scope():
    check(sha(PRIOR)=='666c83d0e6d7dda42db4370677ad2f399d7f322df378a661057abb43268f67d6'
      and read(PRIOR)['plan']==sha(PLAN) and sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','来源')
    rows={}
    with zipfile.ZipFile(PACKAGE) as z:
        for cik in ['0002016221','0002000775']:
            member='CIK'+cik+'.json'
            a=json.loads(z.read(member))
            check(int(a['cik'])==int(cik) and not a['filings']['files'],'主索引')
            b=a['filings']['recent']
            for j,acc in enumerate(b['accessionNumber']):
                form=b['form'][j]
                if form in ('10-K','10-Q','10-K/A','10-Q/A') or (form.startswith('8-K') and b['filingDate'][j]>='2026-11-01') or acc in ('0001213900-26-106542','0001829126-26-010292'):
                    check(acc not in rows and 2000<b['size'][j]<30000000,'范围 '+acc)
                    rows[acc]=dict(cik=cik,ordinal=j,member=member,**{k:b[k][j] for k in FIELDS})
    check(sum(x['form'].startswith('10-') for x in rows.values())==23 and '0001213900-26-124598' in rows,'应有报表')
    return dict(program=sha(SCRIPT),source=sha(PRIOR),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,
        index=sha(RECEIPT),package=read(RECEIPT)['digest'],tasks=rows,eligible=False)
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
