"""Flag top-seat raw observations for further investigation, without changing the trial."""
from collections import Counter
from fractions import Fraction as F
from tempfile import TemporaryDirectory
from pathlib import Path
from trial_v32 import TARGET,task_check,record,guard,external_output_lock,M,sha,read,write,csvfile,HERE,SRC
from verify_trial_v32 import rows
from center import check
import verify_trial_v32


def audit():
    task_check()
    rows_out=[]
    counts=Counter()
    sources={}
    for path in sorted(TARGET.glob('*/manifest.json')):
        doc=read(path)
        if doc['code']!=sha(HERE):continue
        folder=path.parent
        receipt=folder/('复算-'+sha(Path(verify_trial_v32.__file__))[:12]+'.json')
        check(read(receipt)['manifest']==sha(path) and all(sha(folder/k)==v for k,v in doc['files'].items()),'verification')
        sources[str(receipt)]=sha(receipt)
        inputs={r['永久ID']:r for r in rows(folder/'输入明细.csv')}
        dates=doc['days']
        short=doc['line']=='short'
        for key,board in doc['boards'].items():
            for r in rows(folder/(key+'-Top20.csv')):
                v=inputs[r['永久ID']]
                check(v['代码']==r['代码'] and v['风险']==r['风险'],'key')
                flags=[]
                move=''
                end=''
                if key!='gross_profit_assets':
                    series=[F(v[d]) if v[d] else None for d in dates]
                    changes=[(abs(b/a-1),b/a-1,d) for a,b,d in zip(series,series[1:],dates[1:]) if a and b]
                    if changes:
                        size,delta,end=max(changes)
                        move=round(float(100*delta),4)
                        if size>=F(1,2):
                            flags.append('单日波动至少50%' if short else '单月波动至少50%')
                            counts['daily' if short else 'monthly']+=1
                    if not all(series):flags.append('窗口不完整')
                    check(not v['待核事项'],'corporate action mismatch')
                if key in ('gross_profit_assets','equal_weight'):
                    check(v['毛利核对']==v['资产核对']=='EQUAL' and v['SEC申报编号'] and
                          v['申报日期']<doc['signal'] and F(v['总资产USD'])>0,'filing')
                    if F(v['毛利USD'])>F(v['总资产USD']):flags.append('年度毛利高于期末资产，核对业务口径')
                if '交易所状态' in r['风险']:counts['exchange']+=1
                if flags or r['风险']!='NATR14 未核实':counts['flagged']+=1
                rows_out.append([board['name'],doc['signal'],r['名次'],r['代码'],r['证券名称'],r['永久ID'],
                  r['风险'],'，'.join(flags) or '未触发附加提示',end,move,v['报告期'] if not short else '',
                  v['SEC申报编号'] if not short else '',v['待核事项'],'C 级试排，未独立确认市场数据'])
    check(len(rows_out)==100,'version scope')
    cols=['榜单','信号日','名次','代码','公司','证券ID','原风险提示','补充检查','最大绝对波动结束日','相邻行情变动%（长线按月，短线按日）','年报期末（如有）','SEC编号（如有）','事件','边界']
    name=TARGET/'前20逐股风险复核.csv'
    guard(name)
    with TemporaryDirectory(dir=TARGET) as d:
        temp=Path(d)/name.name
        csvfile(temp,[cols]+rows_out)
        if name.exists():check(sha(temp)==sha(name),'drift')
        else:temp.rename(name)
    result=dict(sources=sources,code=sha(Path(__file__)),records=len(rows(name)),unique_codes=len({r[3] for r in rows_out}),
         counts=dict(counts),sha256=sha(name),formal=False,scope='按席位计，50% 仅为人工复查提示，不用于改榜或判错。')
    out=TARGET/'前20风险复核.json'
    if not out.exists():write(out,result)
    check(read(out)==result,'saved')
    record('03',out)
    print(result['records'],result['unique_codes'],result['counts'])


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        audit()
