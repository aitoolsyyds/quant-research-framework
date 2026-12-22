"""Read-only comparison of attribution and existing cost sensitivities."""
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha
from verify_returns_v40 import X
from drift_v40 import OUT as D
from style_v40 import OUT as S
from pathlib import Path
from tempfile import TemporaryDirectory
from statistics import mean
import csv
CODE=Path(__file__).resolve()
OUT=X/('选股与成本-'+sha(CODE)[:12])
NOTE='仅检验开发段内对单个年份和费用假设的敏感性。保留原有相邻期权重，不将断开的年份拼成新策略。'
def run(db,td):
    pins={}
    for folder,digest in [(S,'bc5970dd3017be31bc408a4437fe28117a4d7fbd5fafb229d50142108d808342'),
         (D,'4649fb7d189296cca42acebb56d6314880a4aa0d08159a33b55ac79cc9e3519f')]:
        f=folder/'复验.json'
        check(sha(f)==digest,f)
        pins[str(f)]=digest
        for file,h in read(f)['files'].items():
            check(sha(folder/file)==h,file)
            pins[str(folder/file)]=h
    def rows(f):
        with f.open() as stream:return list(csv.DictReader(stream))
    series=rows(D/'逐期权重漂移.csv')
    summary={(r['scope'],r['method']):r for r in rows(D/'分段净贡献区间.csv') if r['segment']=='全段'}
    by_month={(r['scope'],r['method'],r['d']):r for r in rows(S/'逐月归因.csv') if r['control']=='joint_liquidity'}
    controls={(r['scope'],r['method']):r for r in rows(S/'归因汇总.csv') if r['control']=='joint_liquidity'}
    check(len(by_month)==420 and len(controls)==6 and len(summary)==10 and len(series)==6452,'input counts')
    names=dict(cm='动量',cg='毛利／总资产',eq='等权组合',up_r='短线追涨',down_r='短线反转')
    report=['# 五种选股方法的结果能否经得起成本和年份变化',
        '2015–2020 年开发段 · 70 个月、1,508 个交易日 · C 级研究 · 2021 年起未打开',
        '原定前 20 只没有一项在两档费用压力情景下都保持正的平均已知贡献差。放宽到前 20% 后，毛利／总资产与等权组合有进一步研究价值。前 20% 是看过结果后的探索，不能替换原规则。',
        '所有数字都是相对同期可评分股票等权对照的差，单位为百分点。前三行为每月平均，短线为每日平均。两边都保留缺失权重，已知贡献不含未核价格与权益。它们不能代表完整总回报。']
    out=[]
    def fmt(x):return f'{x:+.3f}'
    def span(a,b):return fmt(a)+' 至 '+fmt(b)
    for scope,title in [('top20','原定前 20 只'),('fifth','事后探索的前 20%')]:
        report.extend(['## '+title,'### 两侧均计换手成本',
         '费用按单边成交额收取，含可估现金分红和价格变化后的权重漂移。中间两列假设未核头寸期末总值不超过期初两倍，最右列取消上限。区间只覆盖换手成本的不确定性，未计未知收益。'])
        table=['|方法|费前|单边 0.25%|单边 0.50%|取消上限，单边 0.50%|','|---|---:|---:|---:|---:|']
        stability=['|方法|逐年留一后的单边 0.50% 范围|整段与六次留一均为正|','|---|---:|---|']
        for method,name in names.items():
            pool=[r for r in series if r['method']==method and r['scope']==scope]
            ref=summary[scope,method]
            check(len(pool)==len({r['d'] for r in pool})==int(ref['n']) and {int(r['d'][:4]) for r in pool}==set(range(2015,2021)),'time range')
            def net(r,c,case,side):
                return (float(r['gross'])-c/10000*float(r[case+'_diff_'+side]))*100
            def bounds(group,c=50,case='stress'):
                return tuple(mean(net(r,c,case,s) for r in group) for s in ('hi','lo'))
            totals=[bounds(pool,25),bounds(pool),bounds(pool,50,'open')]
            for x,(c,case) in zip(totals,[(25,'stress'),(50,'stress'),(50,'open')]):
                check(x[0]<=x[1] and all(abs(v-100*float(ref[f'{case}_{side}_{c}']))<1e-9 for v,side in zip(x,('low','high'))),'cost')
            table.append('|'+name+'|'+fmt(100*float(ref['gross']))+'|'+'|'.join(span(*x) for x in totals)+'|')
            left=[]
            for y in range(2015,2021):
                sub=[r for r in pool if int(r['d'][:4])!=y]
                a,b=bounds(sub)
                left.append((a,b))
                within=mean(float(by_month[scope,method,r['d']]['stock'])*100 for r in sub) if method in ('cm','cg','eq') else None
                out.append([scope,method,y,len(sub),a,b,within])
            low,high=min(x[0] for x in left),max(x[1] for x in left)
            stability.append('|'+name+'|'+span(low,high)+'|'+('是' if min(low,totals[1][0])>0 else '否')+'|')
        report.extend(['\n'.join(table),'### 去掉任何一个年份，平均差会不会变号',
             '每次只从平均值中去掉一个信号年份，保留原来的换手和费用，列出六次压力情景的最低到最高值。这个检查不能代替样本外验证。','\n'.join(stability),
             '### 长线的差异从哪里来','按同月、申报行业前两位、美元总资产档、近 20 日平均成交额档分组。原价格差等于同组内选股差加上各组所占比例带来的差。组均值包括入选股本身。这里单独看价格，不含分红与费用。'])
        parts=['|方法|原价格差|同组内|各组占比|组内为正月份|2015–17 组内|2018–20 组内|组内没有其他未选股票的权重|','|---|---:|---:|---:|---:|---:|---:|---:|']
        for m in ['cm','cg','eq']:
            r=controls[scope,m]
            parts.append('|'+names[m]+'|'+'|'.join(fmt(float(r[k])) for k in ('total_pp','stock_pp','mix_pp'))+'|'+r['wins']+'/70|'+'|'.join(fmt(float(r[k])) for k in ('early_pp','late_pp'))+f"|{float(r['no_other_pct']):.1f}%|")
        report.append('\n'.join(parts))
    report.extend(['## 解读边界','分组采用当次 10-K 的行业代码，资产档分界为 1 亿和 10 亿美元，成交额分界为 50 万美元。总资产不是股票市值。同组股票少或全部入选时，组内差会被压低。缺价保留原权重，结果可能改变。历史上市资格、实际成交与独立样本仍待验证。',
       '[逐年留一明细](逐年留一.csv) · [逐月归因](../'+S.name+'/逐月归因.csv) · [费用证据](../'+D.name+'/分段净贡献区间.csv)'])
    with (td/'逐年留一.csv').open('w') as stream:
        writer=csv.writer(stream)
        writer.writerow(['scope','method','excluded_signal_year','remaining','stress_50_low_pp','stress_50_high_pp','within_price_pp'])
        writer.writerows(out)
    (td/'选股与成本.md').write_text('\n\n'.join(report)+'\n')
    check(len(rows(td/'逐年留一.csv'))==60,'leave-one')
    return pins,dict(series=len(series),leave_year_out=len(out))
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

