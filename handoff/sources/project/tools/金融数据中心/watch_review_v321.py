"""One offline research index for both dated snapshots. Preserve existing releases and raw rows."""
from collections import Counter
from pathlib import Path
from html import escape
from tempfile import TemporaryDirectory
import os
from center import M,read,sha,write,guard,check,external_output_lock
from trial_v32 import task_check,record,TARGET,bind,csvfile,LABELS
from trial_risk_v32 import frame
from verify_trial_v32 import rows
from show_trial_v32 import CSS,TestLinks
from second_trial_v321 import REPORT as SHORT,RISK

CODE=Path(__file__).resolve()
OUT=TARGET/('五榜收件对照-'+sha(CODE)[:12])
REPORT=OUT/'逐席核对.json'
INDEX=OUT/'五榜与风险.html'


def link(path,title):
    return '<a href="'+escape(os.path.relpath(path,OUT))+'">'+escape(title)+'</a>'


def run():
    task_check()
    pins={}
    guard(OUT)
    long,first,_,_=frame('long',pins)
    prev,prior,_,_=frame('short',pins)
    bind(SHORT,'3ba29298d3ef4866cdcc3b3a806ad56a146611782da9f305e6420e4dcc5a928d',pins)
    audit=SHORT.parent/'独立核对-2868eb4386d9.json'
    bind(audit,'3d3bc5b0682e5225027523e44126e164530bab6d07491681be09b53fcfe80cdf',pins)
    second=read(SHORT)
    check(read(audit)['source']==sha(SHORT) and second['directory']==prior['directory'],'snapshot')
    for k,h in second['files'].items():bind(SHORT.parent/k,h,pins)
    proof,=TARGET.glob('类别隔离-d97ba0c81ee7/登记封面-b35b3c3813ba/全池核对-9d195d49981f/席位核实-7862c56b6acc/逐席依据与风险.csv')
    bind(proof,'e550f807538c99e5097a13604b5a5783870d853ee8add4bfa8b22da7e5b1e10d',pins)
    bind(RISK/'long.csv','5d11a05e9d1863197e068ce836c2622d4c3fb26768d812ed1fe7f356c4329485',pins)
    details={(r['榜单'],r['永久ID']):r for r in rows(proof)}
    risk={r['永久ID']:(r['快照NATR14%'],r['状态或缺口'],r['风险观察日']) for r in rows(RISK/'long.csv')}
    updates={r['永久ID']:(r['新NATR14%'],r['状态'],second['signal']) for r in rows(SHORT.parent/'波动变化.csv')}
    check(len(details)==100 and len(updates)==2636 and len(risk)==2647,'keys')
    nav=[]
    pages=[]
    coverage={}
    reasons=Counter()
    cols='榜单 名次 代码 证券名称 永久ID 信号日 目录时间 百分位得分 涨跌幅% 毛利资产比% NATR14% 风险观察日 风险核验 交易所状态 状态提示 申报核实 申报编号 收件UTC 入榜依据'.split()
    seats=[cols]
    for idx,(k,label) in enumerate(LABELS.items()):
        daily=idx>=3
        base,info=(SHORT.parent,second) if daily else (long,first)
        nav.append(f'<a href="#{k}">{escape(label)}</a>')
        top=rows(base/(k+'-Top20.csv'))
        full=rows(base/(k+'.csv'))
        stats=info['boards'][k]
        check(len(full)==info['pool'] and sum(bool(r['名次']) for r in full)==stats['scored'] and top==full[:20],'top')
        body=''
        known=warnings=0
        for i,r in enumerate(top,1):
            s=r['永久ID']
            ev=details[label,s]
            check(r['信号日']==ev['信号日']==info['signal'] and r['代码']==ev['代码'] and r['名次']==str(i)==ev['名次']
                 and ev['目录时间']==info['directory'],'timing or key')
            val,note,asof=(updates if daily else risk)[s]
            if daily:
                check((not val and not r['快照NATR14%']) or abs(float(r['快照NATR14%'])-float(val))<1e-8,'risk')
                if not val:reasons[note]+=1
            known+=int(bool(val))
            warnings+=int(ev['状态']!='N')
            raw=r['ROC10%' if daily else '动量%'] if idx!=1 else ''
            gp=r['毛利资产比%'] if idx in (1,2) else ''
            seats.append([label,i,r['代码'],r['证券名称'],s,info['signal'],ev['目录时间'],r['百分位得分'],raw,gp,val,asof,
                          note,ev['状态'],ev['交易所提示'],ev['核对方式'],ev['申报号'],ev['补充证据收件UTC'],r['入榜依据或未评分原因']])
            fmt=lambda n:f'{float(n):.2f}' if n else '—'
            cells=[str(i),r['代码'],r['证券名称'],fmt(r['百分位得分'])]
            if idx!=1:cells.append(fmt(raw))
            if gp or idx in (1,2):cells.append(fmt(gp))
            cells.extend([fmt(val) if val else '待核',ev['状态'],note if not val else '已复算'])
            body+='<tr>'+''.join('<td>'+escape(x)+'</td>' for x in cells)+'</tr>'
        coverage[k]=dict(scored=stats['scored'],pool=len(full),risk=known,exchange_alerts=warnings)
        links=''.join(link(base/f,n) for f,n in [(k+'-Top20.csv','前 20'),(k+'.csv','全榜与缺口'),('联合清单.csv','联合清单'),('输入明细.csv','计算输入')])
        heads=('<th>ROC10 %</th>' if daily else '<th>动量 %</th>' if idx!=1 else '')+('<th>毛利资产比 %</th>' if idx in (1,2) else '')
        stage='12 月 16 日 07:50 UTC 二次收件，仍在截止前' if daily else '月末回放，目录截至 11 月 27 日'
        pages.append(f"""<section id="{k}"><small>{info['signal']}　·　{stage}</small>
        <h2>{label}</h2><p class="stat">评分 {stats['scored']:,} / {len(full):,}　·　未评分 {stats['missing']}　·　前 20 有风险值 {known} 席　·　交易所提示 {warnings} 席</p>
        <p class="links">{links}</p><div class="scroll"><table><thead><tr><th>名次</th><th>代码</th><th>名称</th><th>百分位</th>{heads}
        <th>NATR14 %</th><th>目录状态</th><th>风险核验</th></tr></thead><tbody>{body}</tbody></table></div></section>""")
    check(len(seats)==101 and sum(reasons.values())==36,'complete')
    extra=link(OUT/'逐席风险与依据.csv','100 席风险和依据')+link(proof,'原登记依据')+link(SHORT.parent/'行情变更.csv','两次行情差异')+link(SHORT.parent/'波动变化.csv','短线风险变化')
    page=f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>长短线五榜 · 2026 年 12 月 16 日收件</title><style>{CSS}nav{{flex-wrap:wrap}}td:last-child{{white-space:normal;min-width:155px}}</style>
    <main><header><small>NASDAQ　/　V3.2.1　/　C 级研究试排</small><h1>长短线五榜与风险</h1>
    <p>2026 年 11 月 30 日月末回放　·　12 月 15 日短线试排</p><nav>{''.join(nav)}</nav></header>
    <section><h2>本次收件有什么变化</h2><p>12 月 16 日第二批资料中，RAND 和 TRT 的收盘价发生修订。短线双榜各有 378 个名次变化，前 20 名的成员及顺序保持不变。
    两榜共 40 席，仅 4 席有按固定起点复算的波动值，其余 36 席保留具体缺口。</p>
    <p class="tag">短线截止为 12 月 16 日 21:00:01 UTC。本页只保存当次快照。尚未确认完整普通股资格、实际可交易性及策略效果。仅供研究。</p>
    <p>风险列不参与排序。长线风险观察到 11 月 27 日，短线到 12 月 15 日。目录 N 表示未见状态提示，D 表示持续上市要求待满足，E 表示申报未按期提交。状态提示不能单独判定停牌。申报补证仅作事后核对。</p>
    <p class="links">{extra}</p></section>{''.join(pages)}</main></html>"""
    parser=TestLinks()
    parser.feed(page)
    check(parser.count==105 and len(parser.links)==29,'html')
    with TemporaryDirectory(dir=TARGET) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        csvfile(tmp/'逐席风险与依据.csv',seats)
        (tmp/INDEX.name).write_text(page,encoding='utf-8')
        doc=dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in sorted(tmp.iterdir())},coverage=coverage,
                 risk_gaps=dict(reasons),formal=False,grade='C',returns_read=False)
        write(tmp/REPORT.name,doc)
        if not OUT.exists():tmp.rename(OUT)
        check(all(x[1:] in parser.ids if x.startswith('#') else (OUT/x).is_file() for x in parser.links),'navigation')
        check(len(rows(OUT/'逐席风险与依据.csv'))==100 and read(REPORT)==doc and all(sha(OUT/k)==h for k,h in doc['files'].items()),'readback')
        record('03',REPORT)
        print(INDEX,sha(REPORT),coverage,reasons)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
