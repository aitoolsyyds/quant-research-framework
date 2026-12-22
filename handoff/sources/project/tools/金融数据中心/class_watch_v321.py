"""Build the dual-scope class review directly from versioned C boards. No ranking by outcomes."""
from collections import Counter
from fractions import Fraction
from pathlib import Path
from tempfile import TemporaryDirectory
from html import escape
import os
from center import M,read,write,guard,sha,check,external_output_lock
from trial_v32 import bind,rank,LABELS,display,task_check,TARGET,TRIAL,csvfile,record
from verify_trial_v32 import rows
from show_trial_v32 import TestLinks,CSS
from watch_transition_v321 import REPORT as PREV,RR,HR,SHORT
from identity_bridge_v321 import REG,REPORT as BRIDGE
from class_history_v321 import REPORT as HIST

CODE=Path(__file__).resolve()
OUT=TARGET/('五榜类别复核-'+sha(CODE)[:12])
REPORT=OUT/'逐席核对.json'
INDEX=OUT/'五榜与风险.html'


def prepare(pins):
    for f,h in [(PREV,'70a4a3de01fc46de08f5c40be54981b4f43ea41e6d6f50e9ce4f21085ef75db4'),
                (BRIDGE,'eb292d20c8b380ad4c40530640739730cb17ce4412ec80a7acfcff922e38bd0b'),
                (HIST,'c5520c1f2d6e27b5b33009984006194b582ade9cc527194a9c81e711c4cf8c19')]:
        bind(f,h,pins)
        check(not read(f)['formal'] and not read(f)['returns_read'],'scope')
        for k,v in read(f)['files'].items():bind(f.parent/k,v,pins)
    for k,v in read(PREV)['pins'].items():bind(Path(k),v,pins)
    bind(HIST.parent/'独立重算-25aa5edca5a2.json','bb31b79dfe40e6952e072a5525619c00a733b1334347fa840212f33c872a73af',pins)
    bind(REG,read(BRIDGE)['pins'][str(REG)],pins)
    f=REG.parent/'全池登记线索.csv'
    bind(f,read(REG)['files'][f.name],pins)
    return rows(f)


def rerank(full,i,hold,inp):
    eligible={}
    for r in full:
        s=r['永久ID']
        if s in hold or not r['名次']:continue
        a=inp[s]
        start,end=('2025-11-28','2026-10-30') if i<3 else ('2026-12-01','2026-12-15')
        px=Fraction(a[end])/Fraction(a[start])-1 if i!=1 else None
        gp=Fraction(a['毛利USD'].removeprefix("'"))/Fraction(a['总资产USD']) if i in (1,2) else None
        eligible[s]=dict(price=px,gp=gp)
    order,points,parts=rank(eligible,i)
    check(order[:20]==[r['永久ID'] for r in full[:20]],'review new leaders')
    return {s:(j,display(points[s]),[display(x[s]) for x in parts]) for j,s in enumerate(order,1)}


def link(path,title):
    return '<a href="'+escape(os.path.relpath(path,OUT))+'">'+escape(title)+'</a>'


def run():
    guard(OUT)
    task_check()
    pins={}
    registrations=prepare(pins)
    proof=PREV.parent/'逐席风险与依据.csv'
    details={(r['榜单'],r['永久ID']):r for r in rows(proof)}
    outputs={}
    reasons=Counter()
    seats=[list(rows(proof)[0])]
    nav=[]
    coverage={}
    pages=[]
    for idx,(k,label) in enumerate(LABELS.items()):
        daily=idx>=3
        nav.append(f'<a href="#{k}">{escape(label)}</a>')
        full=rows(PREV.parent/(k+'.csv'))
        base=Path(full[0]['数据来源'])
        info={'signal':full[0]['信号日']}
        source=base/'输入明细.csv'
        check(str(source) in pins,'frozen input')
        inp={r['永久ID']:r for r in rows(source)}
        certain={r['永久ID'] for r in rows(BRIDGE.parent/'两期存托股.csv') if r['信号日']==info['signal']}
        uncertain={r['永久ID']:r['此前46只封面另核'] for r in registrations if r['信号日']==info['signal']
                   and r['此前46只封面另核'] not in ('','普通股标题')}
        check(len(certain)==8 and len(uncertain)==23 and certain<set(uncertain)<=set(inp),'scope')
        narrow=rerank(full,idx,certain,inp)
        revised=rerank(full,idx,uncertain,inp)
        stats=dict(scored=len(revised),missing=len(full)-len(revised))
        head=[f for f in full[0] if f not in ('暂缓后名次','暂缓后百分位','类别疑点')]+[
            '换券复核名次','换券复核百分位','仅隔离存托股名次','仅隔离存托股百分位','类别复核','类别依据']
        for r in full:
            s=r['永久ID']
            r['换券复核名次']=r['名次']
            r['换券复核百分位']=r['百分位得分']
            r['仅隔离存托股名次'],r['仅隔离存托股百分位']=narrow.get(s,('',''))[:2]
            r['类别依据']=uncertain.get(s,'')
            r['类别复核']='存托股隔离' if s in certain else '类别待核，暂缓评分' if s in uncertain else '未命中本次核查'
            if s in uncertain:
                r['入榜依据或未评分原因']=r['类别复核']+'，'+r['类别依据']+('。原缺口 '+r['入榜依据或未评分原因'] if not r['名次'] else '')
                for f in ['名次','百分位得分','第一项百分位','第二项百分位']:r[f]=''
            elif s in revised:
                pos,score,parts=revised[s]
                r['名次'],r['百分位得分']=str(pos),str(score)
                if not daily:
                    r['第一项百分位']=parts[0]
                    r['第二项百分位']=parts[1] if idx==2 else ''
        full.sort(key=lambda r:int(r['名次'] or 999999))
        top=full[:20]
        outputs[k+'.csv']=[head]+[[r[f] for f in head] for r in full]
        outputs[k+'-Top20.csv']=outputs[k+'.csv'][:21]
        body=''
        known=warnings=0
        for i,r in enumerate(top,1):
            s=r['永久ID']
            ev=details[label,s]
            check(ev['代码']==r['代码'] and ev['信号日']==r['信号日'] and int(ev['名次'])==i,'seat')
            val,note=r['NATR14%'],r['风险核验']
            if not val:reasons[note]+=1
            known+=int(bool(val))
            warnings+=int(ev['交易所状态']!='N')
            ev['百分位得分']=r['百分位得分']
            seats.append([ev[f] for f in seats[0]])
            raw=r['ROC10%' if daily else '动量%'] if idx!=1 else ''
            gp=r['毛利资产比%'] if idx in (1,2) else ''
            fmt=lambda n:f'{float(n.removeprefix(chr(39))):.2f}' if n else '—'
            cells=[str(i),r['代码'],r['证券名称'],fmt(r['百分位得分'])]
            if idx!=1:cells.append(fmt(raw))
            if gp or idx in (1,2):cells.append(fmt(gp))
            cells.extend([fmt(val) if val else '待核',ev['交易所状态'],note])
            body+='<tr>'+''.join('<td>'+escape(x)+'</td>' for x in cells)+'</tr>'
        coverage[k]=dict(ads_only=len(narrow),scored=stats['scored'],pool=len(full),risk=known,exchange_alerts=warnings)
        links=''.join(link((OUT if f in outputs else base)/f,n) for f,n in [(k+'-Top20.csv','前 20'),(k+'.csv','全榜与缺口'),('联合清单.csv','联合清单'),('输入明细.csv','计算输入')])
        heads=('<th>ROC10 %</th>' if daily else '<th>动量 %</th>' if idx!=1 else '')+('<th>毛利资产比 %</th>' if idx in (1,2) else '')
        stage='12 月 16 日 07:50 UTC 二次收件，仍在截止前' if daily else '月末回放，目录截至 11 月 27 日'
        pages.append(f"""<section id="{k}"><small>{info['signal']}　·　{stage}</small>
        <h2>{label}</h2><p class="stat">暂缓 23 个类别疑点后评分 {stats['scored']:,} / {len(full):,}　·　仅隔离 8 只存托股时评分 {len(narrow):,}　·　未评分 {stats['missing']}　·　前 20 有风险值 {known} 席　·　交易所提示 {warnings} 席</p>
        <p class="links">{links}</p><div class="scroll"><table><thead><tr><th>名次</th><th>代码</th><th>名称</th><th>百分位</th>{heads}
        <th>NATR14 %</th><th>目录状态</th><th>风险核验</th></tr></thead><tbody>{body}</tbody></table></div></section>""")
    check(len(seats)==101 and sum(reasons.values())==78,'complete')
    extra=link(OUT/'逐席风险与依据.csv','100 席风险和依据')+link(PREV.parent/'五榜与风险.html','换券复核原版')+link(BRIDGE.parent/'两期存托股.csv','8 只存托股证据')+link(REG.parent/'全池登记线索.csv','全池登记线索')
    extra+=link(HIST.parent/'前20变化.csv','历史前 20 变化')+link(HIST.parent/'逐期覆盖.csv','历史各期分母')+link(RR.parent/'逐股风险.csv','风险核对明细')
    page=f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>长短线五榜 · 2026 年 12 月 16 日收件</title><style>{CSS}nav{{flex-wrap:wrap}}td:last-child{{white-space:normal;min-width:155px}}</style>
    <main><header><small>NASDAQ　/　V3.2.1　/　C 级研究试排</small><h1>长短线五榜与风险</h1>
    <p>2026 年 11 月 30 日月末回放　·　12 月 15 日短线试排</p><nav>{''.join(nav)}</nav></header>
    <section><h2>证券类别复核</h2><p>LLYVA 和 XRPN 的动量窗口跨过换券日，保留原始价格，暂停这两项评分。两期目录与 SEC 申报共同指向 8 只存托股。主表再暂缓 15 个类别未定的编号，完整保留初筛记录。全榜另列仅隔离 8 只的对照。两种口径下，五榜前 20 成员和顺序与上版相同。毛利只含已直接核对的原始年报子集。</p><p>12 月 16 日第二批资料中，RAND 和 TRT 的收盘价发生修订。短线双榜各有 378 个名次变化，前 20 名的成员及顺序保持不变。
    上一版短线两榜共 40 席，仅 4 席有按固定起点复算的波动值，其余 36 席保留具体缺口。</p>
    <p class="tag">短线截止为 12 月 16 日 21:00:01 UTC。本页只保存当次快照。尚未确认完整普通股资格、实际可交易性及策略效果。仅供研究。</p>
    <p>风险列只作快照诊断，不参与排序。风险待核不记零。长线风险观察到 11 月 27 日，短线到 12 月 15 日。目录 N 表示未见状态提示，D 表示持续上市要求待满足，E 表示申报未按期提交。状态提示不能单独判定停牌。申报补证仅作事后核对。</p>
    <p class="links">{extra}</p></section>{''.join(pages)}</main></html>"""
    parser=TestLinks()
    parser.feed(page)
    check(parser.count==105 and len(parser.links)==32,'html')
    with TemporaryDirectory(dir=TARGET) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        for k,data in outputs.items():csvfile(tmp/k,data)
        csvfile(tmp/'逐席风险与依据.csv',seats)
        (tmp/INDEX.name).write_text(page,encoding='utf-8')
        doc=dict(schema=TRIAL,stage="07T",code=sha(CODE),pins=pins,files={p.name:sha(p) for p in sorted(tmp.iterdir())},coverage=coverage,
                 risk_gaps=dict(reasons),formal=False,grade='C',returns_read=False)
        write(tmp/REPORT.name,doc)
        if not OUT.exists():tmp.rename(OUT)
        check(all(x[1:] in parser.ids if x.startswith('#') else (OUT/x).is_file() for x in parser.links),'navigation')
        check(len(rows(OUT/'逐席风险与依据.csv'))==100 and read(REPORT)==doc and all(sha(OUT/k)==h for k,h in doc['files'].items()),'readback')
        record('03',REPORT)
        print(INDEX,sha(REPORT),coverage,reasons)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
