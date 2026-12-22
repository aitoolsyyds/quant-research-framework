"""Render a local, offline review page from validated V3.2 trials only."""
from pathlib import Path
from html import escape
from html.parser import HTMLParser
from tempfile import TemporaryDirectory
from contextlib import closing
import sqlite3,os
from trial_v32 import HERE,M,TARGET,DB,guard,read,sha,check,external_output_lock,task_check,TRIAL,record,write
from verify_trial_v32 import rows
import verify_trial_v32

CSS="""
*{box-sizing:border-box}body{margin:0;background:#f5f6f2;color:#152e33;font:15px/1.65 system-ui,-apple-system,'PingFang SC',sans-serif}main{max-width:1220px;margin:auto;padding:28px 4% 60px}
header,section{background:white;border:1px solid #dde5df;border-radius:15px;padding:24px;margin-bottom:22px}
header{background:#113940;color:white}header p{color:#d0e4e3;margin:7px 0}h1,h2{margin:6px 0;line-height:1.4}h1{font-size:clamp(24px,4vw,36px);font-weight:650}
small{font-size:13px;letter-spacing:.03em}header small{color:#afe0cd}nav{display:flex;gap:8px;flex-wrap:wrap;margin:18px 0 0}nav a{background:#e2f2ea;padding:6px 12px;border-radius:6px;color:#123e3e}
a{color:#006b60;text-decoration:underline;text-underline-offset:3px}section>small{color:#597172}p{margin:8px 0}
.scroll{overflow:auto}table{border-collapse:collapse;white-space:nowrap;width:100%;font-variant-numeric:tabular-nums;font-size:14px}td,th{text-align:right;padding:9px 10px;border-bottom:1px solid #e4e9e7}td:nth-child(2),td:nth-child(3),th:nth-child(2),th:nth-child(3),td:last-child,th:last-child{text-align:left}
th{background:#edf3f0}td:nth-child(3){white-space:normal;min-width:180px;max-width:260px}td:last-child{white-space:normal;min-width:128px}
td:nth-child(2){font-weight:700}tr:hover{background:#eef9f7}.warn{color:#965114}.note{color:#526669;font-size:14px}.stat{color:#006d60;font-weight:650}.links{display:flex;gap:18px;flex-wrap:wrap;margin:12px 0}.tag{background:#fbf1df;color:#754316;padding:9px 12px;border-radius:8px}
@media(max-width:650px){main{padding:12px}header,section{padding:14px}td,th{padding:7px}h2{font-size:20px}}
@media print{nav,.links{display:none}section{break-before:page}table{font-size:9px}td,th{padding:4px}.scroll{overflow:visible}}
"""
METHOD={
'momentum_12_1':'跳过信号月，比较前 12 个连续月末的首尾复权收盘价。数值越高，排名越靠前。',
'gross_profit_assets':'用原始年报毛利除以期末总资产。只用直接核对的年报子集。该比值可超过 100%，不是销售毛利率。',
'equal_weight':'仅在两项均可评分的交集内重算各自百分位，各占 50%。分母较小，名次可能与单项榜不同。',
'roc10_trend':'按 10 个交易日的收盘价涨跌幅由高到低排列。追涨方向不代表未来会继续上涨。',
'roc10_reversal':'按 10 个交易日的收盘价涨跌幅由低到高排列。反转方向不代表价格已经见底。'}


class TestLinks(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids=set()
        self.links=[]
        self.count=0
    def handle_starttag(self,tag,attrs):
        a=dict(attrs)
        if 'id' in a:self.ids.add(a['id'])
        if tag=='a':self.links.append(a['href'])
        if tag=='tr':self.count+=1


def percent(v):
    return f'{float(v):,.2f}%' if v else '—'


def show():
    task_check()
    page=TARGET/'长短线研究试排.html'
    guard(page)
    nav=[]
    sections=[]
    refs={}
    seen=set()
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as db:
        proofs=dict(db.execute('select receipt,digest from evidence'))
    count=0
    for p in sorted(TARGET.glob('*/manifest.json')):
        info=read(p)
        if info['code']!=sha(HERE):continue
        check(info['schema']==TRIAL and info['formal']==False and sha(p)==proofs[str(p)],'manifest')
        folder=p.parent
        proof=folder/('复算-'+sha(Path(verify_trial_v32.__file__))[:12]+'.json')
        check(sha(proof)==proofs[str(proof)] and read(proof)['manifest']==sha(p),'proof')
        refs[str(p)]=sha(p)
        refs[str(proof)]=sha(proof)
        check(all(sha(folder/n)==h for n,h in info['files'].items()),'source files')
        long=info['line']=='long'
        for key,b in info['boards'].items():
            check(key not in seen,'ambiguous version')
            seen.add(key)
            title=b['name']
            nav.append(f'<a href="#{key}">{title}</a>')
            n=b['scored']
            total=info['pool']
            top=rows(folder/(key+'-Top20.csv'))
            count+=len(top)
            links=''.join(f'<a href="{folder.name}/{name}">{label}</a>' for label,name in [
               ('前 20 CSV',key+'-Top20.csv'),('全榜与未评分原因',key+'.csv'),('输入明细','输入明细.csv'),
               ('联合清单','联合清单.csv'),('来源与版本','manifest.json'),('独立复算',proof.name)])
            h=['排名','代码','公司','得分 / 100']+(['动量','毛利 / 资产'] if long else ['ROC 10'])+['额外风险提示']
            body=[]
            for r in top:
                cells=[r['名次'],escape(r['代码']),escape(r['证券名称'].split(' - ')[0]),f"{float(r['百分位得分']):.2f}"]
                cells+=([percent(r['动量%']),percent(r['毛利资产比%'])] if long else [percent(r['ROC10%'])])
                risk=r['风险'].replace('NATR14 未核实','').strip('，')
                if not long and abs(float(r['ROC10%']))>=100:risk+=' 大幅波动'
                if long and key!='gross_profit_assets' and abs(float(r['动量%']))>=100:risk+=' 大幅波动'
                body.append('<tr>'+''.join('<td>'+v+'</td>' for v in cells)+'<td class="warn">'+escape(risk or '—')+'</td></tr>')
            unknown=sum(v for k,v in info['breakdown'].items() if k.startswith('UNKNOWN'))
            sections.append(f"""<section id="{key}"><small>{info['signal']} · {info['stage']}</small>
            <h2>{title} · 前 {len(top)}</h2>
            <p class="stat">{n:,} / {total:,} 只可评分（{n/total:.1%}）　{total-n:,} 只未评分</p>
            <p>{METHOD[key]}</p>
            <p class="note">联合清单 {info['union']:,} 条，另有 {unknown} 条身份或类别待核。分母为初筛样本。行情窗口 {info['days'][0]} 至 {info['days'][-1]}。预定截止 {info['cutoff'][:19]} UTC。</p>
            <p class="note">最后一份初筛输入收于 {max(info['received'].values())[:19]} UTC。目录时间 {info['directory']}。试排生成于 {read(folder/'生成时间.json')['generated_utc'][:19]} UTC。</p>
            <div class="links">{links}</div><div class="scroll"><table><thead><tr>{''.join('<th>'+t+'</th>' for t in h)}</tr></thead>
            <tbody>{''.join(body)}</tbody></table></div><p class="note">同分取平均秩，按永久 ID 展示。风险列的横线仅表示未列出额外标记。 <a href="#home">返回目录</a></p></section>""")
    check(seen==set(METHOD),'all five')
    body=f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>长短线研究试排 · V3.2</title><style>{CSS}</style>
    <main id="home"><header><small>NASDAQ 普通股　 /　 V3.2　 /　 07T　 /　 真实快照</small>
    <h1>长短线研究试排</h1><p>长线采用 11 月末已收快照，短线采用 12 月 15 日行情。两者都只展示可核对的样本，不代表完整市场排名或买卖建议。</p>
    <p class="tag">研究诊断 · 尚未验证预测能力及交易成本。所有榜单的 14 日 NATR 均未核实，不计入得分。缺口和公司行动可能改变排序。</p>
    <nav>{''.join(nav)}</nav></header>{''.join(sections)}
    <p class="note">首版试排只留在 T7。C 级诊断不进入当期观察接口。详情文件保留了未评分的股票和依据。页面所示涨跌幅达到 100% 时增加波动提示，不改变排名。</p></main></html>"""
    test=TestLinks()
    test.feed(body)
    check(test.count==count+5 and len(test.links)==40 and all(
          h[1:] in test.ids if h.startswith('#') else (TARGET/h).is_file() for h in test.links),'render')
    with TemporaryDirectory(dir=TARGET) as d:
        tmp=Path(d)/page.name
        tmp.write_text(body,encoding='utf-8')
        guard(page)
        if page.exists():check(sha(page)==sha(tmp),'page drift')
        else:os.replace(tmp,page)
    check(page.read_text()==body,'page')
    receipt=TARGET/('五榜核对-'+sha(page)[:12]+'.json')
    record_data=dict(page=sha(page),program=sha(Path(__file__)),sources=refs,links=len(test.links),displayed=count,formal=False)
    if not receipt.exists():write(receipt,record_data)
    check(read(receipt)==record_data,'receipt')
    record('01',receipt)
    print(page,sha(page),count,len(test.links))


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        show()
