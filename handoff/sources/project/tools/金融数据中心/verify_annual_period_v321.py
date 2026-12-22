"""Verify against the source snapshot and the 10-K. Rank by independent binary searches."""
from annual_period_v321 import OUT as B,REPORT,NOW,SOURCE,INPUT,DIGEST,CODE as PRODUCER
from annual_scope_v32 import FISCAL
from trial_v32 import TARGET,task_check,bind,record,csvfile,clock
from center import M,external_output_lock,guard,sha,read,write,check
from verify_trial_v32 import rows
from normalize import connect
from terminal_docs_v32 import RAW
from terminal_clauses_v32 import clean,compact
from pathlib import Path
from tempfile import TemporaryDirectory
from fractions import Fraction as F
from decimal import Decimal as D
from bisect import bisect_left,bisect_right
from html import escape
from collections import Counter
from datetime import date
from urllib.parse import unquote
import os,re,xml.etree.ElementTree as ET
HERE=Path(__file__).resolve()
OUT=B/('逐项验算-'+sha(HERE)[:12])
AUDIT=OUT/'复验.json'
BOARD=TARGET/'交易所提示原件-dc29481416dd/席位核对-5ba857ce72b0'
BASE=TARGET/'2026-11-30-long-9d73240b6fb5'
def numbers(p,rr):
    # Index original context/units by ID and inspect actual XML facts, including repeats.
    tree=ET.parse(p)
    elements={x.get('id'):x for x in tree.iter() if x.get('id') and x.tag.endswith(('}unit','}context'))}
    result={}
    for k in ('Assets','GrossProfit'):
        pairs=set()
        for x in tree.iter():
            if x.get('name')!='us-gaap:'+k or not x.get('unitRef'):continue
            u=elements[x.get('unitRef')]
            c=elements[x.get('contextRef')]
            if not (len(u)==1 and u[0].text.split(':')[-1]=='USD'):continue
            fields={v.tag.split('}')[-1]:v.text for v in c.iter()}
            if 'scenario' in fields or 'segment' in fields:continue
            if fields.get('instant' if k=='Assets' else 'endDate')!=rr['原始期末']:continue
            if k=='GrossProfit':
                day=fields.get('startDate')
                if not day or not 349<=(date.fromisoformat(rr['原始期末'])-date.fromisoformat(day)).days<=379:continue
                check(day==rr['原始起日'],'start')
            check(int(fields['identifier'])==int(rr['原件'].split('/')[-3]),'CIK')
            v=D(''.join(x.itertext()).replace(',','').strip()).scaleb(int(x.get('scale',0)))
            pairs.add(-v if x.get('sign')=='-' else v)
        result[k],=pairs
    return result
def verify_facts(db,pins):
    raw=FISCAL.parent/'十一月末SEC金额对照.parquet'
    bind(raw,'b79b2700dba37a0442fa555168fd7dbc3ac788f3ffec09302d5bcd8e37ada26d',pins)
    q=db.execute
    db.read_csv(str(SOURCE/'逐股缺口.csv'),all_varchar=True,header=True).create_view('c')
    db.read_csv(str(NOW/'gross_profit_assets.csv'),all_varchar=True,header=True).create_view('t')
    db.read_parquet(str(raw)).create_view('original')
    check(q("""select count(*),count(distinct sid),countif(o.gp_status<>c.毛利状态 or o.asset_status<>c.资产状态
    or o.ticker<>c.代码 or c.申报编号<>o.accession or c.截止期间<>o.reportperiod or c.CIK::int<>o.cik or t.名次 is not null)
    from original o join c on o.sid=c.永久ID join t using(永久ID) where o.slot=1 and o.dimension='ARY'
    and t.入榜依据或未评分原因='年报直接金额未对齐'""").fetchone()==(1210,1210,0),'1210 keys')
    check(q("""select countif(毛利状态='NO_DIRECT_CONCEPT'),countif(毛利状态='DIFFERENT'),countif(毛利状态='EQUAL'),
       countif(资产状态='EQUAL'),countif(供应商成本USD='0') from c""").fetchone()==(1187,21,2,1172,632),'counts')
    old={r['永久ID']:r for r in rows(SOURCE/'逐股缺口.csv')}
    added=set()
    for r in rows(B/'财年差异.csv'):
        i=r['永久ID']
        prior=old[i]
        check(r['申报编号']==prior['申报编号'] and r['原始期末']==prior['截止期间'] and r['供应商年度'][:4]!=r['SEC财年'],'dates')
        check(clock(r['SEC接收UTC'])<=clock(r['原快照收件UTC'])<=clock('2026-11-30T21:00:01Z')<clock(r['补查收件UTC']),'times')
        rel=r['原件'].split('/data/')[1]
        check(rel.split('/')[:2]==[prior['CIK'],r['申报编号'].replace('-','')],'identity')
        p=RAW/rel
        check(str(p) in read(REPORT)['pins'],'raw source')
        amounts=numbers(p,r)
        check(amounts['GrossProfit']==D(r['原报毛利']) and amounts['Assets']==D(r['原报资产']),'USD raw')
        if amounts['GrossProfit']==D(prior['供应商毛利USD']) and amounts['Assets']==D(prior['供应商资产USD'])>0:
            added.add(i)
        else:check(r['代码']=='DLTR','conflict')
        if r['代码']=='VNCE':
            body=compact(clean(p.read_text(errors='strict')))
            check('retaining the ticker symbol' in body and 'ceased trading on the nyse as of market close on october 20, 2025 and began trading on nasdaq at market open on october 21, 2025' in body,'VNCE')
    check(len(added)==12 and 'SHARADAR:190685' in added,'matches')
    return added
def rerank(added):
    raw={r['永久ID']:r for r in rows(BASE/'输入明细.csv')}
    m={r['永久ID'] for r in rows(NOW/'momentum_12_1.csv') if r['名次']}
    g={r['永久ID'] for r in rows(NOW/'gross_profit_assets.csv') if r['名次']}
    check(len(m)==1915 and len(g)==746 and not g&added and len(raw)==2647,'base')
    check('2025-10-21'<read(BASE/'manifest.json')['days'][0]=='2025-11-28','venue before momentum window')
    detail=['榜单 名次 原名次 代码 永久ID 复验分数 口径'.split()]
    moves=[]
    for name,orig,univ,n in [('毛利资产比','gross_profit_assets',g|added,758),('同池等权','equal_weight',(g|added)&m,676)]:
        result=rows(B/(name+'.csv'))
        before={r['永久ID']:r for r in rows(NOW/(orig+'.csv'))}
        check(len(univ)==n and len(result)==2647 and {r['永久ID'] for r in result}==raw.keys(),'all rows')
        profit={s:F(raw[s]['毛利USD'].lstrip("'"))/F(raw[s]['总资产USD']) for s in univ}
        momentum={s:F(raw[s]['2026-10-30'])/F(raw[s]['2025-11-28']) for s in univ} if name=='同池等权' else {}
        def points(v):
            seq=sorted(v.values())
            return {s:F(50*(bisect_left(seq,x)+bisect_right(seq,x)+1),n) for s,x in v.items()}
        a=points(profit)
        b=points(momentum)
        final={s:(a[s]+b.get(s,a[s]))/2 for s in univ}
        order=sorted(univ,key=lambda s:(-final[s],s))
        for j,r in enumerate(result,1):
            i=r['永久ID']
            check(r['代码']==raw[i]['代码'] and r['原名次']==before[i]['名次'] and r['NATR14%']==before[i]['NATR14%'],'binding')
            if j>n:
                check(i not in univ and not r['名次'] and not r['得分'] and r['说明'],'unscored')
                continue
            check(i==order[j-1] and int(r['名次'])==j and float(r['得分'])==round(float(final[i]),8),'score')
            check(float(r['第一项百分位'])==round(float(b.get(i,a[i])),8) and (not b or float(r['第二项百分位'])==round(float(a[i]),8)),'parts')
            if j<=20:detail.append([name,j,r['原名次'],r['代码'],i,r['得分'],'年度核对补入' if i in added else '原榜有值'])
            if (j<=20)!=(int(r['原名次'] or '9999')<=20):moves.append([r['代码'],r['原名次'],j])
    check(moves==[['VNCE','',3],['VMD','20',21]],str(moves))
    return detail,moves

def run():
    task_check()
    pins={}
    for p,h in [(REPORT,'00be71d13d3c0e0084945580d92d9c84551adbe755294cdbda8eaf18db272fc1'),(INPUT,DIGEST),
                (BOARD/'复核.json','833377b7c86f442589cc98bb042f422d542f7c5952ef027ac0ac8c0ff449a7e3')]:
        bind(p,h,pins)
        d=read(p)
        check(not d['formal'] and not d['returns_read'],'boundary')
        for n,v in d['files'].items():bind(p.parent/n,v,pins)
        if p!=BOARD/'复核.json':
            for k,v in d['pins'].items():
                if k in pins:check(pins[k]==v,'same dependency')
                else:bind(Path(k),v,pins)
    check(sha(PRODUCER)==read(REPORT)['code'],'producer')
    with connect() as db:added=verify_facts(db,pins)
    detail,moves=rerank(added)
    with TemporaryDirectory(dir=B) as tmp:
        td=Path(tmp)
        csvfile(td/'前20复验.csv',detail)
        def link(p):return os.path.relpath(p,OUT)
        anchor=link(BOARD/'五榜与公告.html')
        sections=[]
        for title in ('同池等权','毛利资产比'):
            seats=[r for r in detail if r[0]==title]
            snippets=''.join('<tr>'+''.join('<td>'+escape(str(x))+'</td>' for x in (r[1],r[3],r[2] or '未评分',round(float(r[5]),3)))+'</tr>' for r in seats)
            sections.append('<section><h2>'+title+'</h2><a href="../'+title+'.csv">全榜与未评分原因</a><table><tr><th>复排名次</th><th>代码</th><th>原名次</th><th>得分</th></tr>'+snippets+'</table></section>')
        html="""<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>长线财年核对与五榜入口</title>
<style>body{margin:36px auto;max-width:1020px;padding:0 14px;background:#fafafa;color:#122c45;font:16px/1.65 system-ui}
table{width:100%%;text-align:left;border-collapse:collapse;margin:16px 0;font-variant-numeric:tabular-nums}td,th{padding:7px;border-bottom:1px solid #cdd9df}section{flex:1;min-width:305px}main{display:flex;flex-wrap:wrap;gap:4%%}aside{padding:16px;background:#fff1ce}a{color:#005e93}p{max-width:54em}tr:hover{background:#deeaf4}</style>
<p>2026 年 11 月 30 日　长线月末　07T · C 级研究</p>
<h1>年报核对后，等权榜更换一席</h1>
<p>原候选 2,647 只。毛利榜 746 → 758 只，前 20 顺序不变。等权榜 665 → 676 只，VNCE 补入第 3，VMD 从第 20 降至第 21。两项百分位按新交集重算。</p>
<aside>仅用于事后核对。12 月补查的原件不能证明历史收件或可交易性。VNCE 年报显示普通股在 2025 年 10 月 21 日由纽约证交所转至 Nasdaq，早于动量起点 11 月 28 日。保留原市场连续性核验提示。DLTR 金额不同，仍隔离。</aside>
<p><a href="%s">原长短线五榜与风险</a>　<a href="../财年差异.csv">13 份年报与原件链接</a>　<a href="../../逐股缺口.csv">1,210 项原缺口</a>　<a href="前20复验.csv">前 20 逐席复验</a></p>
<main>%s</main></html>"""%(anchor,''.join(sections))
        (td/'长线更新.html').write_text(html,encoding='utf8')
        for file in [td/'长线更新.html',B/'长线复排.html']:
            s=file.read_text()
            check(s.count('<tr>')==42 and all((file.parent/unquote(path)).is_file() for path in re.findall('href="([^"]+)"',s)),file.name)
        proof=dict(code=sha(HERE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},issuer_count=13,added=len(added),moves=moves,
            verified_rows=5294,grade='C',formal=False,returns_read=False,scope='原件与 Companyfacts 同一来源。仅复核同一申报的期间、金额和名次。未放行 07A。')
        write(td/AUDIT.name,proof)
        if not OUT.exists():td.rename(OUT)
        check(read(AUDIT)==proof and all(sha(OUT/k)==v for k,v in proof['files'].items()),'readback')
        record('07T.long',AUDIT)
        print(AUDIT,sha(AUDIT),moves)
if __name__=='__main__':
    guard(OUT,2<<30)
    with external_output_lock(M/'V3.2.lock'):run()
