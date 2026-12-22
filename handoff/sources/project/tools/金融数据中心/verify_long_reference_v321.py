"""Independent arithmetic and evidence checks for the November diagnostic. Five-list reader."""
from bisect import bisect_left,bisect_right
from fractions import Fraction as Q
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import date
from html import escape
from os.path import relpath
from urllib.parse import quote
from hold_actions_v321 import REPORT as HOLD,ORIGIN,PACKAGE,RAW,DOCS
from gap_alias_v321 import SHORT,LONG,LATEST,TAPE,PROOF,BRANCH,OUT as ALIASES
from center import guard,check,sha,read,write,M,external_output_lock
from trial_v32 import data,task_check,record,bind,csvfile
from normalize import connect
from verify_trial_v32 import rows
from zipfile import ZipFile
import json
CODE=Path(__file__).resolve()
OUT=HOLD.parent/('独立复核-'+sha(CODE)[:12])
REPORT=OUT/'核验.json'
PAGE='长短线五榜.html'

def calc(cols):
    total={}
    keys=set.intersection(*[set(c) for c in cols])
    for c in cols:
        v=sorted(c[s] for s in keys)
        for s in keys:
            total[s]=total.get(s,0)+bisect_right(v,c[s])+bisect_left(v,c[s])+1
    return {s:(i,Q(total[s]*50,len(cols)*len(keys))) for i,s in enumerate(sorted(keys,key=lambda x:(-total[x],x)),1)}

def verify(td):
    task_check()
    pins={}
    bind(HOLD,'b42ee109304b4dace1bfc20f6363b031175d837caabd98203cee14985f3111ec',pins)
    bind(PACKAGE,'6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31',pins)
    bind(TAPE/'独立核验-78e6f02f9263.json','95f808a108e90badf160c5aa19588ba6f65cae46882b94158543e3d90457238a',pins)
    h=read(HOLD)
    for p,x in h['pins'].items():bind(Path(p),x,pins)
    for src in [HOLD,ORIGIN,PROOF,TAPE/'同码核查.json',LATEST]:
        check(str(src) in pins and not read(src)['formal'] and not read(src)['returns_read'],src.name)
        for n,x in read(src)['files'].items():bind(src.parent/n,x,pins)
    with ZipFile(PACKAGE) as z:
        for row,rel in zip(h['proof'],DOCS,strict=True):
            c,a,f=rel.split('/')
            fil=json.loads(z.read('CIK'+c.zfill(10)+'.json'))['filings']['recent']
            k=fil['accessionNumber'].index(row['accession'])
            check(a==row['accession'].replace('-','') and fil['acceptanceDateTime'][k]==row['accepted'] and
                  row['url'].endswith('/'+rel) and pins[str(RAW/rel)]==row['sha256'] and row['at'][:10]>'2026-11-30','SEC')
    with connect() as db:meta,_,pool,prices,_,annual=data('long',db,{})
    ids={r['security_id']:t for t,r in pool.items()}
    check(len(ids)==len(pool)==2647,'pool')
    original=[rows(LATEST.parent/(k+'.csv')) for k in LONG]
    d=meta['signal_days']
    check(len(d)==12 and d==read(ORIGIN)['days'],'months')
    grid=rows(ORIGIN.parent/'12个月末逐项.csv')
    index={(x['永久ID'],x['日期']):x for x in grid}
    check(len(index)==len(grid)==22980,'grid')
    hashes={x['代码']:x['SHA256'] for x in rows(ALIASES/'物理件.csv') if x['口径']=='full'}
    base,alt,gp={},{},{}
    for r in original[1]:
        if r['名次']:
            s=r['永久ID']
            a=annual[ids[s]]
            gp[s]=Q(a[1])/Q(a[2])
    refs=set()
    stamps={date.fromisoformat(day).strftime('%m/%d/%Y').encode():day for day in d}
    for r in original[0]:
        if not r['名次']:continue
        s=r['永久ID']
        t=ids[s]
        raw=b''
        if t in hashes:
            raw=(BRANCH/'raw/kibot/full'/(t+'.csv')).read_bytes()
            check(sha256(raw).hexdigest()==hashes[t],'file '+t)
        q={}
        for i,line in enumerate(raw.splitlines(),1):
            if line[:10] not in stamps:continue
            dt,op,hi,lo,cl,vol=line.decode().split(',')
            day=stamps[dt.encode()]
            x=index[s,day]
            check(x['同码综合调整件行']==str(i) and x['同码参考收盘']==cl and x['同码量']==vol and day not in q,'ref '+t)
            q[day]=Q(cl) if Q(vol)>0 and 0<Q(lo)<=Q(cl)<=Q(hi) else None
        for day in d:
            x=index[s,day]
            check(x['代码']==t and Q(x['原复权收盘'])==Q(prices[t][day][0]) and
                 (day in q)==bool(x['同码综合调整件行']) and bool(q.get(day))==(x['状态']=='可作数值对照'),'price '+t)
        base[s]=(Q(prices[t][d[-1]][0])-Q(prices[t][d[0]][0]))/Q(prices[t][d[0]][0])
        alt[s]=base[s]
        if len(q)==12 and all(q.values()):
            refs.add(s)
            alt[s]=(q[d[-1]]-q[d[0]])/q[d[0]]
    check(len(refs)==1897 and len(refs&set(gp))==663,'refs')
    omit={'SHARADAR:'+n for n in ['119532','111669','121104','199935']}
    check(omit=={x['sid'] for x in h['events'].values()} and {ids[s] for s in omit}=={'CLBK','RBKB','LILA','ATRO'},'IDs')
    clean={k:v for k,v in base.items() if k not in omit}
    boards={}
    groups=[]
    for n,k in enumerate(LONG):
        a,b,c=[calc(([m],[gp],[m,gp])[n]) for m in [base,alt,clean]]
        other=rows(ORIGIN.parent/(k+'-敏感性.csv'))
        check(len(other)==len(a)==len(b) and {r['永久ID'] for r in other}==set(a),'sets')
        for r in other:
            s=r['永久ID']
            for x,tag in [(a,'原'),(b,'对照')]:
                check(int(r[tag+'名次'])==x[s][0] and abs(float(r[tag+'分数'])-float(x[s][1]))<1e-9,'rank')
        last=rows(HOLD.parent/(k+'.csv'))
        for group,x in [(original[n],a),(last,c)]:
            check(len(group)==2647 and {r['永久ID'] for r in group}==set(ids),'ID')
            for i,r in enumerate(group,1):
                s=r['永久ID']
                check(r['代码']==ids[s] and (bool(r['名次'])==(s in x)),'state')
                if s in x:
                    check(int(r['名次'])==i==x[s][0] and abs(float(r['百分位得分'])-float(x[s][1]))<1e-7,'score')
                else:check(bool(r['入榜依据或未评分原因']),'missing')
                if group is last and s in omit:check(not r['动量%'] and r['动量隔离'],'exposure')
        leaders=list(a)[:20]
        check(leaders==list(c)[:20] and set(leaders)==set(list(b)[:20]),'leaders')
        boards[k]=dict(orig=len(a),hold=len(c),changed=sum(b[s][0]!=a[s][0] for s in a),
             seats=sum(b[s][0]!=a[s][0] for s in leaders),moved=sum(a[s][0]!=c[s][0] for s in c))
        check(boards[k]['moved']==h['stats'][k]['moved'] and boards[k]['changed']==read(ORIGIN)['boards'][k]['changed'],'moved')
        groups.append(last)
    for k in SHORT:
        g=rows(TAPE/(k+'.csv'))
        check(len(g)==2636==len({r['永久ID'] for r in g}) and sum(bool(r['名次']) for r in g)==2492,'short')
        check(all(r['信号日']=='2026-12-15' and r['名次']==(str(i) if i<=2492 else '') for i,r in enumerate(g,1)),'short date')
        groups.append(g)
    check({r['永久ID'] for r in groups[3][:2492]}=={r['永久ID'] for r in groups[4][:2492]},'short pool')
    view(td,groups,h,boards)
    return dict(grade='C',formal=False,returns_read=False,pins=pins,code=sha(CODE),files={p.name:sha(p) for p in td.iterdir()},
      long=boards,short='2026-12-15 R3 双榜 2492/2636 沿用已核文件，仅复查日期、摘要、名次序列及同池。',observations=len(grid))
def view(td,groups,h,boards):
    def link(path,label):
        check(path.is_file(),str(path))
        return '<a href="'+quote(relpath(path,OUT),safe='/')+'">'+escape(label)+'</a>'
    html=['''<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>研究试排 · 长短线五榜</title><style>
body{max-width:1050px;margin:auto;padding:24px 5%;font:16px/1.6 system-ui;color:#182838;background:#fafafa}
section{margin:32px 0;scroll-margin-top:62px}nav{background:#163a45;position:sticky;top:0;display:flex;overflow:auto;padding:12px;gap:20px;white-space:nowrap}nav a{color:white}
table{border-collapse:collapse;width:100%;background:white;font-size:14px;font-variant-numeric:tabular-nums}td,th{text-align:right;padding:7px 10px;border-bottom:1px solid #d7e3e4}td:nth-child(2),th:nth-child(2){text-align:left}
small{display:block;font-size:12px;color:#576879}a{color:#046468}h2{margin-bottom:6px}.table{overflow:auto}b{color:#8c4413}</style>
<h1>Nasdaq 研究试排 · 五榜前 20</h1><b>C 级，仅供检查。未经当期资格和收益验证，不用于交易。</b>
<p>长线 2026-11-30，目录截至 11-27。短线 2026-12-15，第三次收件截至 12-16 12:24:46 UTC，早于 21:00:01 UTC 截止。均为固定快照。</p>
<p>长线列出事后隔离四只动量后的排名，原始名单保留。全部 60 个席位顺序不变，百分位随分母变化。年报只含原始直接金额可算子集。短线沿用第三次试排。风险缺失显示未知，不参与评分。</p>''']
    labels=['动量','毛利／总资产','等权组合','追涨','反转']
    html.append('<nav>'+''.join(f'<a href="#{k}">{v}</a>' for k,v in zip(LONG+SHORT,labels))+'<a href="#check">核查依据</a></nav>')
    export=[['榜单','信号日','名次','永久ID','代码','名称','得分','动量%','毛利资产比%','ROC10%','NATR14%','风险核验','状态']]
    for n,(k,g) in enumerate(zip(LONG+SHORT,groups)):
        p=HOLD.parent if n<3 else TAPE
        count=sum(bool(r['名次']) for r in g)
        src=link(p/(k+'.csv'),'全池与未评分原因')
        note=' · '+link(LATEST.parent/(k+'.csv'),'隔离前原榜') if n<3 else ''
        note+=(' · '+link(ORIGIN.parent/(k+'-敏感性.csv'),'第二套行情对照') if n in [0,2] else '')
        html.append(f'<section id="{k}"><h2>{labels[n]} · {g[0]["信号日"]}</h2>评分 {count:,} / {len(g):,}　待核或未评分 {len(g)-count:,}　{src}{note}<div class="table"><table><tr><th>名次</th><th>代码与名称</th><th>百分位</th><th>指标值</th><th>14 日 NATR</th></tr>')
        for r in g[:20]:
            export.append([labels[n]]+[r.get(key,'') for key in export[0][1:]])
            export[-1][5:7]=[r['证券名称'],r['百分位得分']]
            fields=[['动量%'],['毛利资产比%'],['动量%','毛利资产比%'],['ROC10%'],['ROC10%']][n]
            values=' / '.join(f'{float(r[x]):.2f}%' for x in fields)
            risk=f'{float(r["NATR14%"]):.2f}%' if r['NATR14%'] else '未知'
            html.append(f'<tr><td>{r["名次"]}</td><td>{escape(r["代码"])}<small>{escape(r["证券名称"])}</small></td><td>{float(r["百分位得分"]):.3f}</td><td>{values}</td><td>{risk}<small>{escape(r["风险核验"])}</small></td></tr>')
        html.append('</table></div></section>')
    csvfile(td/'五榜前20.csv',export)
    html.append('<section id="check"><h2>核查依据</h2><p>动量用 12 个连续月末首尾计算。组合按同池百分位等权，指标依次为动量与毛利资产比。追涨与反转使用同一 10 日涨跌幅，方向相反。</p>')
    html.append('<p>另一项测试保持原名单评分范围，使用同代码参考行情。1,897 / 1,915 只动量股有完整对照。缺失的 18 只固定原值。前 20 成员未变，动量与组合各有 %d、%d 席次序变化。代码相同不能证明证券连续或复权口径一致。</p>'%(boards[LONG[0]]['seats'],boards[LONG[2]]['seats']))
    for t,a in h['events'].items():
        docs=' '.join('<a href="'+x['url']+'">SEC '+x['form']+'</a>' for x in h['proof'] if x['t']==t)
        html.append(f'<p>{t} · {a["month"]}　{a["note"]} 同期两套收盘价的比值从 {a["before"]:.4f} 变成 {a["after"]:.4f}。{docs}</p>')
    html.append('<p>原件事后获取，仅能确认事件。未裁定哪套行情正确，未补写价格。短线 21 个末日待核键的公开报价未用于评分。</p>')
    html.append(' · '.join([link(PROOF.parent/'末日缺口.html','短线末日核查'),link(TAPE/'短线双榜.html','短线原榜'),link(ALIASES/'时段冲突.csv','同码时段冲突'),link(ORIGIN.parent/'价格差异.csv','动量逐股对照'),link(HOLD,'事件与来源')]))
    html.append('</section></html>')
    (td/PAGE).write_text(''.join(html),encoding='utf-8')
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=HOLD.parent) as tmp:
        td=Path(tmp)
        doc=verify(td)
        write(td/REPORT.name,doc)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==doc and all(sha(OUT/n)==h for n,h in doc['files'].items()),'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT),doc['long'])
