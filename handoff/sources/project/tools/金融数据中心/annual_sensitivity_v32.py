"""Isolated 07T coverage sensitivity. The frozen direct annual board remains authoritative for trials."""
from pathlib import Path
from tempfile import TemporaryDirectory
from fractions import Fraction as F
from html import escape

from center import M,check,sha,read,write,guard,external_output_lock
from trial_v32 import task_check,bind,rank,csvfile,record,display
from trial_risk_v32 import frame
from verify_trial_v32 import rows,scores
from verify_long_trial_v32 import ANNUAL


def run():
    task_check()
    pins={}
    folder,doc,_,pool=frame('long',pins)
    bind(ANNUAL/'长线复核-2d327acdb64b.json','1c64b0a59e6abfbc29e294765ca60c9144cae5b08bae74389a4982f3755a704b',pins)
    p=ANNUAL/'年报补证.json'
    bind(p,'b51de568d1d2fc04d7cd09d67ea7bd01418be654f7e6bb8e324073d7f3058e73',pins)
    name='逐股年报核对.csv'
    bind(ANNUAL/name,read(p)['files'][name],pins)
    facts={r['永久ID']:r for r in rows(ANNUAL/name)}
    raw={r['永久ID']:r for r in rows(folder/'输入明细.csv')}
    mom={r['永久ID']:r for r in rows(folder/'momentum_12_1.csv')}
    check(len(mom)==len(pool) and mom.keys()==raw.keys()==facts.keys(),'denominator')
    trial={}
    types={}
    for s,f in facts.items():
        x=raw[s]
        check(x['代码']==f['代码']==mom[s]['代码'],'symbol')
        g=None
        if f['原名次'] or f['核对用推导毛利']:
            check(f['申报编号']==x['SEC申报编号'] and not x['待核事项'].replace('split','').strip(),'filing')
            check(F(f['供应商资产'])==F(x['总资产USD'])>0 and f['原报资产状态']=='EQUAL','assets')
            gp=F(x['毛利USD'].lstrip("'"))
            if f['核对用推导毛利']:
                check(not f['原名次'] and f['原报毛利状态']=='NO_DIRECT_CONCEPT' and
                    gp==F(f['核对用推导毛利'].lstrip("'")),'direct conflict')
                types[s]='收入减成本'
            else:
                check(f['原报毛利状态']=='EQUAL','direct')
                types[s]='年报直接列示'
            g=gp/F(x['总资产USD'])
        price=F(x[doc['days'][-1]])/F(x[doc['days'][0]])-1 if mom[s]['名次'] else None
        trial[s]=dict(price=price,gp=g)
    code=sha(Path(__file__))
    dest=ANNUAL/('推导口径对照-'+code[:12])
    guard(dest)
    summary={}
    sections=[]
    with TemporaryDirectory(dir=ANNUAL) as scratch:
        tmp=Path(scratch)/'comparison'
        tmp.mkdir()
        for i,key,title in [(1,'gross_profit_assets','毛利资产比'),(2,'equal_weight','同池等权')]:
            original=rows(folder/(key+'.csv'))
            old=[r['永久ID'] for r in original if r['名次']]
            before={r['永久ID']:r for r in original}
            order,values,parts=rank(trial,i)
            eligible={s for s,r in facts.items() if (r['原名次'] or r['核对用推导毛利']) and (i==1 or mom[s]['名次'])}
            check(set(old)<=eligible==set(order),'membership')
            ref=scores({s:F(facts[s]['供应商毛利'].lstrip("'"))/F(facts[s]['供应商资产']) for s in eligible})
            other=scores({s:trial[s]['price'] for s in eligible}) if i==2 else {}
            calculated={s:F(ref[s]+other.get(s,0),i*len(eligible)) for s in eligible}
            check(calculated==values and sorted(calculated,key=lambda s:(-calculated[s],s))==order,'midrank')
            n=len(order)
            summary[key]=dict(previous=len(old),current=n,added=n-len(old),replaced=len(set(order[:20])-set(old[:20])),
                changed_positions=sum(x!=y for x,y in zip(order[:20],old[:20])),
                derived_in_top=sum(bool(facts[s]['核对用推导毛利']) for s in order[:20]))
            table=[['截止快照','永久ID','代码','名称','原榜名次','对照名次','对照得分','毛利口径','毛利资产比%','动量%',
                    '原始申报','缺口或原榜理由','风险','范围']]
            html=[]
            for j,s in enumerate(order+sorted(facts.keys()-eligible),1):
                r=before[s]
                v=trial[s]
                g=display(v['gp']*100) if v['gp'] is not None else ''
                row=[doc['signal'],s,r['代码'],r['证券名称'],r['名次'],j if j<=n else '',display(values.get(s)),
                     types.get(s,''),g,mom[s]['动量%'].lstrip("'"),facts[s]['申报编号'],r['入榜依据或未评分原因'],
                     r['风险'],'C级口径对照，非原榜或推荐']
                table.append(row)
                if j<=20:
                    cells=[j,row[2],row[3],row[4] or '原榜未评分',row[7],f'{float(g):.2f}%',f'{float(values[s]):.2f}']
                    html.append('<tr>'+''.join('<td>'+escape(str(c))+'</td>' for c in cells)+'</tr>')
            csvfile(tmp/(title+'.csv'),table)
            check(len(rows(tmp/(title+'.csv')))==len(pool),'file count')
            sections.append(f'<h2>{title}</h2><p>原榜 {len(old)} 只，对照 {n} 只。前 20 更换 {summary[key]["replaced"]} 只。'
                f'　<a href="{title}.csv">全池明细</a>　<a href="../../{folder.name}/{key}.csv">原榜</a></p>'
                '<div><table><thead><tr><th>对照名次</th><th>代码</th><th>公司</th><th>原名次</th><th>毛利口径</th>'
                '<th>毛利／资产</th><th>得分</th></tr></thead><tbody>'+''.join(html)+'</tbody></table></div>')
        page="""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>长线年报口径对照</title><style>body{margin:3% auto;padding:0 4%;max-width:1100px;color:#193038;font:16px/1.6 system-ui}
div{overflow:auto}td,th{padding:8px;border-bottom:1px solid #dce5e3;text-align:left;white-space:nowrap}
table{border-collapse:collapse;width:100%;font-size:14px}th{background:#e9f2ef}a{color:#05695b}h2{margin-top:36px}
strong{color:#965519}</style><main><p>NASDAQ 普通股　/　2026-11-30　/　V3.2 研究对照</p>
<h1>补入可推导毛利后，前 20 有何变化？</h1>
<strong>仅检查样本覆盖对排名的影响。C 级诊断，未验证预测效果，不构成推荐。</strong>
<p>初筛池 2,647 只。原榜限年报直接列示，另验同一份 10-K 同期美元收入和成本。两项金额分别匹配且差额与供应商毛利相同才纳入对照。
等权榜仅在动量和毛利都有值的集合内重算百分位。本月末波动风险未知，不参与排序。</p>
<p><a href="../逐股年报核对.csv">逐股财报证据</a>　<a href="../../长短线研究试排.html">原始五榜</a></p>"""+''.join(sections)+'</main></html>'
        (tmp/'长线年报口径对照.html').write_text(page,encoding='utf8')
        report=dict(code=code,inputs=pins,grade='C',formal=False,returns_read=False,signal=doc['signal'],
                 effects=summary,files={f.name:sha(f) for f in sorted(tmp.iterdir())})
        write(tmp/'口径影响.json',report)
        if not dest.exists():
            tmp.rename(dest)
        check(read(dest/'口径影响.json')==report and all(sha(dest/k)==v for k,v in report['files'].items()),'readback')
        import re
        check(page.count('<td>')==280 and all((dest/a).is_file() for a in re.findall('href="([^"]+)"',page)),'page')
        record('03',dest/'口径影响.json')
        print(dest,sha(dest/'口径影响.json'),summary)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()

