"""07T diagnostic overlay. Compare the exact frozen scores to a title-conflict hold. No release."""
from collections import Counter
from fractions import Fraction as F
from pathlib import Path
from tempfile import TemporaryDirectory
from html import escape
import re
from center import M,check,sha,read,write,guard,external_output_lock
from trial_v32 import TARGET,task_check,bind,rank,csvfile,record,display,LABELS,NOTES,data,evaluate
from trial_risk_v32 import frame
from verify_trial_v32 import rows,scores
from normalize import connect

SCRIPT=Path(__file__).resolve()
OUT=TARGET/('类别隔离-'+sha(SCRIPT)[:12])
RISK=TARGET/'波动风险-e96c5570b941'
REPORT=OUT/'隔离对照.json'
def flag(name):
    # A bank can have Preferred in its issuer name. Only examine the actual instrument title.
    _,sep,title=name.rpartition(' - ')
    if not sep:return '未分出证券名称'
    label=' '.join(title.lower().split())
    if re.search(r'\bunits?\b|limited partner(?:ship)? interests?',label):return '单位或合伙权益'
    if re.search(r'\bdeposit[ao]ry\b|\bad[rs]s?\b',label):return '存托凭证'
    if re.search('closed end fund|business development company|real estate investment trust',label):return '仅有机构或基金类别'
    if 'beneficial interest' in label:return '受益权待核'
    if 'when-issued' in label:return '发行前交易待核'
    return '' if re.search(r'\b(?:ordinary|common) (?:stocks?|shares?)\b',label) else '未明确普通股'

def board(tmp,folder,doc,pool,holds,risks,original,i):
    key=list(LABELS)[i]
    old=rows(folder/(key+'.csv'))
    before={x['永久ID']:x for x in old}
    original_ids=[r['永久ID'] for r in old if r['名次']]
    check(rank(original,i)[0]==original_ids and len(before)==doc['pool'],'baseline')
    trial={s:v for s,v in original.items() if s not in holds}
    order,values,parts=rank(trial,i)
    n=len(order)
    fields=['price','gp'] if i==2 else ['gp' if i==1 else 'price']
    expected={s for s in original_ids if s not in holds}
    check(set(order)==expected,'exclusions')
    ref=[scores({s:original[s][k]*(-1 if i==4 else 1) for s in expected}) for k in fields]
    exact={s:F(sum(p[s] for p in ref),len(ref)*n) for s in expected}
    check(values==exact and order==sorted(exact,key=lambda s:(-exact[s],s)),'independent sort')
    table=[['名次','原名次','代码','证券名称','百分位得分','第一项百分位','第二项百分位','动量%' if i<3 else 'ROC10%',
        '毛利资产比%','入榜依据或未评分原因','原始说明','风险观察日','参考NATR14%','风险限制','永久ID','信号日','版本','范围']]
    body=[]
    for j,s in enumerate(order+sorted(original.keys()-expected),1):
        b=before[s]
        v=original[s]
        rf=risks[s]
        check(b['代码']==v['t']==rf['代码'] and b['证券名称']==pool[v['t']]['directory_name'],'key')
        why=('类别隔离，'+holds[s] if s in holds else b['入榜依据或未评分原因'] if s not in expected
             else NOTES[i] if j<=20 else '得分未进入前20')
        row=[j if s in expected else '',b['名次'],b['代码'],b['证券名称'],display(values.get(s)),display(parts[0].get(s)),
             display(parts[1].get(s)) if len(parts)==2 else '',b[table[0][7]],b['毛利资产比%'],why,
             b['入榜依据或未评分原因'],rf['风险观察日'],rf['快照NATR14%'],rf['状态或缺口'],s,doc['signal'],
             folder.name,'C级目录类别隔离对照，未核实正式资格']
        table.append(row)
        if j<=min(n,20):
            cells=[j,row[1],row[2],row[3],row[4],row[7] or '—',row[8] or '—',row[12] or '未知']
            body.append('<tr>'+''.join('<td>'+escape(str(c).removeprefix("'"))+'</td>' for c in cells)+'</tr>')
    csvfile(tmp/(key+'.csv'),table)
    csvfile(tmp/(key+'-Top20.csv'),table[:min(n,20)+1])
    check(len(rows(tmp/(key+'.csv')))==len(original) and rows(tmp/(key+'-Top20.csv'))==rows(tmp/(key+'.csv'))[:20],'export')
    changed=sum(x!=y for x,y in zip(order[:20],original_ids[:20]))
    new=len(set(order[:20])-set(original_ids[:20]))
    result=dict(eligible_observed=len(original),held=len(holds),baseline=len(original_ids),scored=n,
                missing=len(original)-n,changed_positions=changed,entrants=new,first=[before[s]['代码'] for s in order[:20]])
    section=f"""<section><h2>{LABELS[key]}　{doc['signal']}</h2>
    <p>{doc['stage']}。原评分 {len(original_ids):,}，隔离后 {n:,} / {len(original):,}。前 20 新进 {new} 只，{changed} 个名次变动。</p>
    <p><a href="{key}.csv">全榜与缺口</a>　<a href="{key}-Top20.csv">前 20</a>　<a href="../{folder.name}/联合清单.csv">原联合清单</a>　<a href="../{folder.name}/{key}.csv">原排名</a></p>
    <div><table><thead><tr><th>现名次</th><th>原名次</th><th>代码</th><th>名称</th><th>得分</th><th>{table[0][7]}</th><th>毛利资产比%</th><th>参考波动%</th></tr></thead>
    <tbody>{''.join(body)}</tbody></table></div></section>"""
    return result,section

def run():
    task_check()
    pins={}
    bind(RISK/'风险核对.json','6fc2bf4b09ef7a49cc96e346f8a30566fb7806ab9af2cb91f54852029fef1313',pins)
    guard(OUT)
    sections=[]
    summary={}
    cases=[['信号日','代码','永久ID','目录名称','供应商分类','隔离原因','原评分榜数']]
    with TemporaryDirectory(dir=TARGET) as td:
        tmp=Path(td)/'check'
        tmp.mkdir()
        for line in ['long','short']:
            folder,doc,_,pool=frame(line,pins)
            name=line+'.csv'
            bind(RISK/name,read(RISK/'风险核对.json')['files'][name],pins)
            risks={r['永久ID']:r for r in rows(RISK/name)}
            with connect() as db:
                db.execute("set timezone='UTC'")
                meta,_,raw,quotes,acts,reports=data(line,db,pins)
            orig=evaluate(line,meta,raw,quotes,acts,reports)
            check(orig.keys()==risks.keys() and pool.keys()==raw.keys(),'coverage')
            holds={}
            for t,r in sorted(pool.items()):
                sid=r['security_id']
                why=flag(r['directory_name'])
                if why:
                    holds[sid]=why
                    a=orig[sid]['price'] is not None
                    b=orig[sid]['gp'] is not None
                    cases.append([doc['signal'],t,sid,r['directory_name'],r['vendor_category'],why,
                                  int(a)+int(b)+int(a and b) if line=='long' else 2*int(a)])
            summary[line]=dict(holds=dict(Counter(holds.values())),source=folder.name,signal=doc['signal'],
                               cutoff=doc['cutoff'],received=doc['received'],boards={})
            for i in ([0,1,2] if line=='long' else [3,4]):
                result,section=board(tmp,folder,doc,pool,holds,risks,orig,i)
                summary[line]['boards'][list(LABELS)[i]]=result
                sections.append(section)
                print(line,list(LABELS)[i],{k:v for k,v in result.items() if k!='first'},flush=True)
        csvfile(tmp/'类别待核.csv',cases)
        page="""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
        <title>五榜证券类别隔离对照</title><style>body{background:#f2f5f4;color:#19373c;font:15px/1.65 system-ui,sans-serif;margin:auto;padding:3vw;max-width:1200px}
        section,header{background:white;padding:22px;margin:0 0 20px;border-radius:12px}header{border-top:5px solid #17695d}
        h1,h2{margin:0}a{color:#006c5d}div{overflow:auto}table{width:100%;border-collapse:collapse;white-space:nowrap;font-variant-numeric:tabular-nums}
        td,th{text-align:right;padding:6px 10px;border-bottom:1px solid #dae3e1}th{background:#def0eb}td:nth-child(3),td:nth-child(4){text-align:left}</style>
        <header><h1>五榜证券类别隔离对照</h1><p>V3.2　C 级历史快照。仅供研究，未验证收益和正式资格。</p>
        <p>原初筛分母不变。暂缓目录中证券类别有疑点的记录，按其余可评分股票重新计算各榜百分位。名称只用于发现疑点，不能证明普通股资格。毛利只用年报直接核实子集。</p>
        <p>长线 11 月 30 日当日风险未知，仅列 11 月 27 日参考值。短线风险日期为 12 月 15 日。14 日 NATR 不影响排名。</p>
        <a href="类别待核.csv">逐股隔离原因</a>　<a href="../波动风险-e96c5570b941/长短线研究试排与风险.html">原试排</a></header>"""
        (tmp/'五榜类别对照.html').write_text(page+''.join(sections)+'</html>')
        result=dict(grade='C',formal=False,returns_read=False,inputs=pins,code=sha(SCRIPT),summary=summary,
                    files={f.name:sha(f) for f in tmp.iterdir()})
        write(tmp/REPORT.name,result)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==result and all(sha(OUT/k)==v for k,v in result['files'].items()),'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT))

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
