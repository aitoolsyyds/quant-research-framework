"""Dec 15 short R2: isolated observed input revision. No access to outcomes or portal."""
from pathlib import Path
from collections import Counter,defaultdict
from tempfile import TemporaryDirectory
from html import escape
from fractions import Fraction as F
from center import M,guard,check,read,sha,write,external_output_lock
from trial_v32 import TARGET,TRIAL,TASK,task_check,record,csvfile,bind,data,evaluate,rank,LABELS,NOTES,display,clock
from trial_risk_v32 import frame
from verify_trial_v32 import rows
from increment_trial_v32 import RISK,advance,changes
from title_hold_v32 import flag,REPORT as HOLD
from show_trial_v32 import CSS
from normalize import connect

CODE=Path(__file__).resolve()
OUT=TARGET/('短线二次收件-'+sha(CODE)[:12])
REPORT=OUT/'二次收件试排.json'
SRC=M/'20261216-watch-r2'
SNAP=SRC/'初筛-49de90134dec.json'
SEED=TARGET/'短线增量回放-e6631012540b9234/风险检查点.json'


def intake(db,pins):
    folder,doc,files,before=frame('short',pins)
    meta,orig,_,old,events,_=data('short',db,pins)
    bind(SRC/'收件.json','d755fc85cf382b0c029d526382335aa362f1bed3f854ed24c5e4ac8d07f2de27',pins)
    bind(SNAP,'802ba369b32c06f6ccd30b9a138b0f1585451ef230324b5b13602646c87677ab',pins)
    bind(HOLD,'5b8a775cfc64ae5d0ed40b2beb415028f42c1518764160c47d0573955908ea27',pins)
    snap=read(SNAP)
    new=snap['meta']
    union=snap['rows']
    pool={r['symbol']:r for r in union if r['decision']=='ELIGIBLE_OBSERVED'}
    cols=['symbol','decision','security_id','financial_status','directory_name','vendor_exchange','vendor_delisted','vendor_first_price_date']
    def core(rs):return sorted(tuple(r[k] for k in cols) for r in rs)
    check(len(union)==5599 and len(pool)==2636 and core(orig)==core(union),'pool changed')
    check(new['signal_days']==doc['days'] and new['clock']==meta['clock'] and not new['outcomes_read'],'clock')
    check(all(before[t]['actions']==r['actions'] for t,r in pool.items()),'event change requires reclassification')
    paths={}
    for key,row in read(SRC/'收件.json')['pages'].items():
        paths[key]=bind(Path(row['path']),row['sha256'],pins)
        bind(Path(row['receipt']),row['receipt_sha'],pins)
        check(row['in_time'] and clock(row['received'])<=clock(doc['cutoff']),'time')
        name={'nasdaq':'nasdaqlisted.txt','tickers':'tickers.zip','actions':'actions.zip'}.get(key,key+'.csv')
        check(row['original']==sha(files[name]),'source')
    observed=old
    old=defaultdict(dict)
    current=defaultdict(dict)
    diff=['日期 代码 初筛编号 变化 原收盘 新收盘 原成交量 新成交量 原最低 新最低 原最高 新最高 原更新时间 新更新时间 原复权 新复权'.split()]
    counts={}
    for day in doc['days']:
        adjusted=[{},{}]
        for r in rows(files[day+'.csv']):
            t=r['ticker']
            check(day==r['date'] and day not in old[t],'r1 key')
            old[t][day]=tuple(r[k] or None for k in ('close','volume','lastupdated','low','high','close'))
            if t in pool:check(old[t][day]==observed[t][day],'r1 join')
            adjusted[0][t]=r['closeadj']
        for r in rows(Path(paths[day])):
            adjusted[1][r['ticker']]=r['closeadj']
            t=r['ticker']
            check(day==r['date'] and day not in current[t],'quote key')
            current[t][day]=tuple(r[k] or None for k in ('close','volume','lastupdated','low','high','close'))
        summary=Counter()
        for t in sorted(set(old)|set(current)):
            x,y=old.get(t,{}).get(day),current.get(t,{}).get(day)
            if x or y:summary['union']+=1
            if x:summary['old']+=1
            if y:summary['new']+=1
            fields=changes(x,y)
            if x and y and x[2]!=y[2]:fields.append('更新时间')
            adj=[z.get(t) for z in adjusted]
            if x and y and adj[0]!=adj[1]:fields.append('复权收盘')
            if not fields:continue
            x=x or (None,)*6
            y=y or (None,)*6
            summary['changed']+=1
            summary.update(fields)
            diff.append([day,t,pool.get(t,{}).get('security_id'),','.join(fields),*[v for i in (0,1,3,4,2) for v in (x[i],y[i])],*adj])
        counts[day]=dict(summary)
    check([d for d in counts if counts[d].get('changed')]==doc['days'][-2:],'scope')
    values=evaluate('short',new,pool,current,events,{})
    original=evaluate('short',meta,before,old,events,{})
    check(len(values)==len(pool) and original.keys()==values.keys(),'ranking keys')
    return folder,doc,pool,union,old,current,values,original,diff,counts,new


def risk(pins,days,pool,old,new):
    bind(SEED,'efed44a2c05f354da955f6db271a474aa30d6be1b1e6cc2632074c825ada6fea',pins)
    r=RISK/'风险核对.json'
    bind(r,'6fc2bf4b09ef7a49cc96e346f8a30566fb7806ab9af2cb91f54852029fef1313',pins)
    bind(RISK/'short.csv',read(r)['files']['short.csv'],pins)
    before={r['代码']:r for r in rows(RISK/'short.csv')}
    seeds=read(SEED)['risk']
    check(set(before)==pool.keys() and seeds.keys()=={t for t,v in before.items() if v['快照NATR14%']},'risk scope')
    results={}
    for t in sorted(pool):
        src=before[t]
        check(src['永久ID']==pool[t]['security_id'],'identity')
        if t not in seeds:
            results[t]=[None,None,src['状态或缺口'],'',0]
            continue
        base=seeds[t]['base']
        for d in days[:-2]:
            check(new[t][d]==old[t][d],'prefix')
            base=advance(*base,old[t][d],d,'2026-12-16')
        changed=''
        first=base
        last=base
        for d in days[-2:]:
            first=advance(*first,old[t][d],d,'2026-12-16')
            if not changed and set(changes(old[t][d],new[t][d]))-{'成交量'}:changed=d
            if not changed:
                check(d<=new[t][d][2]<='2026-12-16' and F(new[t][d][1])>=0,'bar')
                last=first
            else:last=advance(*last,new[t][d],d,'2026-12-16')
        v1=100*first[0]/first[1]
        v2=100*last[0]/last[1]
        check(abs(v1-float(src['快照NATR14%']))<1e-8,'prior risk')
        results[t]=[v1,v2,'仅提示',changed,0 if not changed else len(days)-days.index(changed)]
    return results


def boards(tmp,folder,pool,values,original,risks):
    overview={}
    fragments=[]
    holds={s:flag(pool[r['t']]['directory_name']) or ('有限责任公司权益待核' if r['t']=='GYRO' else '') for s,r in values.items()}
    check(sum(map(bool,holds.values()))==47,'held')
    for i in (3,4):
        k=list(LABELS)[i]
        order,score,_=rank(values,i)
        first,_,_=rank(original,i)
        prev={s:j for j,s in enumerate(first,1)}
        check(first==[r['永久ID'] for r in rows(folder/(k+'.csv')) if r['名次']],'before')
        alt,points,_=rank({s:v for s,v in values.items() if not holds[s]},i)
        alt_pos={s:j for j,s in enumerate(alt,1)}
        table=['名次 代码 证券名称 百分位得分 ROC10% 快照NATR14% 风险或缺口 入榜依据或未评分原因 永久ID 信号日 状态 初版名次 初版ROC10% 类别疑点 暂缓后名次 暂缓后百分位'.split()]
        for j,s in enumerate(order+sorted(values.keys()-score.keys()),1):
            v=values[s]
            t=v['t']
            risk=risks[t]
            notes=v['risk'].replace('NATR14 未核实',risk[2]).strip('，')
            why=(NOTES[i] if j<=20 else '得分未进入前20') if s in score else '，'.join(v['pwhy'])
            table.append([j if s in score else None,t,pool[t]['directory_name'],display(score.get(s)),display(v['price']),
                   display(risk[1]),notes,why,s,'2026-12-15','截止前二次试排 C',prev.get(s),display(original[s]['price']),holds[s],
                   alt_pos.get(s),display(points.get(s))])
        csvfile(tmp/(k+'.csv'),table)
        csvfile(tmp/(k+'-Top20.csv'),table[:21])
        check(order[:20]==alt[:20],'category affects leaders')
        overview[k]=dict(scored=len(order),missing=len(values)-len(order),top=[values[s]['t'] for s in order[:20]],
           changed=sum(prev.get(s)!=j for j,s in enumerate(order,1)),lost=len(prev.keys()-score.keys()),
           top_changed=sum(a!=b for a,b in zip(first[:20],order[:20])),category_review_n=len(alt))
        body=''
        for row in table[1:21]:
            body+='<tr>'+''.join('<td>'+escape(str(x) if x not in (None,'') else '—')+'</td>' for x in row[:7])+'</tr>'
        fragments.append(f"""<section><h2>{LABELS[k]}</h2><p>评分 {len(order):,} / {len(pool):,}　·　未评分 {len(pool)-len(order)}
       　·　前 20 名次变化 {overview[k]['top_changed']} 席</p><p class="links"><a href="{k}.csv">全榜及缺口</a>
        <a href="{k}-Top20.csv">前 20 明细</a></p><div class="scroll"><table><thead><tr><th>名次</th><th>代码</th><th>名称</th>
        <th>百分位</th><th>10 日涨跌幅 %</th><th>NATR14 %</th><th>风险及核验状态</th></tr></thead><tbody>{body}</tbody></table></div></section>""")
    return overview,fragments


def run():
    task_check()
    guard(OUT,4<<30)
    pins={}
    with connect() as db:
        folder,doc,pool,union,old,new,values,original,diff,counts,meta=intake(db,pins)
    risks=risk(pins,doc['days'],pool,old,new)
    changes0=[s for s in sorted(values) if values[s]['price']!=original[s]['price']]
    with TemporaryDirectory(dir=TARGET) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        csvfile(tmp/'联合清单.csv',[['代码','名称','永久ID','初筛状态','交易所状态']]+[
             [r['symbol'],r['directory_name'] or r['vendor_name'],r['security_id'],r['decision'],r['financial_status']] for r in union])
        csvfile(tmp/'行情变更.csv',diff)
        csvfile(tmp/'输入明细.csv',[['永久ID','代码',*doc['days'],'事件','缺失','异常']]+[
            [s,v['t'],*v['prices'],','.join(v['events']),','.join(pool[v['t']]['missing']),','.join(pool[v['t']]['flagged'])] for s,v in sorted(values.items())])
        csvfile(tmp/'波动变化.csv',['代码 永久ID 原NATR14% 新NATR14% 状态 递推起点 递推天数'.split()]+[
            [t,pool[t]['security_id'],*r] for t,r in risks.items()])
        summary,fragments=boards(tmp,folder,pool,values,original,risks)
        latest=max(map(clock,meta['received'].values()))
        page=f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
        <title>短线双榜 · 2026-12-15 二次收件</title><style>{CSS}</style><main><header><small>NASDAQ　/　研究试排　/　C 级</small>
        <h1>12 月 15 日短线双榜</h1><p>2026-12-01 至 2026-12-15　·　最后收件 {latest.strftime('%Y-%m-%d %H:%M:%S')} UTC</p>
        <p>截止为 12 月 16 日 21:00:01 UTC。此页仅展示截止前的历史快照，不能用于下单。</p></header>
        <section><h2>两次收件的差异</h2><p>{len(changes0)} 只股票的 10 日涨跌幅或评分资格变化。另查 47 只类别待核股票，暂缓评分后两榜各有
        {summary['roc10_trend']['category_review_n']:,} 只可评分，前 20 次序不变。</p><p>风险列为空时表示缺证。NATR 不参与排名。点击全榜可查看初版名次和类别待核情形。</p>
        <p class="links"><a href="联合清单.csv">初筛清单</a><a href="输入明细.csv">行情窗口</a><a href="行情变更.csv">修订明细</a><a href="波动变化.csv">风险复核</a></p></section>
        {''.join(fragments)}</main></html>"""
        (tmp/'短线双榜.html').write_text(page,encoding='utf-8')
        stats=dict(available=sum(v[1] is not None for v in risks.values()),changed=sum(v[0] is not None and abs(v[0]-v[1])>1e-9 for v in risks.values()),
                   recomputed=sum(bool(v[3]) for v in risks.values()))
        proof=dict(schema=TRIAL,line='short',signal=doc['signal'],version='V3.2.1-r2',grade='C',cutoff=doc['cutoff'],
             received=meta['received'],directory=meta['directory'],plan=sha(TASK),code=sha(CODE),pins=pins,pool=len(pool),union=len(union),
             revisions=counts,roc_changed=[values[s]['t'] for s in changes0],boards=summary,risk=stats,returns_read=False,formal=False,
             files={p.name:sha(p) for p in sorted(tmp.iterdir())},scope='两次实收差异。沿用原有事件警报，未核最终时刻和完整历史身份。仅供隔离研究。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==h for k,h in proof['files'].items()),'readback')
        record('07T.short',REPORT)
        print(REPORT,sha(REPORT),proof['roc_changed'],stats,summary)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
