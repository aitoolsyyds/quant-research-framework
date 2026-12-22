"""Replay comparative values against SEC instances and date each cross-filing arithmetic hypothesis."""
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from datetime import datetime
from center import M,V,guard,read,check,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_amendment_forms_check import inspect
from filing_comparative_sources import SCOPE,REPORT,BASIS,POLICY as BASE
from filing_revision_replay import parse
SCRIPT=Path(__file__)
OUT=WORK/'后报逐版本复算'/sha(SCRIPT)[:16]
PROOF=OUT/'时序证据.json'
POLICY=dict(BASE,目标='独立读取财务实例、披露接收时间与精度，判明每种算术组合是否能同时观察。',范围='12 次比较，10 个原始字段期间组合，全部 43 件及 144 处引用，保留重复。',判断规则='按申报接收时刻分组，同时更新年度、九个月和直接值。年度减累计的可复现时间不得早于两个来源的接收时间。无实例、口径冲突或时钟不足保持待核。',核验依据='主件申报头、原始实例语境、货币和精度、两种 XML 解析与归档行。',失败恢复='按相同范围复验已完成件，原件变动时停止并保留旧回执。',业务边界='接收先后只限 SEC 证据。不得视为供应商实际已知或推算的时间。不同报表的差值不能自动当作直接披露或合法更正。')
def assemble(observations,v):
    latest={};series=[];event=defaultdict(list)
    for x in observations:event[x['time']].append(x)
    for time in sorted(event,key=datetime.fromisoformat):
        batch=defaultdict(list)
        for x in event[time]:
            if not x['excluded']:batch[x['kind']].append(x)
        for key,group in batch.items():
            latest[key]=group[0] if len(group)==1 and group[0]['verified'] else None
        def number(k):return Decimal(latest[k]['amount']) if latest.get(k) else None
        annual,nine,direct=map(number,['YEAR','NINE','Q4'])
        delta=annual-nine if annual is not None and nine is not None else None
        series.append(dict(stamp=time,inputs={k:r['acc'] if r else None for k,r in latest.items()},
             quarter=str(direct) if direct is not None else None,delta=str(delta) if delta is not None else None,
             same_document=bool(delta is not None and latest['YEAR']['acc']==latest['NINE']['acc']),
             equals_ar=delta is not None and delta==v['ar'],equals_mr=delta is not None and delta==v['mr'],
             equals_direct=delta is not None and direct is not None and delta==direct))
    return series
def run():
    guard(OUT,4<<30);cfg=read(SCOPE);src=read(REPORT);raw=read(BASIS)
    check(cfg['source']==sha(BASIS) and src['scope']==sha(SCOPE) and cfg['plan']==sha(PLAN)
       and len(src['files'])==43 and set(cfg['tasks'])==set(src['files']),'范围')
    records=[];index=defaultdict(list);docs={};status=Counter()
    for rid,r in raw['rows'].items():
        for x in r['series']:
            v=r['request'];k=x['acc'];i=len(records)
            index[k].append(dict(v,rid=i,begin_day=x['begin'],reportperiod=x['end'],candidate=x['amount']))
            records.append(dict(x,rid=rid))
    check(len(records)==144 and set(index)==set(src['files']),'引用')
    OUT.mkdir(exist_ok=True,parents=True)
    for k,items in index.items():
        ref=src['files'][k];f=Path(ref['path']);t=cfg['tasks'][k];p=OUT/(k+'.json')
        check(sha(f)==ref['digest'] and sha(f.with_suffix('.txt.json'))==ref['source'],'摘要')
        if not p.exists():
            doc=inspect(t,ref,items)
            doc.pop('risks',None)
            if doc['state']=='READ':
                seq,dh,ctx,units,facts,head,num=parse(f.read_bytes(),{v['tag'] for v in items})
                check(dh==doc['instance'],'实际实例')
                attrs={pos:d for pos,ns,tag,d,n in facts}
                for row in doc['results']:
                    row['precision']=[dict(pos=h[0],decimals=attrs[h[0]].get('decimals'),precision=attrs[h[0]].get('precision'),
                       unit=attrs[h[0]].get('unitRef')) for h in row['hits']]
            save_new(p,dict(scope=sha(SCOPE),program=sha(SCRIPT),**doc))
        d=read(p);docs[k]=sha(p)
        check(d['scope']==sha(SCOPE) and d['program']==sha(SCRIPT) and d['receipt']==ref,'原件变化')
        hits={v['rid']:v for v in d['results']}
        if d['state']=='READ':check(hits.keys()=={x['rid'] for x in items},'位置')
        for item in items:
            i=item['rid'];ev=records[i];out=hits.get(i);check(t['acceptanceDateTime']==ev['time'] and t['cik']==item['cik'],'主体时间')
            state=out['status'] if out else d['state'];status[state]+=1
            ev.update(state=state,verified=state=='MATCH' and d['header']['checks']['timestamp'],reference=i,
                primary_period=t['reportDate']==ev['end'],source_form=t['form'],suffix_difference=ev['form']!=t['form'])
    result={};counts=Counter()
    for rid,r in raw['rows'].items():
        v=r['request'];obs=[x for x in records if x['rid']==rid];series=assemble(obs,v)
        at,=[e for e in series if e['stamp']==v['raw_time']];end=series[-1]
        check(all(all(not acc or cfg['tasks'][acc]['acceptanceDateTime']<=e['stamp'] for acc in e['inputs'].values()) for e in series),'未来数据')
        classification='UNRESOLVED' if not end['equals_mr'] else 'BOTH' if end['equals_direct'] else 'ARITHMETIC_ONLY'
        counts[classification]+=1
        result[rid]=dict(request=v,rows=obs,series=series,initial=at,final=end,status=classification,eligible=False)
    doc=dict(program=sha(SCRIPT),policy=POLICY,source=sha(BASIS),input=sha(REPORT),version=RULE,plan=sha(PLAN),snapshot=V,
        documents=docs,observations=dict(status),rows=result,counts=dict(counts),eligible=False,applied=0)
    print(save_new(PROOF,doc),status,counts);check(read(PROOF)==doc,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
