"""Preserve all historical reads and every subsequent event without inferring vendor availability."""
from collections import Counter,defaultdict
from decimal import Decimal
from pathlib import Path
from center import M,V,guard,check,read,sha,external_output_lock
from governance import RULE,PLAN,WORK
from normalize import connect
from evidence import save_new
from filing_amendment_usage import SCOPE as USAGE,USES
from filing_amendment_matrix import PAIRS,REPORT_OUT as MATRIX
from filing_amendment_verify import PROOF,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'历史引用逐笔修订影响'/sha(SCRIPT)[:16]
REPORT=OUT/'逐笔回查.json'
POLICY=dict(BASE,目标='按真实原始引用日逐笔列出修订版本与金额变化，避免多次申报重复计入历史引用。',
 判断规则='先按 SEC 申报日相对引用日分为此前、同日、未来，逐笔按同口径金额变化、同值、缺证分类。任一同日、未来或缺证不当作已知。每笔已查变化不代表所有修订都完整，更不代表当时已知或应改值。',
 业务边界='只追查已有试算差异清单的原始输入，禁止计算新因子。需另验历史供应商可用时间、原始和重述维度、实际证券资格与依赖。')
def run():
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=read(USAGE);tasks=cfg['tasks']
    check(sha(PROOF)=='4890a3d27fc5625f41c0a7f1412962750c756ffc83d1051af6f7163273246396' and sha(MATRIX)==read(PROOF)['source']
      and sha(PAIRS)==read(MATRIX)['source'] and sha(USAGE)=='ac8b600cd760b168a834f6ef5f0c43e58d89ffe46adc6dd7a1440d8417c7b00e'
      and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V,'前件')
    index={(r['ordinal'],r['item'],r['observation_date']):r for r in cfg['rows']}
    by=defaultdict(list)
    with connect() as db:
        db.read_parquet(str(PAIRS)).create_view('p')
        db.read_parquet(str(USES)).create_view('u')
        cur=db.execute("""select u.ordinal,p.item,u.observation_date,p.rid,p.ticker,p.dimension,p.date,p.reportperiod,
            p.cik,p.acc,p.security_id,p.ar,p.mr,p.ns,p.tag,p.begin_day,p.currency,p.pos,p.raw_value,p.status0,
            p.revised,p.form,p.stamp,p.filed,p.step_no,p.concurrent_n,p.clock_risk,p.comparison,p.new_pos,p.new_value,p.matches_ar,p.matches_mr
            from u join p using(ticker,dimension,date,reportperiod,cik,acc,security_id,item,ar)
            order by 1,2,3,p.step_no""")
        names=[d[0] for d in cur.description]
        for row in cur.fetchall():by[row[:3]].append(dict(zip(names,row)))
    check(len(index)==1265 and index.keys()==by.keys(),'全引用')
    totals=Counter();counts=Counter();spans=Counter();pairs=Counter();targets=set();details=[];links=defaultdict(set)
    dimensions=['ticker','dimension','date','reportperiod','cik','acc','item','security_id','ar','mr','ns','tag','begin_day','currency','pos','raw_value']
    for key,rows in by.items():
        x=index[key];day=x['observation_date'];ord_key=x['ordinal'];hits=[];earlier=[];marker=[]
        check([r['revised'] for r in rows]==x['chain'],'时序完整')
        for j,r in enumerate(rows,1):
            k=r['revised'];t=tasks[k]
            check(all(r[n]==x[n] for n in dimensions) and r['status0']==x['status'] and j==r['step_no']
              and t['filingDate']==r['filed'] and t['acceptanceDateTime']==r['stamp']
              and t['form']==r['form'] and not r['clock_risk'] and r['concurrent_n']==1,'定位')
            span='EARLIER' if r['filed']<day else 'SAME_DAY' if r['filed']==day else 'FUTURE'
            if j==1:check(x['first']==span,'首项')
            r['timing']=span
            counts[r['comparison']]+=1;links[k].add(r['rid'])
            if r['comparison'] in ('CHANGED','SAME'):
                check((Decimal(r['raw_value'])==Decimal(r['new_value']))==(r['comparison']=='SAME'),'直接值')
                if r['comparison']=='CHANGED':
                    hits.append(r);targets.add((r['acc'],k,r['rid']))
                    if span=='EARLIER':earlier.append(r)
                    if span=='EARLIER':
                        marker.append(('BOTH' if r['matches_mr'] else 'AR') if r['matches_ar'] else ('MR' if r['matches_mr'] else 'NEITHER'))
        group=('EARLIER_CHANGE' if earlier else 'SAME_DAY_CHANGE' if any(r['timing']=='SAME_DAY' for r in hits) else 'FUTURE_CHANGE' if hits
              else 'ALL_SAME' if all(r['comparison']=='SAME' for r in rows) else 'PARTIAL_SAME' if any(r['comparison']=='SAME' for r in rows) else 'UNRESOLVED')
        totals[group]+=1;spans[x['first']]+=1
        if marker:pairs['+'.join(sorted(set(marker)))]+=1
        details.append(dict(key=list(key),before_after=group,read=x,events=rows,eligible=False,availability='UNPROVEN',applied=False))
    check(len(links)==266 and dict(spans)==cfg['first'] and sum(counts.values())==1321 and sum(totals.values())==1265
       and totals['EARLIER_CHANGE']==22 and len(targets)==14,'分母')
    result=dict(policy=POLICY,program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),source=sha(PROOF),
        scope=sha(USAGE),input=sha(USES),reads=dict(totals),first=dict(spans),events=dict(counts),earlier_match=dict(pairs),
        targets=[list(t) for t in sorted(targets)],details=details,eligible=False,applied=0)
    print(save_new(REPORT,result),totals,pairs);check(read(REPORT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
