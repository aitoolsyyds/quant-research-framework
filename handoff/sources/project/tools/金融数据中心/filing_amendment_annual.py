"""Test the Q4 arithmetic hypothesis across all changed domestic 10-K quarterly facts."""
from datetime import date,timedelta
from decimal import Decimal
from collections import Counter
from pathlib import Path
import zipfile,json
from center import M,V,read,sha,guard,check,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from filing_amendment_q4_check import PROOF as CASE,POLICY as BASE
from filing_amendment_matrix import PAIRS,REPORT_OUT as REPORT,FACTS,RAW,BOUND,CLOCK
from filing_amendment_verify import PROOF as REPLAY
from filing_amendment_facts import source
SCRIPT=Path(__file__)
OUT=WORK/'全量修订季度倒算风险'/sha(SCRIPT)[:16]
PROOF=OUT/'第四季跨版本试验.json'
POLICY=dict(BASE,范围='所有 10-K 报送中原始季度字段出现同语境金额变化的 81 项。限定美元或原始记账币种，不改变年度或季度实际期末。未披露的季度不能据此补算。',
 判断规则='同注册号、同标准标签、同记账币种、同一财年起点。年度须为两份指定申报的直接年度值，累计九个月截止日须紧邻第四季开始。逐个保留所有比较栏与披露日期。仅以原报前已申报且无时钟冲突的九个月数值做原始对照，后报和比较期数据不视为历史已知。禁止用数值反向选择证券或替换源值。',
 独立验收='按原始 ZIP 提取并与全包位置交叉复核。用 AMAG 已追到原件的年报、三季报及修订前后对照验证。数值命中为解释线索，非供应商公式或错误认定。')
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=read(BOUND)
    check(sha(CASE)=='7accc6b7e362360964b1b77ebba887dc25f96bc511133d285d14d98671cfbf82' and
          sha(REPLAY)=='4890a3d27fc5625f41c0a7f1412962750c756ffc83d1051af6f7163273246396' and
          sha(REPORT)==read(REPLAY)['source'] and sha(PAIRS)==read(REPORT)['source'] and sha(BOUND)==read(REPORT)['binding']
          and sha(CLOCK)==cfg['sources'][str(CLOCK)] and cfg['plan']==sha(PLAN) and
          sha(source)=='5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e'
          and all(sha(Path(k))==h for k,h in cfg['refs'].items()),'前件')
    with connect() as db:
        db.read_parquet(str(PAIRS)).create_view('p')
        db.read_parquet(str(CLOCK)).create_view('t')
        db.read_parquet(list(cfg['refs'])).create_view('f')
        q=db.execute
        q("""create temp table cases as select *,strftime(begin_day::date-1,'%Y-%m-%d') as nine from p
             where dimension='ARQ' and form='10-K/A' and comparison='CHANGED'""")
        cur=q('from cases order by rid');names=[d[0] for d in cur.description]
        rows=[dict(zip(names,x)) for x in cur.fetchall()]
        check(len(rows)==81 and all(not v['amended'] and not v['clock_risk'] for v in rows),'分母')
        q("""create temp table loc as select c.rid,f.pos,f.acc,f.filed,f.form,f.start_day,f.end_day,
              f.raw_value,f.cik from cases c join f on c.cik=f.cik and c.ns=f.ns and c.tag=f.tag and c.currency=f.unit
              and f.end_day in (c.nine,c.reportperiod)""")
        spots=q("""select distinct l.rid,l.pos,l.acc,l.filed,l.form,l.start_day,l.end_day,l.raw_value,
             t.raw_time,t.clock_conflict,t.report_raw from loc l left join t on t.cik=l.cik and t.accession=l.acc
             and t.filed=l.filed and t.form=l.form order by 1,2""").fetchall()
    results={};stats=Counter()
    with zipfile.ZipFile(source) as z:
        for r in rows:
            rid=r['rid'];day=r['reportperiod'];start=r['begin_day'];nine=r['nine'];c=r['cik']
            check((date.fromisoformat(start)-timedelta(days=1)).isoformat()==nine,'季末')
            raw=json.loads(z.read('CIK'+c+'.json'),parse_float=Decimal)
            check(int(raw['cik'])==int(c),'主体')
            seq=raw['facts'][r['ns']][r['tag']]['units'][r['currency']]
            items=[x[1:] for x in spots if x[0]==rid]
            actual=[(int(pos),a,d,f,s,e,Decimal(v)) for pos,a,d,f,s,e,v,*_ in items]
            wanted=[(j,x['accn'],x['filed'],x['form'],x.get('start'),x['end'],Decimal(x['val'])) for j,x in enumerate(seq) if x['end'] in (nine,day)]
            check(Counter(actual)==Counter(wanted),'原始位置')
            def annual(k):
                return [x for x in items if x[1]==k and x[5]==day and x[4] and
                     350<=(date.fromisoformat(day)-date.fromisoformat(x[4])).days+1<=380]
            orig=annual(r['acc']);new=annual(r['revised']);evidence=[];prior=[];future=[];uncertain=[]
            if len(orig)!=1 or len(new)!=1:status='ANNUAL_NOT_SINGLE'
            elif orig[0][4]!=new[0][4] or orig[0][7]!=r['raw_time'] or new[0][7]!=r['stamp']:status='ANNUAL_BINDING'
            else:
                s=orig[0][4]
                for j,x in enumerate(items):
                    if x[4]!=s or x[5]!=nine:continue
                    val=Decimal(x[6]);a=Decimal(orig[0][6])-val;b=Decimal(new[0][6])-val
                    if not x[7] or x[8] or x[3] not in ('10-Q','10-Q/A') or not x[9]:kind='UNVERIFIED'
                    elif x[7]<r['raw_time'] and x[9]==nine:kind='PRIOR'
                    elif x[7]>r['raw_time']:kind='SUBSEQUENT'
                    else:kind='UNVERIFIED'
                    if kind=='PRIOR':prior.append(j)
                    elif kind=='SUBSEQUENT':future.append(j)
                    else:uncertain.append(j)
                    evidence.append(dict(index=j,kind=kind,base=str(a),changed=str(b),equal_ar=a==r['ar'],equal_mr=b==r['mr'],
                        delta_to_direct=str(b-Decimal(r['new_value']))))
                old={Decimal(items[i][6]) for i in prior}
                both=any(e['kind']=='PRIOR' and e['equal_ar'] and e['equal_mr'] for e in evidence)
                if not old:status='NO_VERIFIED_PRIOR'
                elif len(old)>1:status='MULTIPLE_PRIOR_AMOUNTS'
                elif both and Decimal(r['new_value'])!=r['mr'] and any(Decimal(items[i][6]) not in old for i in future):status='CROSS_VERSION_RISK'
                elif both:status='BOTH_DERIVABLE'
                else:status='OTHER'
            stats[status]+=1
            results[str(rid)]=dict(request=r,lines=[list(x) for x in items],annual_before=[list(x) for x in orig],
               annual_after=[list(x) for x in new],comparisons=evidence,status=status,eligible=False)
    check(results['11703']['status']=='CROSS_VERSION_RISK' and sum(stats.values())==81,'已知例')
    result=dict(policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),case=sha(CASE),source=sha(REPLAY),
        counts=dict(stats),rows=results,eligible=False,applied=0)
    print(save_new(PROOF,result),stats);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
