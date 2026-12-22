"""Second implementation using Python calendar arithmetic and the full set of locator rows."""
from collections import defaultdict,Counter
from datetime import date,timedelta
from calendar import monthrange
from decimal import Decimal
from pathlib import Path
from center import M,V,read,sha,check,external_output_lock,guard
from governance import PLAN,WORK,RULE
from normalize import connect
from evidence import save_new
from filing_end_alignment import REPORT,DATA,RAW,POLICY as BASE
from filing_period_resume import REPORT as INDEX
from filing_period_index import Z
SCRIPT=Path(__file__)
OUT=WORK/'原始期末全量复验'/sha(SCRIPT)[:16]
PROOF=OUT/'日期独立对照.json'
POLICY=dict(BASE,独立验收='分注册号组用原始数组行号和十进制金额按日历独立重建核对。任何未覆盖金额、重叠主键、归因计数或边界反例不一致均保留未验状态。')
def geom(day,packed):
    d=date.fromisoformat(day)
    past=d.replace(day=1)-timedelta(days=1)
    end=d.replace(day=monthrange(d.year,d.month)[1])
    month=date.fromisoformat(packed)
    distances={p:abs((p-d).days) for p in (past,end)}
    best={p for p,n in distances.items() if n==min(distances.values())}
    result='OUTSIDE_NEAREST' if month not in best else 'TIE' if len(best)>1 else 'ALREADY_END' if d==month else 'NEAREST_END'
    return abs((month-d).days),result
def boundary():
    for day,packed,label in [('2024-02-29','20240229','ALREADY_END'),('2015-02-15','20150131','OUTSIDE_NEAREST'),
        ('2012-02-15','20120131','OUTSIDE_NEAREST'),('2026-04-15','20260331','TIE'),('2026-04-15','20260430','TIE'),
        ('2026-01-01','20251231','NEAREST_END'),('2024-02-15','20240229','NEAREST_END'),('2025-02-14','20250131','TIE')]:
        check(geom(day,packed)[1]==label,'边界 '+day)
def assess(row,facts):
    pack,line,count,field,k,cik,report,period,issuer,filed,day,form,subform,unit,amount=row
    gap,geo=geom(report,period)
    same=issuer==cik
    timely=day.replace('-','')==filed
    typed=form==subform
    matched=defaultdict(list)
    for idx,ed,fs,fo,ccy,value in facts:
        date_ok=ed==report
        unit_ok=ccy==unit
        amt_ok=amount!='' and Decimal(value)==Decimal(amount)
        src_ok=(fs,fo)==(day,form)
        if date_ok:matched['dated'].append(idx)
        if date_ok and unit_ok:matched['unit'].append(idx)
        if date_ok and unit_ok and amt_ok:matched['amount'].append(idx)
        if unit_ok and amt_ok and src_ok:matched['exact' if date_ok else 'alternate'].append(idx)
    counts=[len(matched[key]) for key in ('dated','unit','amount','exact','alternate')]
    index=int(matched['exact'][0]) if counts[3]==1 else None
    state=dict(OUTSIDE_NEAREST='OUTSIDE_NEAREST',TIE='TIE',ALREADY_END='SAME_END',NEAREST_END='SUPPORTED_ROUNDING')[geo]
    for problem,reason in [
        (not(same and timely and typed),'SUBMISSION_REVIEW'),(amount=='','EMPTY_SEC_AMOUNT'),
        (not facts,'NO_ACC_TAG'),(not counts[0] and counts[4],'OTHER_END_SAME_NUMBER'),
        (not counts[0],'NO_PERIOD'),(not counts[1],'UNIT_UNCONFIRMED'),(not counts[2],'NUMBER_UNCONFIRMED'),
        (not counts[3],'FORM_OR_FILING_DATE'),(counts[3]!=1 or counts[1]!=1,'MULTIPLE_CONTEXT')]:
        if problem:state=reason;break
    return (pack,line,count,field,k,cik,report,period,gap,same,timely,typed,len(facts),*counts,index,geo,state)
def run():
    boundary()
    guard(OUT,3<<30)
    r=read(REPORT)
    check(sha(REPORT)=='3c379a050ad32b97ea966324f9bc8b2370b2f4fdb4fda0c05def320dc724b0ae' and sha(DATA)==r['data'] and
        sha(Z)==r['source'] and sha(RAW)==r['direct'] and sha(INDEX)=='6333c6a58c1951e8d001774c4c7d3648b2f098de90830cc1040f178c7b202dd9','输入')
    partitions=read(Z)['parts']
    check(all(sha(Path(f))==v for f,v in partitions.items()),'金额分区')
    stats=defaultdict(Counter);shift=defaultdict(Counter);exceptions=set();review=[];checked=0
    cases=Counter()
    for x in read(RAW)['fields']:cases[x['pack'],x['num_line']]+=1
    with connect() as db:
        sql=db.execute
        sql("""create temp table base as select pack,num_line,count(*) n,field,possible_id,cik,reportperiod,period,issuer,
             filed,date,original_form,form,unit,amount,tag,taxonomy,cast(cik as bigint)%16 as part
             from read_parquet(?,hive_partitioning=false) where amount is not null group by all""",[list(partitions)])
        check(sql('select count(*),count(distinct(pack,num_line)) from base').fetchone()==(769224,769224),'定位')
        sql("create temp table registered as select *,cast(cik as bigint)%16 as part from read_parquet(?)",[str(DATA)])
        for f,h in sorted(read(INDEX)['parts'].items()):
            ref=Path(f);p=ref.parent/'定位.parquet'
            check(sha(ref)==h and sha(p)==read(ref)['file'],'事实位置')
            group=int(ref.parent.name)
            look=defaultdict(list)
            for c,acc,ns,tag,u,i,start,end,day,form,amt in sql("select * from read_parquet(?) where start_day is null",[str(p)]).fetchall():
                look[c,acc,ns,tag].append((i,end,day,form,u,amt))
            expected={(x[0],x[1]):x for x in sql("select * exclude(part) from registered where part=?",[group]).fetchall()}
            for row in sql("select * from base where part=?",[group]).fetchall():
                tax={'us-gaap':'us-gaap','ifrs':'ifrs-full'}[row[16].split('/')[0]]
                cand=look.get((row[5],row[4],tax,row[15]),[])
                v=assess(row[:15],cand)
                check(expected.pop(row[:2])==v,'独立结果 '+str(row[:2]))
                checked+=1
                for sums,is_on in [(stats,True),(shift,v[8]>0)]:
                    if is_on:sums[v[-1]].update(positions=1,fields=v[2])
                if v[8] and v[-1]!='SUPPORTED_ROUNDING':
                    review.append([v[0],v[1],v[4],v[3],v[6],v[7],v[-1],v[2]])
                    exceptions.add(v[4])
                if row[:2] in cases:
                    check(cases.pop(row[:2])==v[2] and v[-1]==('OTHER_END_SAME_NUMBER' if v[5]=='0001126874' else 'SUPPORTED_ROUNDING'),'原件核对')
            check(not expected,'未回查')
            print(group,checked,flush=True)
    for key,summary in [('stats',stats),('shifted',shift)]:
        check({k:[v['positions'],v['fields']] for k,v in summary.items()}==r[key],'计数')
    check(not cases and checked==769224 and len(exceptions)==176,'剩余申报')
    doc=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),snapshot=V,version=RULE,source=sha(REPORT),
        checked=checked,counts=r['stats'],shift=r['shifted'],exception_accessions=sorted(exceptions),
        fields=sum(x[-1] for x in review),positions=sorted(review),corrected=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,doc),doc['fields'])
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
