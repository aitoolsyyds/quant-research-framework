"""Second implementation: process each fiscal year and each EDGAR issuer independently."""
from collections import Counter,defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from filing_q4_bridge import ALL,YTD,ANNUAL,LINKS,SUMMARY,BIND,FREEZE,ROWS,FIELDS,BINDING,setup,POLICY as BASE
from filing_versions_qa import stream,grouped,next_group
SCRIPT=Path(__file__)
OUT=WORK/'四季度原报差额独立复验'/sha(SCRIPT)[:16]
PROOF=OUT/'复验.json'
POLICY=dict(BASE,独立验收='按代码及财年顺序读取原始列表。先按申报日切开，再独立检查每份原年报和原季度版本，不通过年度值选择季度。按主体、申报号与标签反查公司事实的原始年度及此前累计行号。')
def periods(rows):
    year={};slices=defaultdict(list);anchors=[]
    for ticker,dim,fp,day,end,r,c,g in rows:
        v=tuple(int(x) if x else None for x in (r,c,g))
        if dim=='ARY':
            check((day,end) not in year,'同期年报')
            year[day,end]=v
        elif fp.endswith('Q4'):anchors.append((ticker,day,end,fp[:4],v))
        else:slices[fp[-2:]].append((day,end,v))
    for t,day,end,fy,flow in anchors:
        annual=year.get((day,end))
        pools=[sorted(r for r in slices[fp] if r[0]<day) for fp in ('Q1','Q2','Q3')]
        ends=[{v[1] for v in p} for p in pools]
        ds=[min(e) if e else None for e in ends]
        if annual is None:state='NO_ANNUAL'
        elif not all(pools):state='INCOMPLETE'
        elif any(len(e)!=1 for e in ends):state='AMBIGUOUS'
        elif not ds[0]<ds[1]<ds[2]<end:state='ORDER'
        else:state='ALIGNED'
        def derive(order,i):
            if state!='ALIGNED':return None
            amounts=[p[order][2][i] for p in pools]
            if annual[i] is None or None in amounts:return None
            return annual[i]-sum(amounts)
        yield (t,day,end,fy,*flow,annual is not None,*(annual or (None,)*3),state,*ds,*(len(p) or None for p in pools),
          *(p[j][0] if p else None for j in (0,-1) for p in pools),*(derive(j,i) for j in (0,-1) for i in range(3)))
def replay(db):
    sql=db.execute
    db.read_parquet(list(read(BIND)['parts']),hive_partitioning=False).create_view('raw')
    db.read_parquet(str(ALL)).create_view('a')
    db.read_parquet(str(FIELDS)).create_view('f')
    db.read_parquet(str(LINKS)).create_view('l')
    db.read_parquet(str(ANNUAL)).create_view('b')
    db.read_parquet(str(YTD)).create_view('y')
    db.read_parquet(list(read(BINDING)['loc'].values()),hive_partitioning=False).create_view('loc')
    actual={(r[0],r[1],r[2]):r for r in stream(sql("select * from a"))}
    check(len(actual)==182307,'原报四季')
    counts=Counter()
    for _,rows in grouped(sql("""select ticker||':'||left(fiscalperiod,4) as id,ticker,dimension,fiscalperiod,date,reportperiod,revenue,cor,gp
        from raw where dimension in ('ARQ','ARY') order by id""")):
        for item in periods(rows):
            check(actual.pop(item[:3])==item,'差额 '+str(item[:3]))
            counts[item[11]]+=1
    check(not actual,'多余记录')
    sql("""create temp table targets as select * from f where item in ('revenue','cor') and dimension='ARQ' and fiscalperiod like '%-Q4'""")
    check(sql("""select count(*) from targets s full join l using(ordinal,item) where s.ordinal is null or l.ordinal is null or
        (s.cik,s.acc,s.original_form is not null,s.tag,s.taxonomy_ns,s.unit,s.old_value,s.mr_value,s.date,s.reportperiod,s.support,s.previous_period,s.position_idx,s.raw_value)
        is distinct from (l.cik,l.acc,l.acc is not null,l.tag,l.taxonomy_ns,l.unit,l.old_value,l.mr_value,l.date,l.reportperiod,l.support,l.previous_period,l.position_idx,l.raw_value)""").fetchone()==(0,),'旧字段')
    check(sql("""select count(*) from l left join a on a.ticker=l.code and a.date=l.date and a.reportperiod=l.reportperiod
        where a.ticker is null or (l.old_value,l.annual,l.first_sub,l.last_sub,l.alignment,l.d3,l.first3,l.last3) is distinct from
        (if(item='cor',a.cor,a.revenue),if(item='cor',yc,yr),if(item='cor',first_c,first_r),if(item='cor',last_c,last_r),a.alignment,a.d3,a.first3,a.last3)""").fetchone()==(0,),'年度参照')
    expected=Counter(stream(sql("select * from b")))
    follow=Counter(stream(sql("""select ordinal,item,start_day,annual_position,annual_sec,interim_acc,form_name,position_idx,filed_day,interim_sec,residual from y""")))
    n1=sum(expected.values());n2=sum(follow.values())
    selected=grouped(db.cursor().execute("""select cik,ordinal,item,acc,original_form,date,reportperiod,previous_period,taxonomy_ns,tag,unit,
       old_value,mr_value,d3,first3,last3,annual,yr_n,versions,old_hits,mr_hits,corroborated,support
       from l join (select ordinal,item,original_form from f) using(ordinal,item) order by cik"""))
    source=grouped(db.cursor().execute("""select cik,acc,form_name,filed_day,start_day,end_day,taxonomy_ns,tag,unit,position_idx,raw_value
       from loc where cik in (select distinct cik from l) order by cik"""))
    key,available=next_group(source);states=Counter();total=0
    for cik,rows in selected:
        check(cik<=key,'索引顺序')
        annuals=defaultdict(list);interims=defaultdict(list)
        if cik==key:
            for acc,form,day,start,end,ns,tag,unit,pos,raw in available:
                if not start:continue
                diff=(date.fromisoformat(end)-date.fromisoformat(start)).days
                if 349<=diff<=379:annuals[acc,form,day,end,ns,tag,unit].append((start,pos,raw))
                if form in {'10-Q','10-QT','10-Q/A','10-QT/A'}:interims[start,end,ns,tag,unit].append((acc,form,pos,day,raw))
            key,available=next_group(source)
        for r in rows:
            n,it,acc,form,day,end,prior,ns,tag,unit,old,mr,q3,first,last,reported=r[:16]
            yrs=annuals[acc,form,day,end,ns,tag,unit]
            found=oldn=newn=paired=0
            for start,pos,raw in yrs:
                expected[n,it,start,end,pos,raw]-=1
                for other,typ,seq,at,amount in interims[start,prior,ns,tag,unit]:
                    if other==acc or at>=day:continue
                    value=Decimal(raw)-Decimal(amount)
                    follow[n,it,start,pos,raw,other,typ,seq,at,amount,value]-=1
                    found+=1;oldn+=value==old;newn+=value==mr
                    paired+=value==old and Decimal(raw)==reported and at in (first,last) and q3==prior
            check((len(yrs),found,oldn,newn,paired)==r[16:21],'累计复算 '+str((n,it)))
            if r[-1]=='MR_ONLY':states['OLD' if oldn else 'MR' if newn else 'OTHER' if found else 'UNRESOLVED']+=1
            total+=1
    check(total==56504 and key=='~' and not any(expected.values()) and not any(follow.values()),'行号对账')
    return dict(coverage=dict(counts),annual=n1,interim=n2,fields=total,matched=dict(states))
def run():
    guard(OUT,4<<30)
    s=read(SUMMARY)
    check(sha(SUMMARY)=='d7b36d0a4b9205c3ad36011cd6f6e72deebb9636a7acc0716cfad783ad23a439' and
       sha(FREEZE)==s['binding'] and setup()==read(FREEZE) and all(sha(SUMMARY.parent/k)==v for k,v in s['files'].items()),'分区')
    with connect() as db:
        r=replay(db)
    check(r['coverage']==s['coverage'] and sum(r['matched'].values())==216,'实际覆盖')
    result=dict(plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,program=sha(SCRIPT),source=sha(SUMMARY),stats=r,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),r)
    check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
