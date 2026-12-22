"""Recompute cross-quarter arithmetic from the complete position index and discriminate unknowns."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from filing_usage_bridge import PROOF as BRIDGE,SCOPE,SUP,POLICY as BASE
from filing_cross_period import FR,AMT
SCRIPT=Path(__file__)
OUT=WORK/'累计差额独立复算'/sha(SCRIPT)[:16]
PROOF=OUT/'独立位置复算.json'
POLICY=dict(BASE,目标='独立用 SEC 全部金额位置分区复算相邻期间，原始与重述日历不符时不比较。',独立验收='按主体、单位、时段和精确标签用 SQL 分别核位置、邻接、期间差额及匹配版本。混合披露的数值重合仅登记为待核。')
def run():
    guard(OUT,4<<30);cfg=read(SCOPE);prev=read(BRIDGE);source=read(SUP);meta=read(FR)
    check(sha(BRIDGE)=='f97e00ef36213be2921273aeb91b8e58a9fb5c9e6de6d7e43c574198d0f1b65f' and
        sha(FR)=='12277b1c9ad78df02dba38b15aa41163b7fb6e9244130626d5cf045f085fe649' and sha(SCOPE)==prev['source']
        and sha(SUP)==prev['supplier'] and sha(PLAN)==prev['plan'],'输入')
    paths=[]
    for part in meta['parts']:
        p=AMT/('%02d'%part['part'])/'金额.parquet';check(sha(p)==part['file'],'分区');paths.append(str(p))
    by={z['ordinal']:z['fields'] for z in source['version_rows']};items={u['rid']:u for u in source['entries']}
    original=[];series=[];pairs=[]
    for a,v in zip(cfg['anchors'],prev['rows'],strict=True):
        j=a['rid'];item=a['item'];u=items[j];orig=by[u['ar']];latest=by[u['mr']]
        check(v['rid']==j and v['ar']==orig[item] and v['mr']==latest[item],'对应')
        original.append((j,a['cik'],a['ns'],a['tag'],a['currency'],a['begin_day'],a['reportperiod'],orig['fiscalperiod'],latest['fiscalperiod'],orig[item] or None,latest[item] or None))
        for x in v['series']:series.append((j,x['pos'],x['start'],x['end'],x['value'],x['acc'],x['form'],x['filed']))
        for x in v['pairs']:pairs.append((j,x['cumulative'],x['prior'],Decimal(x['value']),'AR' in x['matches'],'MR' in x['matches']))
    with connect() as db:
        q=db.execute
        q('create temp table ref(j int,cik varchar,ns varchar,tag varchar,unit varchar,start0 date,end0 date,arlabel varchar,mrlabel varchar,a decimal(38,8),b decimal(38,8))')
        db.executemany('insert into ref values(?,?,?,?,?,?,?,?,?,?,?)',original)
        db.read_parquet(paths,hive_partitioning=False).create_view('facts')
        q("""create temp table src as select j,f.pos::int idx,f.start_day,f.end_day,f.raw_value,f.acc,f.form,f.filed,
           f.raw_value::decimal(38,8) val,f.start_day::date d0,f.end_day::date d1
           from facts f join ref r using(cik,ns,tag,unit)
           where f.member_cik=r.cik and f.start_day::date between r.end0-399 and r.start0 and f.end_day::date in (r.start0-1,r.end0)""")
        check(sorted(series)==q('select j,idx,start_day,end_day,raw_value,acc,form,filed from src order by j,idx').fetchall(),'原始语境')
        q("""create temp table combinations as select j,c.idx cum,p.idx prev,c.val-p.val v,coalesce(v=a,false) same_a,coalesce(v=b,false) same_b,
          c.acc later_id,p.acc earlier_id,c.filed<p.filed reverse_clock
          from src c join src p using(j,d0) join ref r using(j)
          where r.arlabel=r.mrlabel and right(r.arlabel,2) in ('Q2','Q3','Q4')
          and p.d1+1=r.start0 and c.d1=r.end0 and c.d0<r.start0""")
        check(sorted(pairs)==q('select j,cum,prev,v,same_a,same_b from combinations order by j,cum,prev').fetchall(),'差额重建')
        status=q("""with x as (select j,cum,bool_or(same_a) a1,bool_or(same_b) b1 from combinations group by j,cum)
           select j,case when arlabel!=mrlabel then 'PERIOD_LABEL_DRIFT' when ends_with(arlabel,'FY') then 'ANNUAL'
           when ends_with(arlabel,'Q1') then 'Q1' when count(cum)=0 then 'MISSING_PAIR'
           when bool_or(a1 and b1) and a=b then 'BOTH_UNCHANGED' when bool_or(a1 and b1) then 'PRIOR_VERSION_BRIDGE'
           when bool_or(a1) and bool_or(b1) then 'BOTH_OTHER_VERSIONS' when bool_or(a1) then 'ONLY_AR' when bool_or(b1) then 'ONLY_MR'
           else 'NEITHER' end classification from ref left join x using(j) group by j,arlabel,mrlabel,a,b order by j""").fetchall()
        check(status==[(v['rid'],v['status']) for v in prev['rows']],'分组')
        flips=q("select j,cum,prev from combinations where reverse_clock order by j,cum,prev").fetchall()
        bridged=q("""select j,cum, list(prev order by prev) filter(where same_a),list(prev order by prev) filter(where same_b)
            from combinations join ref using(j) where a<>b group by j,cum having bool_or(same_a) and bool_or(same_b) order by j,cum""").fetchall()
        check(len({x[0] for x in bridged})==26 and (257,29,[24],[25,26]) in bridged and (238,'PERIOD_LABEL_DRIFT') in status,'反例')
    outcome=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,bridge=sha(BRIDGE),facts=sha(FR),
        records=len(series),pairs=len(pairs),prior_filed_later=[list(x) for x in flips],groups=dict(Counter(x[1] for x in status)),
        same_cumulative=[list(x) for x in bridged],applied=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,outcome),len(series),len(pairs),len(bridged),len(flips));check(read(PROOF)==outcome,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
