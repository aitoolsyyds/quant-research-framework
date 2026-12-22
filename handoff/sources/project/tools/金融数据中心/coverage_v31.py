"""V3 GP availability audit. No prices, labels, scoring or substitute selection."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter
import publication_joint_lookup as archive
from research_v31 import TASKS, GP, ROC, NATR, registry, register, warning, WARN
from center import M, guard, read, sha, check, write, external_output_lock, now
from normalize import connect
from research_v3 import MOM, PLAN
from research_gp_links import REPORT as LINKS
from research_gp_forms import REPORT as FORMS
from research_delivery import REPORT as DELIVERY
from research_gp_packages import persist


HERE=Path(__file__)
BASE=M/'V3.1研究分级'/sha(HERE)[:16]
PREV = M/'V3.0同池复核与财报时点-1cb70b69a236a59b.json'
INDEX = PLAN/'首批研究核验-v1/逐批索引.parquet'
PINS = {PREV:'e8b219b1150ac6c050d50add8c36735539fcd470384d9c8006ad38e397b68724',
        INDEX:'880a08a88dde072d0f83ace3abf487b47a30a3819060a30309f02fdec4e73cc7',
        LINKS:'7def3fa3328677c25d0b41f1ee4d4c4c6d5c3c4e06feda4e4b86eee2cc086552',
        FORMS:'97129f92007d42ab78387720b6c9c63b71f50abc1e9bf50758315c367621179f',
        DELIVERY:'efd88b4e3bd883304bcb870aad0abe4b5a6e0540c0034a214a876e20ce906708'}


def bind(db):
    pins=dict(PINS)
    for f,h in pins.items():
        check(sha(f)==h,f)
    for report,name,view in [(LINKS,'原报时间引用','refs31'),(FORMS,'新旧风险','gp31')]:
        p=report.parent/(name+'.parquet')
        pins[p]=read(report)['files'][p.name]
        check(sha(p)==pins[p],p)
        db.read_parquet(str(p)).create_view(view)
    inputs=db.execute('select result,result_sha256 from read_parquet(?) where source=?',
                      [str(INDEX),MOM]).fetchall()
    check(len(inputs)==132 and all(sha(Path(p))==h for p,h in inputs),'MOM')
    db.read_parquet([p for p,h in inputs]).create_view('m')
    db.execute("""create temp table choices as select f.security_id,f.d,f.cutoff,f.phase,f.route,f.ids,
        f.remaining,f.versions,f.amount_review,f.venue_hold from gp31 f join m on f.security_id=m.security_id
        and f.d=m.observation_date and f.cutoff=m.cutoff_utc::timestamptz
        where phase in ('FINITE','ALTERNATIVE') and modeled_return is not null and m.release_state='HELD_CLOCK'""")
    check(dict(db.execute("select phase,count(*) from choices group by phase").fetchall())==
          {'FINITE':202507,'ALTERNATIVE':read(PREV)['earlier_candidates_with_momentum']},'scope')
    check(db.execute("""select count(distinct (security_id,d)),countif(len(ids)<>if(route='ARY',1,4)
          or ids is null) from choices""").fetchone()==(301110,0),'windows')
    db.execute("""create temp table needed as select security_id,d,phase,route,cutoff,unnest(ids) idx from choices""")
    db.execute("""create temp table leg as with mapping as (
        select idx,security_id,dimension,min(filed) filed,min(cik) cik,min(form) form,min(accession) acc,
            min(received_from) sec_received,min(public_at) published,min(vendor_at) delivered,
            count(*) variants,bool_or(amended or clock_conflict or subjects<>1) risk
        from refs31 group by all)
        select n.*,m.* exclude(idx,security_id,dimension),
          coalesce(variants=1 and not risk and acc is not null and sec_received<=cutoff,false) on_time
          from needed n join mapping m on n.idx=m.idx and n.security_id=m.security_id and n.route=m.dimension""")
    check(db.execute("""select count(*)=count(distinct (security_id,d,idx)) and
          count(*)=(select count(*) from needed) from leg""").fetchone()[0],'references')
    pins.update({Path(p):h for p,h in inputs})
    return {str(p):h for p,h in pins.items()}


PAIRS=M/'V3.0历史同池输入-95ccda5bce1efb3a.json'
PINS[PAIRS]='7c9d6c1b0c56b4f4dc18f2e602b608bb4a9e782bab1edb3b9cbaa13667fdcacf'


def coverage():
    data=read(PAIRS)
    check(not data['returns_read'] and data['status']=='HELD_CLOCK','scope')
    results={}
    for line,factors in [('long',[MOM,GP,'equal_weight']),('short',[ROC,NATR])]:
        periods=data['periods'][line]
        check(len(periods)==(132 if line=='long' else 2766),'periods')
        for j,factor in enumerate(factors):
            dates,years,versions={},{},{}
            for day,row in sorted(periods.items()):
                c=Counter(row['counts'])
                total=c['total']
                check(total==c['both']+c['neither']+c['first_only']+c['second_only'],'census')
                n=c['both']+(c['first_only'] if j==0 else c['second_only'] if j==1 else 0)
                version=row['versions'][j] if j<2 else '+'.join(row['versions'])
                warn=warning(factor,n,total)
                dates[day]=[n,total,warn,version]
                for box,key in [(years,day[:4]),(versions,version)]:
                    box.setdefault(key,Counter()).update(numeric=n,expected=total,periods=1,warnings=int(warn))
            sums=Counter()
            for values in years.values():
                sums.update(values)
            c=Counter(data['summary'][line]['counts'])
            check(sums['expected']==c['total'] and sums['numeric']==c['both']+
                  (c['first_only'] if j==0 else c['second_only'] if j==1 else 0),'period totals')
            results[factor]=dict(threshold=WARN[factor],totals=sums,years=years,versions=versions,
                date_columns=['numeric','expected','warning','version'],dates=dates)
    return results


def classify(db):
    q=db.execute
    q("set timezone='UTC'")
    archive.setup(db)
    q("""create temp table dates31 as select adsh,company,owner0,form,filed,edition,pos,
       modified::timestamptz modified,original_day,count(*) over(partition by adsh) hits
       from e join i using(edition)""")
    check(q('select count(*) from i').fetchone()==(261,),'edition')
    check(q('select countif(published is not null or delivered is not null) from leg').fetchone()==(0,),
          'reassess newly available public/vendor evidence')
    q("""create temp table checked31 as
       select l.*,j.edition,j.pos,j.modified,coalesce(l.on_time and j.original_day and
       j.modified between l.sec_received and l.cutoff and j.company=l.cik and j.company=j.owner0
       and j.form=l.form and j.filed=replace(l.filed,'-',''),false) index_hint
       from leg l left join dates31 j on j.adsh=l.acc and j.hits=1""")
    q("""create temp table windows31 as
       select security_id,d,phase,count(*) parts,bool_and(on_time) receipts_ok,
       bool_and(index_hint) all_indexed,countif(index_hint) indexed_parts,
       countif(sec_received>cutoff) late_parts,countif(risk or variants<>1) review_parts
       from checked31 group by all""")
    q("""create temp table census31 as
       select f.security_id,f.d,f.cutoff,f.phase,f.reason,f.route,f.ids,f.amount_review,f.venue_hold,
       f.remaining,f.versions, m.modeled_return is not null has_momentum,
       a.ids earlier_ids,a.route earlier_route,a.remaining earlier_form_alerts,a.versions earlier_versions,
       w.phase inspected_phase,w.parts,w.receipts_ok,w.all_indexed,w.indexed_parts,w.late_parts,w.review_parts,
       case when w.all_indexed then 'INDEX_HINT_ONLY'
            when w.receipts_ok then 'RECEIPT_ONLY'
            when w.parts is not null then 'CHECK_FILING_LINK_OR_CUTOFF'
            when f.phase='FINITE' then 'GP_ONLY_SEPARATE_REVIEW'
            when a.ids is not null then 'EARLIER_ONLY_SEPARATE_REVIEW'
            else 'NO_JOINT_WINDOW' end timing_review,
       'C' as joint_timing_grade,false as released
       from gp31 f join m on f.security_id=m.security_id and f.d=m.observation_date
       and f.cutoff=m.cutoff_utc::timestamptz
       left join gp31 a on a.security_id=f.security_id and a.d=f.d and a.phase='ALTERNATIVE'
       left join windows31 w on w.security_id=f.security_id and w.d=f.d
       where f.phase!='ALTERNATIVE'""")
    check(q("""select count(*),count(distinct (security_id,d)),countif(has_momentum),countif(phase='FINITE'),
       countif(earlier_ids is not null),countif(earlier_ids is not null and phase!='ANCHOR'),
       countif(inspected_phase is not null),countif(released) from census31""").fetchone()==
       (346942,346942,319203,210700,100617,0,301110,0),'joint coverage')
    check(q("""select count(*) from census31 where inspected_phase is not null and
        (not has_momentum or parts<>len(if(inspected_phase='FINITE',ids,earlier_ids)))""").fetchone()==(0,),'legs')
    return [list(r) for r in q("""select inspected_phase,count(*),sum(parts),countif(receipts_ok),
       countif(all_indexed),countif(late_parts>0),countif(review_parts>0) from census31
       where inspected_phase is not null group by 1 order by 1""").fetchall()]


def run():
    guard(BASE,4<<30)
    check(registry()['digest']=='cc856919aa74a2a7e04e81e9bab47585c823420e7c57d6d551ed9d906e274f49','policy')
    BASE.parent.mkdir(exist_ok=True)
    report=BASE/'同池财报线索与独立覆盖.json'
    with external_output_lock(M/'V3.1分级.lock'),connect() as db,TemporaryDirectory(dir=BASE.parent) as tmp:
        pins=bind(db)
        stats=classify(db)
        tables=[('长线逐键','census31','security_id,d'),('同池财报引用','checked31','security_id,d,idx')]
        files=persist(db,Path(tmp),tables)
        meta=dict(program=sha(HERE),tasks=sha(TASKS),sources=pins,archive_check=archive.HASH,
            scope='数值覆盖只报预警。原分支和早期候选分开，逐键等级只适用于同池财报时点，其他字段保持原状态。受理与日索引均为线索，不证明历史公开或供应商交付。',
            columns=['phase','windows','legs','all_receipts','all_index_hints','late_reference','requires_review'],
            stats=stats,coverage=coverage(),files=files,returns_read=False,applied=0,formal=False,status='HELD_CLOCK')
        if not BASE.exists():
            write(Path(tmp)/report.name,meta)
            guard(BASE)
            Path(tmp).rename(BASE)
        saved=read(report)
        check({k:v for k,v in saved.items() if k!='files'}=={k:v for k,v in meta.items() if k!='files'}
              and set(files)==set(saved['files']),'report')
        for name,table,_ in tables:
            path=BASE/(name+'.parquet')
            check(sha(path)==saved['files'][path.name],'hash')
            db.read_parquet(str(path)).create_view('reopened',replace=True)
            for a,b in [('reopened',table),(table,'reopened')]:
                check(not db.execute(f'select * from {a} except all select * from {b} limit 1').fetchall(),'round trip')
    register('02','独立数值覆盖和长线同池财报时点','PARTIAL',report)
    print(report,sha(report),stats,{k:dict(v['totals']) for k,v in meta['coverage'].items()})


if __name__=='__main__':
    run()
