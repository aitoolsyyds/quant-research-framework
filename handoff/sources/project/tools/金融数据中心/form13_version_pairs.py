"""Compare all-revision vs version-aware 13F key matching without altering either source."""
from pathlib import Path
import tempfile
from center import M,V,read,check,guard,sha,external_output_lock
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from form13_rollaudit import OUT as REVIEW,DELTA,OLD,POS,HISTORY,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'季度持仓版本对照'/sha(SCRIPT)[:16]/REVIEW.parent.name
CONTROL=REVIEW/'完整性.json'
POLICY=dict(BASE,目标='检查新版与原报并列造成的伪多重匹配与历史错配。',
  判断规则='按每家管理人的已复核完整重报和增报链选候选。禁选版的整组禁配。选版后同键多条仍禁配。只比较唯一对应且保留明细范围。',
  业务边界='只是在索引截止时比较两种算法。不可倒填报告期可用性，不改变供应商值。类别、时点、单位、合报等风险仍按原证据处理。',
  输出='受影响全部管理人逐键原报匹配、新版候选、差异与冲突。未变者依赖既有逐键回执。')
def validate():
    r=read(CONTROL)
    check(sha(CONTROL)=='9f80a5e218badab3e142791118d18bfc122cf50aabe8b4c660cbecba21334688'
       and r['version']==RULE and r['snapshot']==V and r['plan']==sha(PLAN) and not r['eligible']
       and all(sha(REVIEW/k)==h for k,h in r['refs'].items())
       and all(sha(Path(k))==h for k,h in r['inputs'].items()),'逐键范围')
    old=read(REVIEW/'旧分区引用.json')
    delta=DELTA/'全版本'
    check(sha(delta/'逐键.parquet')==read(delta/'原件核对.json')['files']['逐键.parquet']
        and all(sha(Path(f))==h for f,h in old.items()),'逐键分区')
    return read(REVIEW/'管理人.json'),list(old),delta,r['stats']
def run():
    guard(OUT,4<<30)
    managers,paths,delta,stats=validate()
    amend=read(DELTA/'范围.json')['people']
    changed={c:v for c,v in managers.items() if len(v['history'])>1 or not v['candidate']}
    ids=[(v['vendor']['id'],c,bool(v['candidate']),'+'.join(v['risks']),c in amend) for c,v in changed.items()]
    active=[(v['vendor']['id'],a) for v in changed.values() for a in v['candidate']]
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=save_new(OUT/'范围.json',dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),
        source=sha(CONTROL),policy=POLICY,eligible=False))
    dest=OUT/'逐项'
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as box,connect() as db:
            temp=Path(box)
            q=db.execute
            q('create temp table cohorts(investorid varchar primary key,cik varchar,usable boolean,risks varchar,updated boolean)')
            db.executemany('insert into cohorts values (?,?,?,?,?)',ids)
            q('create temp table active(investorid varchar, accession_number varchar primary key)')
            db.executemany('insert into active values (?,?)',active)
            db.read_parquet(paths,hive_partitioning=False).create_view('earlier')
            db.read_parquet(str(delta/'逐键.parquet'),hive_partitioning=False).create_view('later')
            q("""create temp table cases as
                select * from earlier join cohorts using(investorid) where not updated
                union all select * from later join cohorts using(investorid) where updated""")
            q("""create temp table filtered as
                select *,count(*) over(partition by investorid,ticker,family) remaining
                  from cases semi join active using(investorid,accession_number)""")
            q("""create temp table comparison as select
                v.investorid,v.cik,v.ticker,v.securitytype,v.family,v.vendor_cash,v.vendor_units,v.risks,
                v.accession_number old_ref,v.diagnostic prior_reason,s.accession_number new_ref,s.cusip,s.sec_cash,s.sec_units,
                s.shared_lines,s.class_count,s.sum_check,s.reporttype,s.isconfidentialomitted,
                case when not v.usable then 'BLOCKED'
                     when v.accession_number is not null and s.accession_number is null then 'REMOVED'
                     when v.accession_number is null and s.accession_number is not null then 'ADDED'
                     when v.accession_number is not null and v.accession_number<>s.accession_number then 'CHANGED'
                     when v.accession_number is not null then 'RETAINED' else 'UNPAIRED' end change_type,
                case when s.accession_number is null then 'NO_PAIR'
                     when v.vendor_cash is null or v.vendor_units is null or s.sec_cash is null or s.sec_units is null then 'UNKNOWN'
                     when abs(v.vendor_cash-s.sec_cash)>50000 or abs(v.vendor_units-s.sec_units)>50 then 'OUTSIDE'
                     when abs(v.vendor_cash-s.sec_cash)=50000 or abs(v.vendor_units-s.sec_units)=50 then 'BOUNDARY'
                     else 'INSIDE' end numeric_test
                from cases v left join filtered s on v.investorid=s.investorid and v.family=s.family
                 and v.ticker=s.ticker and v.vendor_groups=1 and s.remaining=1 where v.securitytype is not null""")
            counts=dict(q('select investorid,count(*) from comparison group by 1').fetchall())
            check(counts=={v['vendor']['id']:v['vendor']['count'] for v in changed.values()},'新旧覆盖')
            n,prior,current=q('select count(*),count(old_ref),count(new_ref) from comparison').fetchone()
            table=[list(x) for x in q('select change_type,numeric_test,count(*) from comparison group by 1,2 order by 1,2').fetchall()]
            check(not q("select 1 from comparison where change_type='CHANGED' or (change_type='BLOCKED' and new_ref is not null) limit 1").fetchall(),'身份变更')
            totals=dict(managers=len(ids),keys=n,old=prior,candidate=current,quarter=stats['keys'],
                  old_pairs=stats['paired'],new_pairs=stats['paired']+current-prior,table=table)
            q('copy (select * from comparison order by investorid,ticker,securitytype) to ? (format parquet,compression zstd)',
                [str(temp/'候选.parquet')])
            save_new(temp/'对照.json',dict(binding=cfg,file=sha(temp/'候选.parquet'),stats=totals,eligible=False))
            temp.rename(dest)
    f=dest/'对照.json'
    check(read(f)['binding']==cfg and read(f)['file']==sha(dest/'候选.parquet'),'变更')
    print(f,sha(f),read(f)['stats'])
if __name__=='__main__':
    with external_output_lock(M/'持仓版本对照.lock'):run()
