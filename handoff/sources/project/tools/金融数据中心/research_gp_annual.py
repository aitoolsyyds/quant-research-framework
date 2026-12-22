"""Diagnose fourth-quarter references to annual filings without filling values or changing eligibility."""
from collections import defaultdict
from datetime import date
from tempfile import TemporaryDirectory
from research_gp_guard import FOLDER,DATA,REPORT as DEP,inputs,POLICY as BASE,VERSION
from center import M,V,guard,check,read,sha,external_output_lock,Path
from normalize import connect
from governance import WORK,RULE,PLAN
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'年报与季度'
REPORT=DEST/'第四季度对账.json'
POLICY=dict(BASE,目标='先排查第四季对应年度申报这种共同情形。金额一致只代表期间衔接，保留证据缺口。',
 范围='标为REVIEW且仅有一个非修订、单主体、无时钟及版本冲突的Q4年报候选。单列10-KT等过渡报告。',
 输入='按源去重队列、SEC候选及原财报行。独立按年度和永久证券号找回前三季和年度原行。',
 输出='逐原行列出四季与年度引用、时间、未对上原因、已出值分支引用数和金额差额。保留原件，禁止补值。',
 判断规则='每个财季及年度须唯一，同币种同主体，季度连续、非迟到，年报与第四季同报告日同申报日期。仅金额齐全、各期毛利勾稽、年末资产一致、年度与四季流量完全相符才归入批量核查。',
 业务边界='无四舍五入放宽，差异和零成本本身不能证明供应商错误或金额正确。此检查不处理申报主体沿革、金融行业毛利定义或历史到达。',
 独立验收='用SQL按财季比较与Python按五个期间键检索并逐项对照。缺项、重复、期限变更和冲突继续保留。')
def cross(db):
    q=db.execute
    q("""create temp table refs as select f.security_id,substr(f.fiscalperiod,1,4) fy,f.ordinal idx,f.reportperiod,e.accession,
       e.form,c.used_count,c.branches from f join ev e on e.idx=f.ordinal join cl c using(idx)
       where c.risk='REVIEW' and f.dimension='ARQ' and right(f.fiscalperiod,3)='-Q4' and c.matches_n=1
       and not e.amended and not e.clock_conflict and e.subjects=1 and not f.multiple_versions and e.form in ('10-K','20-F','40-F')""")
    q("""create temp table grouped as with matched as (
       select r.idx,f.ordinal,f.date filed,f.reportperiod rp,f.currency,f.ticker,right(f.fiscalperiod,2) slot,
       f.same_day_tie or f.multiple_versions flag,try_cast(f.revenue as hugeint) rev,try_cast(f.cor as hugeint) cost,
       try_cast(f.gp as hugeint) gross,try_cast(f.assets as hugeint) assets
       from refs r join f on f.security_id=r.security_id and substr(f.fiscalperiod,1,4)=r.fy and
       ((f.dimension='ARY' and right(f.fiscalperiod,3)='-FY') or (f.dimension='ARQ' and right(f.fiscalperiod,3) in ('-Q1','-Q2','-Q3','-Q4')))),
       parts as (select *,lag(rp::date) over(partition by idx order by slot desc,ordinal) next_date from matched)
       select idx,list(ordinal order by slot,ordinal) ids,count(distinct slot) slots,bool_or(flag) flagged,
       count(distinct currency)=1 and min(currency)!='' and count(currency)=count(*) and count(distinct ticker)=1 common,
       bool_and(if(slot in ('Q1','Q2','Q3'),next_date-rp::date between 70 and 110,true))
         and min(rp) filter(slot='Q4')=min(rp) filter(slot='FY') and min(filed) filter(slot='FY')=min(filed) filter(slot='Q4')
         and max(filed) filter(slot!='FY')<=min(filed) filter(slot='FY') and bool_and(filed>=rp) dates_ok,
       count(rev)=5 and count(cost)=5 and count(gross)=5 and count(assets) filter(slot in ('Q4','FY'))=2 complete,
       bool_and(rev-cost=gross) balanced,bool_or(cost=0) zero_cost,
       sum(if(slot='FY',rev,-rev)) revenue_gap,sum(if(slot='FY',cost,-cost)) cost_gap,
       sum(if(slot='FY',gross,-gross)) gp_gap,sum(if(slot='FY',assets,-assets)) filter(slot in ('FY','Q4')) asset_gap
       from parts group by idx""")
    q("""create temp table diagnosis as select r.*,g.ids,g.zero_cost,
       case when slots!=5 or len(ids)!=5 then 'PERIOD_KEYS'
            when flagged or not common then 'VERSION_OR_IDENTITY' when not dates_ok then 'PERIOD_OR_DATE'
            when not complete then 'MISSING_VALUE' when not balanced then 'ACCOUNTING'
            when revenue_gap!=0 or cost_gap!=0 or gp_gap!=0 or asset_gap!=0 then 'DIFFERENCE' else 'ALIGNED' end finding,
       case when slots=5 and len(ids)=5 and complete and common and not flagged and dates_ok then
          [revenue_gap,cost_gap,gp_gap,asset_gap] end diff,false eligible
        from refs r join grouped g using(idx)""")
def replay(db):
    lookup=defaultdict(lambda:defaultdict(list))
    q=db.execute
    for sid,fy,dim,idx,ticker,cur,rp,fd,m,t,rev,cost,gp,a in q("""select f.security_id,fiscalperiod,dimension,ordinal,ticker,currency,
        f.reportperiod,date,multiple_versions,same_day_tie,revenue,cor,gp,assets from f semi join refs r on
        f.security_id=r.security_id and substr(f.fiscalperiod,1,4)=r.fy""").fetchall():
        year,slot=fy.split('-')
        check((dim=='ARY')==(slot=='FY'),'维度')
        lookup[sid,year][slot].append((idx,ticker,cur,rp,fd,m or t,rev,cost,gp,a))
    observations=q('select security_id,fy,idx,ids,finding,diff from saved').fetchall()
    check(len({r[2] for r in observations})==len(observations)==27921,'原行')
    for sid,fy,idx,ids,result,diff in observations:
        parts=lookup[sid,fy]
        rows=[r for k in sorted(parts) for r in sorted(parts[k])]
        check([r[0] for r in rows]==ids and idx in ids,'五个期间键')
        if set(parts)!={'FY','Q1','Q2','Q3','Q4'} or len(rows)!=5:reason='PERIOD_KEYS'
        elif any(r[5] for r in rows) or len({r[1:3] for r in rows})!=1 or not rows[0][2]:reason='VERSION_OR_IDENTITY'
        elif (rows[0][3:5]!=rows[4][3:5] or any(not r[3]<=r[4]<=rows[0][4] for r in rows)
                or any(not 70<=(date.fromisoformat(b[3])-date.fromisoformat(a[3])).days<=110 for a,b in zip(rows[1:],rows[2:]))):reason='PERIOD_OR_DATE'
        elif not all(all(r[6:9]) for r in rows) or not (rows[0][9] and rows[4][9]):reason='MISSING_VALUE'
        else:
            gap=[int(rows[0][i])-sum(int(r[i]) for r in rows[1:]) for i in (6,7,8)]+[int(rows[0][9])-int(rows[4][9])]
            check(gap==diff,'年度减各季度')
            reason='ACCOUNTING' if any(int(r[6])-int(r[7])!=int(r[8]) for r in rows) else ('DIFFERENCE' if any(gap) else 'ALIGNED')
        check(result==reason and (diff is not None)==(reason in ('ALIGNED','DIFFERENCE','ACCOUNTING')),'双向复查')
def run():
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    check(sha(DEP)=='601ab6bdb61aa572d790d4a7758a84d69d2b2af07202d7be76b1201722879338','队列')
    pins={str(DEP):sha(DEP),str(FOLDER/'按源去重.parquet'):read(DEP)['files']['按源去重.parquet'],**read(DEP)['source']}
    check(all(sha(Path(k))==v for k,v in pins.items()),'证据')
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        db.read_parquet(str(DATA/'原报时间引用.parquet')).create_view('ev')
        db.read_parquet(str(FOLDER/'按源去重.parquet')).create_view('cl')
        db.read_parquet(inputs()[1]).create_view('f')
        cross(db)
        p=Path(tmp)/'季度年度关系.parquet'
        db.execute("copy (select * from diagnosis order by idx) to ? (format parquet,compression zstd)",[str(p)])
        db.read_parquet(str(p)).create_view('saved')
        replay(db)
        stats=[list(x) for x in db.execute("""select finding,count(*),countif(used_count>0),sum(used_count),countif(zero_cost)
             from saved group by 1 order by 1""").fetchall()]
        result=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,policy=POLICY,source=pins,
            files={p.name:sha(p)},columns=['finding','rows','finite_sources','finite_references','any_zero_cost'],stats=stats,
            applied=0,eligible=False)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,result);Path(tmp).rename(DEST)
        check(read(REPORT)==result and sha(DEST/p.name)==result['files'][p.name],'复跑')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
