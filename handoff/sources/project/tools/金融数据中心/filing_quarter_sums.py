"""Q12/Q13: verify fiscal-quarter sums against every revised annual and trailing observation."""
import sqlite3,json,tempfile,os
from pathlib import Path
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN,DB,QUEUE
from evidence import save_new
from normalize import connect
from filing_gap_review import POLICY as BASE,REPORT as CAUSE
SCRIPT=Path(__file__)
OUT=WORK/'财年及滚动四季对账'/sha(SCRIPT)[:16]
SCOPE=OUT/'冻结范围.json'
DIR=OUT/'逐项'
DATA=DIR/'comparisons.parquet'
REPORT=DIR/'汇总.json'
COLS=('revenue','cor','gp')
POLICY=dict(BASE,目标='检查全部重述年报、滚动报告与同财季序列四个重述季度的收入、收入成本和毛利可加性。',
 范围='Q12 全部冻结财报分区。每条 MRY 或 MRT 为一个目标，按代码和财季查四个 MRQ。AR 披露版本不混用。不按市场、时间或金额删目标。',
 判断规则='MRY 取同财年四个季度，MRT 取截至目标财季的四季。先查唯一性、实际结束日和日期顺序，按字段保留缺值。季度不齐、同季冲突、时间异常与金额差异分别登记。整数原值精确比较，不设事后容差。',
 业务边界='相同代码及财季只是供应商内部逻辑测试。报表精度、财年变更、外币转换、终止经营、重述、历史主体与缺失均可影响可加性。相符不证明正确，差异不得自动更正。',
 独立验收='用独立 CSV 解析及 Python 整数重新计算每个窗口，输入数量、字段值、期间及差异全量反查。DLHC 2003 年和滚动目标作为已知差异，另测缺失和冲突。')
def scope():
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        rows=[json.loads(j) for j, in db.execute("select spec from work_units where version=? and parent='Q12' order by id",[RULE])]
    parts={x['input']:x['expected_sha256'] for x in rows}
    check(len(parts)==len(rows)==37 and all(x['dataset']=='fundamentals' and x['snapshot']==V for x in rows)
         and all(sha(Path(p))==h for p,h in parts.items()) and
         sha(CAUSE)=='3dec3e9285ed92f97622ff42809a6bf4e6998e2f7c96bac3b18059baf198c71a','范围')
    return dict(program=sha(SCRIPT),plan=sha(PLAN),queue=sha(QUEUE),version=RULE,snapshot=V,parts=parts,policy=POLICY,
                source=sha(CAUSE),tasks=[x['id'] for x in rows],eligible=False)
def run():
    guard(OUT,6<<30);cfg=scope()
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(SCOPE,cfg)
    with connect() as db:
        db.read_parquet(list(cfg['parts']),hive_partitioning=False).create_view('f')
        q=db.execute
        totals=dict(q("select dimension,count(*) from f group by 1").fetchall())
        check(sum(totals.values())==3245355 and len(totals)==6,'输入')
        check(q("""select count(*) from f where starts_with(dimension,'MR') and (date<>reportperiod or
         not regexp_full_match(fiscalperiod,case when dimension='MRY' then '[0-9]{4}-FY' else '[0-9]{4}-Q[1-4]' end)
         or not regexp_full_match(revenue,'-?[0-9]+|') or not regexp_full_match(cor,'-?[0-9]+|') or not regexp_full_match(gp,'-?[0-9]+|'))""").fetchone()==(0,),'财季及整数')
        q("""create temp table m as select ticker,dimension,reportperiod::date day_end,fiscalperiod,
         left(fiscalperiod,4)::int*4+case when dimension='MRY' then 4 else right(fiscalperiod,1)::int end slot,
         nullif(revenue,'')::bigint revenue,nullif(cor,'')::bigint cor,nullif(gp,'')::bigint gp from f where starts_with(dimension,'MR')""")
        q("""create temp table quarters as select ticker,slot,count(*) n,min(day_end) d,min(revenue) revenue,min(cor) cor,min(gp) gp
            from m where dimension='MRQ' group by 1,2""")
        # Ambiguous buckets contribute counts only, never candidate amounts or candidate dates.
        terms=[]
        for i in range(4):
            terms.extend([f'coalesce(b{i}.n,0) n{i}',f'if(b{i}.n=1,b{i}.d,NULL) d{i}'])
        for c in COLS:
            terms.append(' + '.join(f'if(b{i}.n=1,b{i}.{c}::bigint,NULL)' for i in range(4))+' as s_'+c)
        joins=' '.join(f'left join quarters b{i} on a.ticker=b{i}.ticker and b{i}.slot=a.slot-{i}' for i in range(4))
        q("create temp table w as select a.*,"+','.join(terms)+" from (select * from m where dimension in ('MRY','MRT')) a "+joins)
        q("""create temp table c as select *,least(n0,n1,n2,n3)=0 as missing,greatest(n0,n1,n2,n3)>1 as ambiguous,
            case when missing or ambiguous then 'UNRESOLVED' when d0<>day_end then 'END_DIFFERENT'
                 when not (d3<d2 and d2<d1 and d1<d0) then 'ORDER' else 'ALIGNED' end as alignment from w""")
        delta=','.join(f"if(alignment='ALIGNED',{c}-s_{c},NULL) as diff_{c}" for c in COLS)
        q(f"""create temp table output as select *,{delta},
            coalesce(diff_revenue<>0 or diff_cor<>0 or diff_gp<>0,false) as has_gap,
            diff_revenue is not null and diff_cor is not null and diff_gp is not null as all_fields
            from c""")
        summary=[list(x) for x in q("""select dimension,alignment,missing,ambiguous,count(*),countif(all_fields),countif(has_gap)
                from output group by all order by 1,2,3,4""").fetchall()]
        check(sum(row[4] for row in summary)==totals['MRY']+totals['MRT']==949530 and
              q("select count(distinct (ticker,dimension,day_end)) from output").fetchone()==(949530,),'目标覆盖')
        field_stats={c:[list(x) for x in q(f"""select dimension,count(diff_{c}),countif(diff_{c}<>0),countif(diff_{c}=0)
            from output group by 1 order by 1""").fetchall()] for c in COLS}
        known=[list(x) for x in q("""select dimension,diff_revenue,diff_cor,diff_gp from output where ticker='DLHC'
            and day_end='2003-09-30' order by 1""").fetchall()]
        check(known==[[x,69306000,60474000,8832000] for x in ('MRT','MRY')],'已知差异 '+str(known))
        stats=[list(x) for x in q("""select dimension,count(*),countif(all_fields),countif(has_gap),countif(all_fields and not has_gap),
             countif(not all_fields and has_gap),countif(alignment='ALIGNED'),count(distinct ticker) filter(where has_gap)
             from output group by 1 order by 1""").fetchall()]
        if not DIR.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as td:
                stage=Path(td)/'result';stage.mkdir()
                d=stage/DATA.name
                q(f"copy (select * from output order by ticker,day_end,dimension) to '{d}' (format parquet,compression zstd)").fetchall()
                r=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),binding=binding,data=sha(d),
                    totals=totals,stats=stats,groups=summary,fields=field_stats,known=known,eligible=False,corrected=0)
                save_new(stage/REPORT.name,r);guard(OUT,4<<30);os.rename(stage,DIR)
        r=read(REPORT)
        check(r['binding']==binding and r['stats']==stats and r['fields']==field_stats and r['groups']==summary
             and r['data']==sha(DATA) and r['known']==known and r['totals']==totals,'读回')
        check(all(str(v[1])=='BIGINT' for v in q('select * from read_parquet(?) limit 0',[str(DATA)]).description if v[0].startswith(('s_','diff_'))),'金额列类型')
        check(q("""select count(*) from ((select * from output except all select * from read_parquet(?))
             union all (select * from read_parquet(?) except all select * from output))""",[str(DATA),str(DATA)]).fetchone()==(0,),'逐行回读')
        print(sha(REPORT),stats,summary,field_stats,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
