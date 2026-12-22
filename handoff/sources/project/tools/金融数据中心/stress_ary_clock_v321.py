"""Fixed originally selected annual reports. Rank complete affected cross-sections at alternative delays, without returns."""
from verify_ary_clock_v321 import OUT,AUDITOR,attach,check,sha,read,guard,connect,Path,bind,csvfile,record,M,external_output_lock,write,TemporaryDirectory,sys,re
from fractions import Fraction
from itertools import groupby
from history_boards_v32 import positions,twice
CODE=Path(__file__).resolve()
def reprice(db):
    q=db.execute
    q("""create temp table states as select b.d,b.sid,b.ticker_hint,b.g_rank,b.cm_rank,b.cg_rank,b.eq_rank,b.m_rank,b.g_pct,
          b.gp,b.assets,b.m_pct,b.cutoff,b.accession,a.file_day,a.daily_state,a.day_match,k.lag_n,
          case k.lag_n when 1 then a.t1 when 2 then a.t2 when 5 then a.t5 when 10 then a.t10 end stress_close,
          case when b.g_rank is null then 'BASE_NOT_SCORED' when stress_close>b.cutoff then 'DELAY' else 'KEEP' end reason
       from board b left join clocks a using(d,sid) cross join (values (1),(2),(5),(10)) k(lag_n)""")
    check(q("select count(*),count(distinct(lag_n,d,sid)),countif(stress_close is null and g_rank is not null) from states").fetchone()==(346942*4,346942*4,0),'keys')
    q("""create temp table affected as select distinct lag_n,d from states where reason='DELAY'""")
    q("""create temp table checked as select * from states join affected using(lag_n,d)
      union all select * from states where lag_n=1 and d in (select d from affected)""")
    def twice_rank(col):return f"(2*rank() over(partition by lag_n,d order by {col})+count(*) over(partition by lag_n,d,{col})-1)"
    q(f"""create temp table paired as with pairs as (select lag_n,d,sid,{twice_rank('g_pct')} rg,{twice_rank('m_pct')} rm
       from checked where reason='KEEP' and m_rank is not null)
       select *,row_number() over(partition by lag_n,d order by rg desc,sid) cg,
        row_number() over(partition by lag_n,d order by rm desc,sid) cm,
        row_number() over(partition by lag_n,d order by rm+rg desc,sid) eq,
        count(*) over(partition by lag_n,d) n_pair from pairs""")
    q("""create temp table renewed as with gross as (select lag_n,d,sid,row_number() over(partition by lag_n,d order by g_pct desc,sid) g,
          count(*) over(partition by lag_n,d) n_g from checked where reason='KEEP')
       select a.*,g.g,g.n_g,p.cg,p.cm,p.eq,p.n_pair from checked a left join gross g using(lag_n,d,sid)
          left join paired p using(lag_n,d,sid)""")
    check(not q("""select 1 from renewed where lag_n=1 and (g,cm,cg,eq) is distinct from (g_rank,cm_rank,cg_rank,eq_rank) limit 1""").fetchall(),'control')
    data=q("""select lag_n,d,sid,gp,assets,m_rank,m_pct,g,cm,cg,eq from renewed where reason='KEEP' order by lag_n,d,sid""").fetchall()
    for _,rs in groupby(data,key=lambda r:r[:2]):
        a=list(rs)
        gross={r[2]:Fraction(int(r[3]),int(r[4])) for r in a}
        m={r[2]:r[6] for r in a if r[5] is not None}
        cm=twice(m)
        cg=twice({s:gross[s] for s in m})
        refs=list(map(positions,[gross,cm,cg,{s:cm[s]+cg[s] for s in m}]))
        check(all(tuple(v.get(r[2]) for v in refs)==r[7:] for r in a),'independent cross-section')
    q("create temp table fullset as select * from renewed where lag_n>1")
    check(q('select count(*) from fullset').fetchone()==q("select count(*) from states join affected using(lag_n,d)").fetchone(),'coverage')
def run(key):
    check(re.fullmatch('[0-9a-f]{16}',key),'key')
    p=OUT/key
    guard(p,3<<30)
    dest=p/('延迟复排-'+sha(CODE)[:12])
    with connect() as db,TemporaryDirectory(dir=p) as td:
        q=db.execute
        pins=attach(db)
        doc=p/'核对.json'
        proof=p/('独立复核-'+sha(AUDITOR)[:12]+'.json')
        check(read(proof)['program']==sha(AUDITOR) and read(proof)['input']==sha(doc) and not read(doc)['labels_released'],'clock')
        pins[str(proof)]=sha(proof)
        pins[str(doc)]=sha(doc)
        n='时点分层.parquet'
        db.read_parquet(bind(p/n,read(doc)['files'][n],pins)).create_view('clocks')
        reprice(db)
        tmp=Path(td)/'stage'
        tmp.mkdir()
        q("copy (select * from fullset order by lag_n,d,sid) to ? (format parquet,compression zstd)",[str(tmp/'受影响全榜.parquet')])
        detail=q("""select lag_n,d,ticker_hint,sid,file_day,stress_close,cutoff,g_rank,eq_rank,daily_state
              from fullset where reason='DELAY' order by 1,2,4""").fetchall()
        csvfile(tmp/'延迟记录.csv',['交易日数 月末 代码线索 永久号 申报日 假设可用时间 截止时间 原毛利排名 原组合排名 日清单'.split(),*detail])
        summary={}
        for k in ['g','cm','cg','eq']:
            summary[k]=[list(row) for row in q(f"""select lag_n,count(distinct d) filter(reason='DELAY' and {k}_rank is not null),
               count(*) filter(reason='DELAY' and {k}_rank is not null),
               count(*) filter({k}_rank<=20 and coalesce({k},21)>20),
               count(*) filter({k}<=20 and coalesce({k}_rank,21)>20),
               count(*) filter({k} is distinct from {k}_rank) from states a
               left join (select lag_n,d,sid,{k} from fullset) b using(lag_n,d,sid)
               where a.lag_n>1 and (a.lag_n,a.d) in (select * from affected) group by 1 order by 1""").fetchall()]
            now={r[0]:r for r in summary[k]}
            summary[k]=[now.get(i,[i,0,0,0,0,0]) for i in [2,5,10]]
            check(all(r[3]==r[4] for r in summary[k]),'seat conservation')
        csvfile(tmp/'排名变化.csv',['分支 交易日数 覆盖变化月数 缺评记录 前20退出 前20新增 名次或可评状态变化'.split()]+[[k]+r for k,rs in summary.items() for r in rs])
        check(len(detail)==sum(r[2] for r in summary['g']),'delay')
        result=dict(program=sha(CODE),pins=pins,summary=summary,files={f.name:sha(f) for f in tmp.iterdir()},
           total=346942,months=132,formal=False,returns_read=False,labels_released=False,scope='固定年报选择，仅将迟到记录置为不可评，不替换旧报。按完整月度截面复排各自同池和分母。未变月份沿用原榜。C级诊断，HELD_CLOCK。')
        r=dest/'核对.json'
        write(tmp/r.name,result)
        if not dest.exists():tmp.rename(dest)
        check(read(r)==result and all(sha(dest/n)==h for n,h in result['files'].items()),'readback')
        record('05',r)
        print(dest.name,sha(r),summary)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run(sys.argv[1])

