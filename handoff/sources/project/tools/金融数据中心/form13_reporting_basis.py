"""Test alternative reporting conventions on the whole candidate set, without correcting any data."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M, guard, check, read, sha, external_output_lock
from governance import WORK
from evidence import save_new
from normalize import connect
from form13_nport import FINAL, PROOF, RAW, KEY, DAY, setup, sources, parse_text, POLICY as BASE, OUT as PRIOR
from form13_nport_replay import RESULT as REPLAY
from form13_unit_cohort import BATCH as VALUES, PROOF as VALUE_PROOF

SCRIPT=Path(__file__)
OUT=WORK/'机构候选披露口径'/sha(SCRIPT)[:16]/PRIOR.parent.name
FINAL_OUT=OUT/'全组'
REPORT=FINAL_OUT/'比较.json'
POLICY=dict(BASE,目标='核查季末未配对新增候选的两类原因。全组比较，原匹配规则和差额均不变。',
 范围='2026Q3 的 1378 个待证候选，含 1217 界内、23 边界、138 界外。禁止从差值反推身份和分组。',
 判断规则='先固定同申报号、非期权 SH、当季清单同名且编号前六位一致的关联。限普通股，候选与对边必须各为整期清单中唯一有效编号，排除共报、已有占用与多候选竞争。同类股与组合单位分别检验。另测原件金额按千表示，不调整份额。',
 业务边界='分组用于解释供应商口径，不能把不同证券折为同一股票。千元假设须与同申报其他独立报价例比较。目录或数量相符均不构成身份、金额或单位确证。',
 输出='每个候选的原口径、千元、同发行人其他普通股、组合单位的误差，来源申报号与排除依据。反例及无法比较数单列。',
 容差='美元与数量用整数。金额 50000 美元，数量 50 股，等于边界单列。不同假设分别比较，不组合试凑。',
 核验依据='原 13F 对照与逐键重放，清单和附件、同申报双源行情逐行对照、D010。试验已观察到部分个案，属于样本内原因调查。',
 独立验收='Python 从原始 ZIP 和 XML 独立复读每个候选、清单排除和价量差额。原件、反例、未匹配随输入留存。')
SHARES=('CAP STK CL A','CAP STK CL B','CAP STK CL C','CL A','CL B','CL C','CLASS A','CLASS B','CLASS C',
        'CL A ORD','CL B ORD','CL A SHS','CL B SHS','COM SHS CL A','COM SHS CL B','COM','COM NEW',
        'ORD SHS','ORD','ORD CL A','ORD CL B','CLASS A COM','CLASS B COM','CLASS A ORD','CLASS B ORD',
        'ORD USD CL A','ORD USD CL B','ORD SH CL A','ORD SH CL B','SHS','CL A NEW','CL B NEW','PUBCO ORD SHS',
        'USD ORD SHS','ORD SHS A','ORD SHS CL A USD','ORD SHS CLASS A','SHS CLASS A','ORD CLASS A','CL A COM STK',
        'CLASS A COM NEW','COM NEW CL A','COM CL A NEW')

def config():
    earlier,sources_cfg=setup()
    check(sha(REPLAY)=='9796abea4617d9a4e831f117de6750983e7b8c1852fd00098e9b5f2da06efd2a'
          and read(REPLAY)['source']==sha(PROOF) and read(PROOF)['binding']==sha(PRIOR/'规则.json')
          and read(PRIOR/'规则.json')==earlier and all(sha(FINAL/k)==v for k,v in read(PROOF)['files'].items()),'季度候选变化')
    cross=VALUES/'checks.parquet'
    check(sha(cross)==read(VALUE_PROOF)['files'][cross.name],'逐行对照')
    return dict(script=sha(SCRIPT),policy=POLICY,quarter=DAY,plan=earlier['plan'],snapshot=earlier['snapshot'],
         version=earlier['version'],control=sha(cross),source=sha(REPLAY),classes=list(SHARES),
         directory=sha(RAW/(KEY+'.txt')),eligible=False),earlier,sources_cfg

def label(c,u):
    return f"""case when abs({c})>50000 or abs({u})>50 then 'OUTSIDE'
       when abs({c})=50000 or abs({u})=50 then 'BOUNDARY' else 'INSIDE' end"""

def build(db,work,earlier,src):
    q=db.execute
    for v,p in [('u',FINAL/'unmatched.parquet'),('peers',FINAL/'peers.parquet'),('comp',VALUES/'checks.parquet')]:
        db.read_parquet(str(p)).create_view(v)
    db.read_parquet(list(earlier['inputs']),hive_partitioning=False).create_view('h')
    sources(db,src)
    q('create temp table official(line int, code varchar, issuer varchar, title varchar, active boolean, role varchar)')
    entries=[]
    for n,c,_,issuer,title,flag,_ in parse_text(RAW/(KEY+'.txt')):
        kind='COMMON' if title in SHARES else 'UNIT' if title.startswith('UNIT ') else 'OTHER'
        entries.append((n,c,issuer,title,flag!='*D*',kind))
    db.executemany('insert into official values (?,?,?,?,?,?)',entries)
    q("""create temp view usable as select * from official
        qualify count(*) over(partition by code)=1 and active""")
    q("""create temp table cohort as select u.investorid,u.ticker,u.securitytype,u.filing,u.candidate_id,
            u.n_lines,u.dc::bigint dc,u.dq::bigint dq,u.amount_check,
            (h.value::decimal(21,1)*1000000)::bigint cash,(h.units::decimal(21,1)*1000)::bigint qty,
            a.line,a.issuer,a.role
        from u join h using(ticker,investorid,securitytype) left join usable a on u.candidate_id=a.code
        where u.rationale='CANDIDATE' and h.date=?""",[DAY])
    q("""create temp table rows_held as select accession_number filing,cusip,
          count(*) n,countif(othermanager<>'') shared_count,sum(value::bigint)::bigint amount,
          sum(sshprnamt::bigint)::bigint shares from src_lines
          semi join cohort on accession_number=cohort.filing
          where sshprnamttype='SH' and putcall='' group by 1,2""")
    check(q("""select count(*),count(distinct (investorid,ticker,securitytype)),countif(
           shares-qty<>dq or amount-cash<>dc or n<>n_lines or shared_count>0) from cohort c
           join rows_held s on c.filing=s.filing and c.candidate_id=s.cusip""").fetchall()==[(1378,1378,0)],'原始假设')
    q("""create temp table options as
        with candidates as (select c.investorid,c.ticker,c.filing,c.candidate_id,
          o.code,o.title,o.line,o.role,r.n,r.amount,r.shares,r.shared_count,
          count(*) over(partition by c.investorid,o.code) competing
          from cohort c join usable o on o.issuer=c.issuer and o.code<>c.candidate_id
          and left(o.code,6)=left(c.candidate_id,6) join rows_held r on c.filing=r.filing and r.cusip=o.code
          where c.securitytype='SHR' and c.role='COMMON' and o.role in ('COMMON','UNIT')),
        occupied as (select investorid,prior_id code from peers where securitytype not in ('CLL','PUT','DBT')
                     union select investorid,candidate_id from cohort)
        select a.*,case when b.code is not null then 'OCCUPIED' when competing<>1 then 'AMBIGUOUS'
          when shared_count>0 then 'SHARED' else 'TRIAL' end status
        from candidates a left join occupied b using(investorid,code)""")
    q("""create temp table variants as
        with related as (select investorid,ticker,filing,candidate_id,role test,count(*) n_items,
          bool_and(status='TRIAL') allowed,sum(amount)::bigint extra_cash,sum(shares)::bigint extra_qty
          from options group by 1,2,3,4,5),
        other as (select c.investorid,c.ticker,c.filing,c.candidate_id,count(*) controls,
          countif(s.k and not s.usd) k_only,countif(s.usd and not s.k) usd_only
          from cohort c join comp s on s.accession_number=c.filing and c.investorid=s.investorid
          and s.cusip<>c.candidate_id and s.ticker<>c.ticker group by 1,2,3,4),
        all_tests as (select c.*,t.test,p.line base_line,r.n_items,o.controls,o.k_only,o.usd_only,
           case when t.test='BASE' then c.dc when t.test='K' then (c.dc+c.cash)*1000-c.cash
                when r.allowed then c.dc+r.extra_cash end cash_delta,
           case when t.test in ('BASE','K') then c.dq when r.allowed then c.dq+r.extra_qty end qty_delta
           from cohort c cross join (values ('BASE'),('K'),('COMMON'),('UNIT')) t(test)
           left join related r using(investorid,ticker,filing,candidate_id,test)
           left join other o using(investorid,ticker,filing,candidate_id) left join usable p on p.code=c.candidate_id)
        select *,case when cash_delta is null then 'UNAVAILABLE' else """+label('cash_delta','qty_delta')+""" end outcome
        from all_tests""")
    check(q("""select count(*),count(distinct (investorid,ticker,securitytype,test)),
           countif(test='BASE' and amount_check<>outcome) from variants""").fetchall()==[(5512,5512,0)],'试验分母')
    def matrix(sql): return [list(x) for x in q(sql).fetchall()]
    stats=dict(matrix=matrix("""select test,amount_check,outcome,count(*) from variants
                      group by 1,2,3 order by 1,2,3"""),
        candidates=matrix('select role,status,count(*) from options group by 1,2 order by 1,2'),
        causes=matrix("""with a as (select investorid,ticker,securitytype,
             string_agg(test,'+' order by test) filter(where outcome in ('INSIDE','BOUNDARY')) theories
             from variants where amount_check='OUTSIDE' group by 1,2,3)
             select coalesce(theories,'UNEXPLAINED'),count(*),count(distinct ticker)
             from a group by 1 order by 1"""),
        k_controls=matrix("""select case when controls is null then 'NO_CONTROLS'
          when k_only>0 and usd_only>0 then 'MIXED' when k_only=controls then 'ALL_K'
          when k_only>0 then 'SOME_K' else 'NO_K' end,count(*),count(distinct filing)
          from variants where test='K' and amount_check='OUTSIDE' and outcome in ('INSIDE','BOUNDARY')
          group by 1 order by 1"""))
    for name in ('variants','options'):
        p=work/(name+'.parquet')
        q('copy (select * from '+name+' order by all) to ? (format parquet,compression zstd)',[str(p)])
        check(not q('select * from '+name+' except all select * from read_parquet(?) limit 1',[str(p)]).fetchall()
          and not q('select * from read_parquet(?) except all select * from '+name+' limit 1',[str(p)]).fetchall(),'回查')
    return stats

def run():
    guard(OUT,8<<30)
    cfg,prev,src=config()
    OUT.mkdir(exist_ok=True,parents=True)
    mark=save_new(OUT/'假设.json',cfg)
    if not FINAL_OUT.exists():
        with TemporaryDirectory(dir=OUT) as tmp, connect() as db:
            work=Path(tmp)
            stats=build(db,work,prev,src)
            save_new(work/REPORT.name,dict(binding=mark,stats=stats,eligible=False,corrected=0,
                     files={f.name:sha(f) for f in work.glob('*.parquet')}))
            work.rename(FINAL_OUT)
    v=read(REPORT)
    check(v['binding']==mark and all(sha(FINAL_OUT/k)==h for k,h in v['files'].items()),'更改')
    print(REPORT,sha(REPORT),v['stats'])
if __name__=='__main__':
    with external_output_lock(M/'机构口径假设.lock'):
        run()
