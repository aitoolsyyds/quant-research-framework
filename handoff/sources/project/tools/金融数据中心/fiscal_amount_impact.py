"""Track current financial disagreements into the archived monthly data without producing a signal."""
from collections import Counter
from pathlib import Path
import tempfile

from center import M,V,guard,external_output_lock,read,sha,check
from evidence import save_new
from governance import PLAN,RULE,WORK
from normalize import connect
from fiscal_link import OUT as LK,inputs
from fiscal_amounts import OUT as A
from fiscal_amount_check import OUT as AUD,POLICY as P
from vintages import Q

SCRIPT=Path(__file__)
OUT=WORK/'财务差异试算影响'/sha(SCRIPT)[:16]
POLICY=dict(P,目标='反查财务争议进入既有试算的范围，区分分母、前期窗口、空值及未采用分支。',
 范围='资产、负债、归母权益三项的全部差异与旧 132 项候选。毛利资产历史输入仅追资产字段，全年月末实存序号。',
 业务边界='只查历史原输入和分支，窗口中出现过资产记录不等于分母受影响。名册币种和报表币种不同不等于历史数值有错。未证明未入榜股票、其他日期、毛利或其他字段不受影响。',
 输入='已校验的 37 个年度逐键金额表、既有更正候选、归档输入绑定和 132 个月历史试算。',
 输出='逐原始键、字段、日期及版本的诊断，与原输入、原试算的依赖证据。仅定位，不计算信号或更改正式版本。',
 判断规则='以永久证券号、维度、登记日、报表期关联历史输入，无唯一身份不补。原值和空值不改。再以真实分支、序号和选用报告期回查。',
 独立验收='独立按序号列表成员反查实际分母，再与展开后的争议记录双向核对。既有更正线索逐条回查，包括重述、无标准标记和注册申报。',
 完成条件='原始键、版本差异、月末引用和全部既有更正线索有回查结果。不得据此修改或认可旧试算。')

def references():
    audit=AUD/'逐年复核.json'
    cfg=inputs()
    check(read(LK/'依据.json')==cfg and sha(LK/'依据.json')==read(A/'范围.json')['locator'],'prior')
    prior=WORK/'申报逐项核对/资产负债表/bd8a048067ba167d/候选逐字段核验.json'
    known=read(prior)
    check(known['rule']==sha(prior.parent/'规则与范围.json') and all(sha(Path(v['path']))==v['sha256']
         for v in known['files'].values()) and
         read(prior.parent/'规则与范围.json')['evidence']['Q13_vintages.json']==sha(Q/'Q13_vintages.json')==
         read(A/'范围.json')['known'],'prior case documents')
    summary=A/'逐键汇总.json'
    check(sha(summary)==read(AUD/'范围.json')['scope'] and read(audit)['binding']==sha(AUD/'范围.json')
          and read(audit)['counts']==read(summary)['counts'],'amount checks')
    paths=[]
    for y,h in read(summary)['parts'].items():
        f=A/y/'金额.parquet'
        check(sha(f.parent/'回读.json')==h and sha(f)==read(f.parent/'回读.json')['values']
              and sha(AUD/(y+'.json'))==read(audit)['parts'][y] and read(AUD/(y+'.json'))['source']==h,'audited year')
        paths.append(str(f))
    return cfg,paths,known,dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,
         binding=sha(LK/'依据.json'),prior=sha(prior),summary=sha(summary),checks=sha(audit))

def make(d,folder,cfg,paths,known):
    def stats(sql):
        cur=d.execute(sql)
        return [dict(zip([a[0] for a in cur.description],row)) for row in cur.fetchall()]
    d.read_parquet(paths).create_view('diagnoses')
    d.read_parquet(cfg['fact']['path']).create_view('history')
    d.read_parquet(list(cfg['months']),hive_partitioning=False).create_view('monthly')
    d.execute("""create temp table previous(ticker varchar,dimension varchar,date varchar,reportperiod varchar,
        field varchar,acc varchar,prior_value varchar,suggestion bigint,case_status varchar)""")
    d.executemany('insert into previous values (?,?,?,?,?,?,?,?,?)',
          [[*r['key'],r['field'],r['accession'],r['old'],r['candidate'],r['recheck']] for r in known['fields']])
    d.execute("""create temp table examples as select p.*,v.security_id,v.cik,v.result,v.original,v.amount,v.possible_id,
       v.unit,v.currency, v.original=p.prior_value unchanged,
       (v.possible_id=p.acc and v.amount::decimal(38,8)=p.suggestion) supports_amount,
       false eligible from previous p left join diagnoses v using(ticker,dimension,date,reportperiod,field)""")
    check(d.execute("""select count(*),count(distinct(ticker,dimension,date,reportperiod,field)),count(distinct(ticker,dimension,date,reportperiod)),
       countif(unchanged) from examples""").fetchall()==[(132,132,44,132)],'prior cases')
    d.execute("""create temp table archived as select h.security_id,h.ordinal,h.ticker historic_symbol,h.dimension,h.date,h.reportperiod,
       h.assets,h.currency archive_currency,v.ticker,v.original,v.result,v.amount,v.unit,v.currency,v.possible_id,v.fxusd,
       v.cik,v.cik_size,v.link_state,v.pack,v.num_line,
       case when v.result is null then 'UNMAPPED' when h.assets is distinct from v.original then 'CHANGED'
            when h.ticker<>v.ticker then 'SYMBOL_ONLY' else 'IDENTICAL_KEY_AMOUNT' end as vintage,
       case when v.result='DIFFERENT_NUMBER' and
           (v.original::decimal(30,8)*1000=v.amount::decimal(30,8) or v.amount::decimal(30,8)*1000=v.original::decimal(30,8))
           then true else false end thousand, false eligible
       from history h left join diagnoses v on h.security_id=v.security_id and h.dimension=v.dimension
       and h.date=v.date and h.reportperiod=v.reportperiod and v.field='assets'""")
    check(d.execute('select count(*),count(distinct ordinal) from archived').fetchall()==[(cfg['fact']['rows'],)*2],'archived coverage')
    d.execute("""create temp table monthly_refs as with ref as (select security_id,observation_date,'ARY' branch,unnest(annual_ordinals) idx from monthly
        union all select security_id,observation_date,'ARQ' branch,unnest(quarter_ordinals) idx from monthly)
        select s.security_id,s.observation_date,r.idx,h.ticker,h.possible_id,h.result,h.thousand,h.vintage,h.reportperiod,
        case when s.modeled_ratio is null then 'NO_VALUE' when s.route<>r.branch then 'OTHER_BRANCH'
             when s.reportperiod=h.reportperiod then 'DENOMINATOR' else 'WINDOW_ONLY' end relation,false eligible
        from monthly s join ref r using(security_id,observation_date) join archived h on h.ordinal=r.idx
         and h.dimension=r.branch and h.security_id=r.security_id""")
    check(d.execute('select count(*) from monthly_refs').fetchall()[0][0]==read(LK/'回查/回读.json')['stats']['references'],'reference count')
    d.execute("""create temp table alt as select m.security_id,m.observation_date,h.ordinal idx from monthly m
        join history h on h.security_id=m.security_id and h.reportperiod=m.reportperiod and h.dimension=m.route
        and list_contains(if(m.route='ARY',m.annual_ordinals,m.quarter_ordinals),h.ordinal) where m.modeled_ratio is not null""")
    check(d.execute('select count(*),count(distinct(security_id,observation_date)) from alt').fetchall()==
         d.execute('select count(*),count(*) from monthly where modeled_ratio is not null').fetchall(),'one denominator')
    d.execute("create temp view used as select security_id,observation_date,idx from monthly_refs where relation='DENOMINATOR'")
    for left,right in [('used','alt'),('alt','used')]:
        check(not d.execute(f'select * from {left} except all select * from {right} limit 1').fetchall(),'branch trace')
    d.execute("""create temp view concerns as select * from monthly_refs
         where result in ('DIFFERENT_NUMBER','DIFFERENT_UNIT') or vintage in ('CHANGED','UNMAPPED')""")
    d.execute("""create temp view flagged as select *,false revisable from diagnoses where
          result in ('DIFFERENT_NUMBER','DIFFERENT_UNIT','ISSUER_OR_FORM','FILING_DAY','MULTIPLE_CONTEXT')""")
    for name,table in [('关联变化','archived'),('历史风险引用','concerns'),('已知候选','examples'),('逐项差异','flagged')]:
        path=folder/(name+'.parquet')
        d.execute(f'copy {table} to ? (format parquet,compression zstd)',[str(path)])
        d.read_parquet(str(path)).create_view('saved',replace=True)
        for a,b in [('saved',table),(table,'saved')]:
            check(not d.execute(f'select * from {a} except all select * from {b} limit 1').fetchall(),'saved trace')
    return dict(cases=stats("""select case_status,result,count(*) n,countif(supports_amount) amount_only
                   from examples group by 1,2 order by 1,2"""),
        version=stats('select vintage,count(*) n from archived group by 1 order by 1'),
        archive=stats("""select count(*) total,countif(modeled_ratio is not null) valued from monthly""")[0],
        selected=stats("""select count(*) observations,count(distinct security_id) securities,count(distinct idx) inputs,
           count(distinct possible_id) filings,countif(thousand) thousand from concerns where relation='DENOMINATOR'""")[0],
        exposure=stats("""select relation,result,count(*) links,count(distinct (security_id,observation_date)) observations,
           count(distinct security_id) securities,count(distinct idx) inputs,countif(thousand) thousand from concerns group by 1,2 order by 1,2"""),
        scale=stats("""select count(*) n,count(distinct ticker) tickers,count(distinct possible_id) filings from flagged
           where result='DIFFERENT_NUMBER' and (original::decimal(30,8)*1000=amount::decimal(30,8)
             or amount::decimal(30,8)*1000=original::decimal(30,8))""")[0],
        issues=stats("""select result,count(*) n,count(distinct ticker) tickers,count(distinct possible_id) filings,
            count(distinct(possible_id,field)) filing_fields from flagged group by 1 order by 1"""))

def run():
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg,paths,known,settings=references()
    key=save_new(OUT/'范围.json',settings)
    final=OUT/'回查'
    if not final.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as temp,connect() as d:
            tmp=Path(temp)/'回查'
            tmp.mkdir()
            results=make(d,tmp,cfg,paths,known)
            check(sha(SCRIPT)==settings['program'],'changed')
            save_new(tmp/'回读.json',dict(binding=key,results=results,files={p.name:sha(p) for p in tmp.glob('*.parquet')},
                    correction_count=0,eligible=False))
            tmp.rename(final)
    doc=read(final/'回读.json')
    check(doc['binding']==key and all(sha(final/f)==v for f,v in doc['files'].items()),'receipt')
    print(sha(final/'回读.json'),doc['results']['selected'],doc['results']['scale'],doc['results']['cases'])

if __name__=='__main__':
    with external_output_lock(M/'财务影响回查.lock'):
        run()
