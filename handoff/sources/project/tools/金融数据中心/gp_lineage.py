"""Read existing archived branch references without computing any factor."""
from vintages import *
lib=ROOT/'因子历史库'
gp=lib/'指标/JKP153%3Agp_at/研究试算/月末v1'
def run():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    vintage=read(Q/'Q13_vintages.json')
    check(sha(Path(ref['path']))==ref['sha256']==vintage['catalog'],'snapshot')
    index=lib/'公共输入/财报/毛利资产-v1/版本索引.json'
    binding=sha(gp/'输入.json')
    check(read(gp/'输入.json')['pins'][str(index)]==sha(index),'binding')
    fact=read(index)['pins']['财报版本']
    check(sha(Path(fact['path']))==fact['sha256'],'old facts')
    paths=[]
    rows=0
    hashes={}
    for year in range(2015,2026):
        for m in range(1,13):
            month=f'{year}-{m:02}'
            p=gp/(month+'.parquet')
            receipt=read(p.with_suffix('.json'))
            check(receipt['month']==month and receipt['binding']==binding and receipt['path']==str(p) and sha(p)==receipt['sha256'],month)
            paths.append(str(p))
            hashes[month]=receipt['sha256']
            rows+=receipt['rows']
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("""create temp table targets(ticker varchar,dimension varchar,date varchar,reportperiod varchar,old_amount varchar,suggested bigint,scope varchar)""")
        d.executemany('insert into targets values (?,?,?,?,?,?,?)',[[*x['key'],x['old'],x['candidate'],x['scope']] for x in vintage['rows'] if x['field']=='assets'])
        q("""create temp table matches as select x.*,t.permaticker,f.ordinal,f.assets archived_assets,f.ticker old_symbol,f.security_id
          from targets x left join src.candidate.tickers t on x.ticker=t.ticker and t."table"='fundamentals'
          left join read_parquet(?) f on f.security_id='SHARADAR:'||t.permaticker and f.dimension=x.dimension and f.date=x.date and f.reportperiod=x.reportperiod""",[fact['path']])
        check(q("select count(*) from matches").fetchone()==(44,),'key expansion')
        print(q("select dimension,count(*),count(permaticker),count(ordinal) from matches group by 1").fetchall())
        q("""create temp table prior as select security_id,observation_date,reason,route,reportperiod,annual_ordinals,quarter_ordinals,
              exact,modeled_ratio is not null has_value from read_parquet(?,hive_partitioning=false)""",[paths])
        check(q('select count(*),count(distinct(security_id,observation_date)) from prior').fetchone()==(rows,rows),'prior scope')
        q("""create temp table lineage as select m.*,p.observation_date,p.reason,p.route,p.has_value,p.exact,
            case when p.observation_date is null then 'NO_REFERENCE'
              when not p.has_value then 'NO_VALUE'
              when p.route<>m.dimension then 'ALTERNATE_BRANCH'
              when p.reportperiod=m.reportperiod then 'CHOSEN_PERIOD'
              else 'EARLIER_WINDOW' end use_type
            from matches m left join prior p on m.security_id=p.security_id and
            (list_contains(p.annual_ordinals,m.ordinal) or list_contains(p.quarter_ordinals,m.ordinal))""")
        counts=q("""select use_type,count(*),count(distinct (security_id,observation_date)) filter(observation_date is not null)
            from lineage group by 1 order by 1""").fetchall()
        selected=q("select ticker,observation_date,archived_assets,suggested,exact from lineage where use_type='CHOSEN_PERIOD' order by 1,2").fetchall()
        check(all(r[4] is not None for r in selected),'missing exact')
        print(selected)
        p=Q/'gp_lineage.parquet'
        guard(p)
        tmp=p.with_suffix('.part')
        q(f"copy (select * from lineage order by all) to '{tmp}' (format parquet)")
        check(q(f"select count(*) from read_parquet('{tmp}')").fetchone()[0]==sum(x[1] for x in counts),'readback')
        tmp.replace(p)
        print(rows,counts)
    write(Q/'Q21_gp_lineage.json',dict(at=now(),catalog=ref['sha256'],status='PARTIAL',vintage=sha(Q/'Q13_vintages.json'),binding=binding,monthly=hashes,facts=fact['sha256'],rows=rows,groups=counts,selected=selected,file=str(p),sha256=sha(p),scope='Exact legacy ID/dimension/date/period/ordinal only. Unmatched identities and periods remain unresolved. Branch references are not proof of numeric impact.'))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'金额复核.lock'):run()
