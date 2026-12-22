"""Distinguish price currency, current issuer reporting currency and historical statement units for archived inputs."""
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from center import M,V,guard,read,sha,check,external_output_lock
from governance import PLAN,WORK,RULE,FIELDS
from normalize import connect
from evidence import save_new
from merger_history_refs import REPORT as HISTORY,LK,POLICY as BASE
from fiscal_amounts import OUT as AM
from merger_periods import REPORT as PERIOD
SCRIPT=Path(__file__)
OUT=WORK/'历史财报币种字段溯源'/sha(SCRIPT)[:16]
REPORT=OUT/'三种币种对照.json'
POLICY=dict(BASE,目标='对全部试算输入区分行情币种、名册财报币种和历史报表单位，防止按股票交易币种修正历史金额。',
 范围='旧财报版本327788行、映射证券、全部旧观察及本版资产核对分区。失配键保持未知，申报币种不能从当前名册倒填。',
 输入='旧输入绑定的主档、代码、证券和财报版本、已冻结月度引用，当前证券名册、字段字典和逐期资产金额证据。',
 判断规则='先按旧序号定位当时主档来源，再按原四列键与证券号对齐。分开价格与财报币种不同、SEC原报单位不同、金额相同或不同、原件不足、身份或版本待核。按证券月去重。',
 业务边界='价格币种不代表历史报告币种。公司重组、外币报告与转换须按申报版本复核。不同币种并不证明比率错误。相同币种也不证明单位一致。',
 修复方法='后续读取必须将行情币种、供应商名册财报币种、报告日资产及流量单位作为独立证据字段。无历史证据不填，不通过估算汇率改金额。',
 输出='保留输入来源、字典原文、命中旧行、无法配对旧行、三种来源值、原始金额及相关月份。不改原档，不授权复算。',
 独立验收='CSV 原始证券主档与 Parquet 输入逐键对照，当前主档按证券号和按代码双向复核，SQL与独立文件解析复查。')
def prepare():
    check(sha(HISTORY)=='f8a0a1da7667c14ad3d546976b7f80a0279bbfa91f4d8e138991ee223fb0cd4f' and
       read(HISTORY)['prior']==sha(LK/'依据.json') and sha(AM/'逐键汇总.json')==read(PERIOD)['amount_summary'],'来源')
    cfg=read(LK/'依据.json')
    fact=Path(cfg['fact']['path'])
    idx=fact.parent/'版本索引.json';start=fact.parent/'输入.json'
    refs=read(idx)['pins']
    check(sha(start)==read(idx)['inputs'] and cfg['fact']['sha256']==sha(fact)==refs['财报版本']['sha256'],'原档')
    files={str(idx):sha(idx),str(start):sha(start),str(fact):sha(fact),str(LK/'依据.json'):sha(LK/'依据.json'),
        refs['证券']['path']:refs['证券']['sha256'],str(FIELDS):read(PLAN)['artifacts'][FIELDS.name]}
    master=script=None
    for name,h in read(start)['files'].items():
        if name.endswith('security_master_native.csv'):master=name
        elif name.endswith('/gp_sources.py'):script=name
        else:continue
        files[name]=h
    check(master and script and 'master=reader.master.loc' in Path(script).read_text(),'旧版来源')
    ticks=read(AM/'范围.json')['tickers']
    parts=read(PERIOD)['parts']
    files.update(ticks);files.update(parts);files.update(cfg['months'])
    check(all(sha(Path(f))==h for f,h in files.items()),'绑定')
    field,=[x['source'] for x in read(FIELDS) if x['table']=='tickers' and x['field']=='currency']
    check('reporting currency' in field['description'] and 'EOD prices' in field['description'],'名册字段')
    return cfg,refs,master,ticks,parts,files,field
def run():
    guard(OUT,3<<30)
    cfg,refs,master,ticks,parts,files,definition=prepare()
    with connect() as db:
        for name,data in [('old',cfg['fact']['path']),('prior',refs['证券']['path']),('a',list(parts)),('t',list(ticks)),('p',list(cfg['months']))]:
            db.read_parquet(data,hive_partitioning=False).create_view(name)
        sql=db.execute
        sql('create temp table m as select * from read_csv(?,all_varchar=true)',[master])
        check(sql('select distinct "table" from m').fetchall()==[('stocks',)],'旧主档')
        check(sql("""select count(*),count(distinct security_id),countif(prior.currency=m.currency)
           from prior join m using(ticker,security_id)""").fetchone()==(5097,)*3,'证券')
        check(sql("""select count(*),count(distinct ordinal),countif(o.currency=m.currency and o.currency=prior.currency)
            from old o join m using(ticker,security_id) join prior using(ticker,security_id)""").fetchone()==(327788,)*3,'财报输入')
        sql("""create temp table candidates as select o.ordinal,o.security_id,o.ticker,o.dimension,o.date,o.reportperiod,
              o.currency price_ccy,a.currency directory_ccy,a.unit statement_unit,a.result,a.possible_id,a.cik,a.link_state,
              o.assets historical_assets,a.original snapshot_assets,a.amount sec_amount,a.fxusd,
              case when a.dimension is null then 'UNMATCHED' when o.currency<>a.currency and a.result='DIFFERENT_UNIT' then 'BOTH'
              when o.currency<>a.currency then 'DIRECTORY' when a.result='DIFFERENT_UNIT' then 'FILING' else 'OTHER' end reason
              from old o left join (select * from a where field='assets') a using(ticker,security_id,dimension,date,reportperiod)""")
        check(sql("select count(*),count(distinct ordinal) from candidates").fetchone()==(327788,)*2,'总账')
        for dataset,col in [('stocks','price_ccy'),('fundamentals','directory_ccy')]:
            check(sql(f"""select count(*),count(distinct ordinal),countif(c.{col}=t.currency)
                from candidates c join t on c.ticker=t.ticker and c.security_id='SHARADAR:'||t.permaticker
                where t."table"=? and reason<>'UNMATCHED'""",[dataset]).fetchone()==(327314,)*3,'表级主档')
        cur=sql("select * from candidates where reason<>'OTHER' order by ordinal")
        keys=[c[0] for c in cur.description]
        rows={str(x[0]):dict(zip(keys,x)) for x in cur.fetchall()}
        for x in rows.values():
            if x['sec_amount'] is not None:x['sec_amount']=str(x['sec_amount'])
        cur=sql("""with expanded as (select security_id,observation_date,reportperiod as anchor,route,exact,unnest(annual_ordinals) as ordinal from p
            union all select security_id,observation_date,reportperiod,route,exact,unnest(quarter_ordinals) from p)
          select ordinal,observation_date,case when exact is null then 'NO_VALUE' when route<>dimension then 'OTHER_BRANCH'
          when reportperiod=anchor then 'SAME_PERIOD' else 'WINDOW' end,exact='0'
          from candidates join expanded using(security_id,ordinal) where reason<>'OTHER' order by 1,2""")
        trace=cur.fetchall()
    def stats(labels):
        sel=[v for v in rows.values() if v['reason'] in labels]
        refs=[t for t in trace if rows[str(t[0])]['reason'] in labels]
        unique=lambda ts:len({(rows[str(i)]['security_id'],day) for i,day,_,_ in ts})
        return dict(keys=len(sel),tickers=len({v['ticker'] for v in sel}),asset_result=dict(Counter(v['result'] or 'UNMATCHED' for v in sel)),
          observations=unique(refs),selected=unique(x for x in refs if x[2] in ('SAME_PERIOD','WINDOW')),
          same=unique(x for x in refs if x[2]=='SAME_PERIOD'),nonzero_same=unique(x for x in refs if x[2]=='SAME_PERIOD' and not x[3]))
    totals={k:stats(v.split()) for k,v in [('unmatched','UNMATCHED'),('directory','BOTH DIRECTORY'),('unit','BOTH FILING'),
        ('overlap','BOTH'),('distinct','DIRECTORY BOTH FILING')]}
    check(len(rows)==1936 and totals['distinct']['keys']==1462 and totals['unmatched']['keys']==474,'覆盖')
    cases=[int(i) for i,x in read(HISTORY)['original'].items() if x['changed']]
    check(len(cases)==39 and all(rows[str(i)]['reason'] in ('BOTH','DIRECTORY') for i in cases),'前身追溯')
    doc=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,source=sha(HISTORY),files=files,
       field=definition,total=327788,entries=rows,totals=totals,mergers=cases,refs=[list(x) for x in trace],
       columns=['ordinal','observation_date','use','archived_zero'],eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,doc),totals)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
