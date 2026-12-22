"""Quarter-end amount diagnostics, with explicit price, identity, unit and timing limitations."""
import tempfile
from pathlib import Path
from center import M,V,read,check,guard,sha,external_output_lock
from governance import WORK,PLAN,RULE,FIELDS
from normalize import connect
from evidence import save_new,acquisition
from quote_check import checked_manifest
import kibot_reference as kb
from form13_axis_replay import OUT as CHECKED,REPORT
from form13_quarter_axes import DAY,base,setup,POLICY as BASE
from form13_list_check import RAW,parse_text
from form13_key_gaps import COMMON,QUARTER,binding
SCRIPT=Path(__file__)
OUT=WORK/'持仓金额单位诊断'/sha(SCRIPT)[:16]/CHECKED.parent.name
KB=WORK/'行情参照'/('Kibot-'+sha(Path(kb.__file__))[:16])
AUDIT=CHECKED/'独立双向.json'
POLICY=dict(BASE,目标='识别同一申报金额的单位差异线索，不把近似比例作为改数依据。',
 范围='本季 D010 中全部 SHR。期权、基金、优先股、认股权、债务和未确定产品不混入普通股价格试验。',
 输入='已核验汇总分母、原始申报数量与金额、证券清单、D002、D003 未复权收盘、Kibot 原始口径。',
 业务边界='同代码同日不证明历史证券身份或交易所。必须区分独立报价一致、冲突、缺失和数值异常。',
 判断规则='按数量乘同日未复权收盘价，与原金额和千美元假说分别比较。数量差、类别、申报范围、重复证券、合报另列。',
 核验依据='SEC Form 13F 表格说明第 8 项 https://www.sec.gov/files/form13f.pdf 。千美元只测试历史单位混用可能，不能改变原表。',
 容差='申报金额按每行一美元精度核查。检验每行半个显示单位的合计闭区间。供应商金额显示半格五万美元、数量半格五十。保留边界。',
 输出='逐普通股差异键、申报级聚集、两种单位解释和相互排斥的结果，不发布不更正。',
 独立验收='从已固定的原始代码行情行及十进制复核价格与假设，检查范围边界、两个假说均可的微小值和无价格记录。')
def source():
    binding()
    check(sha(AUDIT)=='0a141c7fd717f7f8445bbf858ed5ae312b14478f9677147fdb1db5810cd3d224'
       and read(AUDIT)['source']==sha(REPORT) and all(sha(REPORT.parent/n)==h for n,h in read(REPORT)['files'].items()),'汇总复核')
    meta=read(KB/'核对索引.json')
    check(sha(KB/'核对索引.json')=='7e402f1fe03de2d477cbd451b3e9c8c147964997a64a9256c83fb5c38368d1b7'
       and sha(KB/'规则与范围.json')==meta['binding'] and sha(KB/'raw.json')==meta['receipts']['raw']
       and read(KB/'raw.json')['sha256']==sha(KB/'raw.parquet') and read(KB/'规则与范围.json')['ledger']==sha(kb.LEDGER),'独立行情')
    check(sha(FIELDS)==read(PLAN)['artifacts'][FIELDS.name],'字典')
    proof=acquisition()['tables']
    files={key:{f:h for f,h in checked_manifest(key,proof).items() if key=='tickers' or 'year=2026/' in f}
           for key in ('stocks','tickers')}
    return dict(snapshot=V,plan=sha(PLAN),version=RULE,day=DAY,script=sha(SCRIPT),files=files,
            sources={str(f):sha(f) for f in [AUDIT,KB/'核对索引.json',KB/'raw.parquet',RAW/(QUARTER+'.txt'),FIELDS]},
            rule=POLICY,eligible=False)
def evaluate(db,cfg,folder):
    for table,paths in cfg['files'].items():
        db.read_parquet(list(paths),hive_partitioning=False).create_view(table)
    db.read_parquet(str(KB/'raw.parquet'),hive_partitioning=False).create_view('prices')
    setup(db,base())
    q=db.execute
    labels=[c for _,c,_,_,tag,flag,_ in parse_text(RAW/(QUARTER+'.txt')) if flag!='*D*' and tag in COMMON]
    q("""create temp table quotes as select ticker,closeunadj::decimal(26,12) close_px from stocks where date=?""",[DAY])
    q("""create temp table comp as
        with ledger as (select * from detail where securitytype='SHR'),
        listed as (select ticker from tickers where "table"='stocks' and category like '%Common Stock%'),
        kibot as (select ticker,ref_close,flags,ordinal from prices where date=?),
        evidence as (select ledger.*,s.close_px,k.ref_close,k.ordinal,k.flags,
           (l.ticker is not null and coalesce(cusip in (select unnest(?)),false)) identified,
           case when s.close_px is null then 'NO_SHARADAR' when s.close_px<=0 then 'INVALID_SHARADAR'
                when k.ref_close is null then 'NO_KIBOT' when (k.flags & 31)<>0 or k.ref_close<=0 then 'INVALID_KIBOT'
                when s.close_px=k.ref_close then 'SAME' else 'DIFFERENT' end price_check
           from ledger left join quotes s using(ticker) left join kibot k using(ticker) left join listed l using(ticker)),
        probe as (select *,
            abs(close_px*reported_qty-reported_cash)*2<=n_lines dollar,
            abs(close_px*reported_qty-reported_cash*1000)*2<=1000*n_lines thousands,
            abs(ref_close*reported_qty-reported_cash)*2<=n_lines independent_dollar,
            abs(ref_close*reported_qty-reported_cash*1000)*2<=1000*n_lines independent_thousands
            from evidence)
        select *,
          case when method='UNPAIRED' then 'NO_POSITION'
            when reported_qty<=0 or reported_cash<=0 then 'NONPOSITIVE'
            when close_px is null or close_px<=0 then 'NO_PRICE'
            when dollar and thousands then 'BOTH'
            when dollar then 'DOLLAR_ONLY' when thousands then 'THOUSANDS_ONLY' else 'NEITHER' end explanation,
          (price_check='SAME' and identified and n_shared=0 and classes=1 and not attention and method='DIRECT'
            and reported_qty>0 and reported_cash>0 and abs(qty-reported_qty)<=50) strict_scope,
          (abs(cash-reported_cash*1000)<=50000+500*n_lines and abs(qty-reported_qty)<=50
            and abs(cash-reported_cash)>50000) scaled_relation
        from probe""",[DAY,labels])
    check(q("""select count(*),count(distinct(investorid,ticker)),countif(numeric_test='OUTSIDE'),
           countif(price_check='SAME' and (dollar is distinct from independent_dollar
                                       or thousands is distinct from independent_thousands))
           from comp""").fetchone()==(1759614,1759614,76447,0),'普通股分母')
    q("""create temp table review as select investorid,ticker,accession_number,cusip,price_check,ordinal,
        identified,strict_scope,scaled_relation,explanation,dollar,thousands,independent_dollar,independent_thousands
        from comp where numeric_test='OUTSIDE'""")
    q("""create temp table documents as select accession_number,count(*) n,
       countif(explanation='THOUSANDS_ONLY') price_thousands,countif(explanation='DOLLAR_ONLY') price_dollars,
       countif(scaled_relation) scaled,countif(strict_scope) tight,
       countif(strict_scope and scaled_relation and explanation='THOUSANDS_ONLY') tight_scaled
       from review group by 1""")
    for view,order in [('review','investorid,ticker'),('documents','accession_number')]:
        q('copy (select * from '+view+' order by '+order+') to ? (format parquet,compression zstd)',[str(folder/(view+'.parquet'))])
    return dict(rows=1759614,price=dict(q('select price_check,count(*) from comp group by 1').fetchall()),
       explanation=dict(q('select explanation,count(*) from comp group by 1').fetchall()),
       anomalies=dict(q('select explanation,count(*) from review group by 1').fetchall()),
       comparisons=dict(q('select price_check,count(*) from review group by 1').fetchall()),
       fixed=[list(r) for r in q('select explanation,count(*),countif(scaled_relation) from review where strict_scope group by 1 order by 1').fetchall()],
       simultaneous=dict(q("""select explanation,count(*) from review where price_check='SAME'
              and scaled_relation group by 1""").fetchall()),
       reports=dict(zip(['count','positions','scaled','strict','strict_scaled','affected'],
         q('select count(*),sum(n),sum(scaled),sum(tight),sum(tight_scaled),countif(tight_scaled>0) from documents').fetchone())))
def run():
    guard(OUT,6<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=source()
    mark=save_new(OUT/'条件.json',cfg)
    target=OUT/'普通股'
    if not target.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as td,connect() as db:
            folder=Path(td)
            stats=evaluate(db,cfg,folder)
            save_new(folder/'对照.json',dict(binding=mark,stats=stats,eligible=False,
                   files={f.name:sha(f) for f in folder.glob('*.parquet')}))
            folder.rename(target)
    p=target/'对照.json'
    check(read(p)['binding']==mark and all(sha(p.parent/n)==h for n,h in read(p)['files'].items()),'复用')
    print(p,sha(p),read(p)['stats'])
if __name__=='__main__':
    with external_output_lock(M/'金额单位实测.lock'):run()
