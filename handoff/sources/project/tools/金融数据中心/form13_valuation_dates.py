"""Check quarter valuation alternatives against all comparable keys, including controls."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,guard,read,check,sha,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from normalize import connect
from evidence import save_new,acquisition
from quote_check import checked_manifest
from form13_control_values import OUT as PREV,RECEIPT,POLICY as BASE
from form13_unit_cohort import BATCH,PROOF,HISTORY,REVIEW,DAY
from form13_unit_replay import KB

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓估值日期'/sha(SCRIPT)[:16]/PREV.parent.name
FOLDER=OUT/'逐申报核对'
RESULT=FOLDER/'估值日期.json'
DATES=('2026-06-30','2026-08-31','2026-09-28','2026-09-29',DAY,'2026-10-01')
EVENTS=('split','spinoff','spinoffdividend','tickerchangefrom','tickerchangeto','spacmerger','listed',
        'delisted','exchangeto','exchangefrom','acquisitionby','mergerfrom','mergerto','namechangeto','namechangefrom')
POLICY=dict(BASE,目标='核查估值日期假设、公司行动时序、申报版本及合计掩盖的逐行差异。',
 范围='原对照全部 41316 键，分别列示 841 个敏感性异常、61 个逐行反例和其余键。限定 2026Q3。',
 输入='逐行 XML 回读、申报版本、原包敏感性对照、未复权价格双源和公司行动。日期按日保留，不能证明交付时点。',
 判断规则='同一申报按原日期和指定相邻日期对照，数量固定。申报行分别检验美元和千美元。报价不一致或缺任一侧则不试验。只记录同一申报中额外对应的其他键，保留多解。',
 容差='每行半个申报显示单位，使用十进制。收盘价精确相等。保留同日、前月末、前季末和前两个交易日，次日仅作负对照。',
 业务边界='前期价符合不能倒推申报估值日，后续行动不能用于更改当时价格。共用输入不能作为独立确证。金额、单位及身份均不得据此修正。',
 输出='逐键、逐日核查及原申报号。区分方向、前后行动、修订、对照与未解释项。',
 独立验收='从 D003、D007 及 Kibot 未调整原始文件复算日期、事件和每行候选，复查申报修订及同一文件内的其他证券。')
def inputs():
    info=acquisition()['tables']
    records=read(RECEIPT)
    meta=RECEIPT.parent.parent/'范围.json'
    check(sha(RECEIPT)=='74bbb7f589eb609f17d1bf344bc1fb3f789b7a84d413669d419bd6331a30d209'
       and records['binding']==sha(meta) and read(meta)['proof']==sha(PROOF)
       and records['sha256']==sha(RECEIPT.parent/'逐键.parquet')
       and all(sha(BATCH/n)==h for n,h in read(PROOF)['files'].items()),'持仓来源')
    prior=BATCH.parent/'依据.json'
    check(sha(prior)==read(PROOF)['binding'] and
          all(sha(f)==read(prior)['sources'][str(f)] for f in (HISTORY,REVIEW/'异动申报.json',REVIEW/'管理人.json')),'申报链')
    check(sha(KB/'核对索引.json')=='7e402f1fe03de2d477cbd451b3e9c8c147964997a64a9256c83fb5c38368d1b7'
          and sha(KB/'raw.json')==read(KB/'核对索引.json')['receipts']['raw']
          and sha(KB/'raw.parquet')==read(KB/'raw.json')['sha256'],'参照')
    paths={t:{n:h for n,h in checked_manifest(t,info).items() if 'year=2026/' in n} for t in ('stocks','actions')}
    return dict(script=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,dates=list(DATES),events=list(EVENTS),
            policy=POLICY,paths=paths,files={str(f):sha(f) for f in (RECEIPT,PROOF,KB/'核对索引.json',HISTORY,
                REVIEW/'异动申报.json',REVIEW/'管理人.json')},eligible=False)
def calc(db,cfg,folder):
    q=db.execute
    for t,files in cfg['paths'].items():
        db.read_parquet(list(files),hive_partitioning=False).create_view(t)
    for t,f in [('p',BATCH/'checks.parquet'),('l',BATCH/'perline.parquet'),('v',RECEIPT.parent/'逐键.parquet'),
                ('kb',KB/'raw.parquet')]:
        db.read_parquet(str(f),hive_partitioning=False).create_view(t)
    docs=read(HISTORY);docs.update(read(REVIEW/'异动申报.json'))
    q("create temp table filings(accession_number varchar primary key,form varchar,amendment varchar,accepted varchar)")
    db.executemany("insert into filings values (?,?,?,?)",[(a,r['form'],r['type'],r['stamp']) for a,r in docs.items()])
    q("""create temp table groups as select p.investorid,p.ticker,p.cusip,p.accession_number,v.unit_case,p.close_px,
        case when v.robust and v.numeric_test<>'OUTSIDE' then 'CHECK'
          when (p.explanation='DOLLAR_ONLY' and not p.usd) or (p.explanation='THOUSANDS_ONLY' and not p.k)
            then 'AGGREGATE_ONLY' else 'OTHER' end category,form,amendment,accepted
        from p join v using(investorid,ticker,accession_number,numeric_test,close_px)
        join filings using(accession_number)""")
    check(dict(q('select category,count(*) from groups group by 1').fetchall())==
          {'CHECK':841,'AGGREGATE_ONLY':61,'OTHER':40414},'组别')
    q("""create temp table quotes as
       with universe as (select distinct ticker,unnest(?) as ref_day from groups),
       test as (select u.*,s.closeunadj::decimal(25,12) px,b.ref_close,b.flags
          from universe u left join stocks s on s.date=u.ref_day and s.ticker=u.ticker
          left join kb b on b.date=u.ref_day and b.ticker=u.ticker)
       select *,case when px is null or ref_close is null then 'MISSING'
          when px<=0 or ref_close<=0 or (flags & 31)<>0 then 'INVALID'
          when px=ref_close then 'SAME' else 'DIFFERENT' end price_state from test""",[list(DATES)])
    check(q('select count(*),count(distinct (ticker,ref_day)) from quotes').fetchall()==[(3522,3522)],'报价键')
    q("""create temp table exposure as with source as (
       select ticker,date,action,contraticker from actions where action in (select unnest(?))
          and date>='2026-06-30' and date<='2026-12-31'),
       mentions as (select distinct ticker,date,action from source union
            select distinct contraticker,date,action from source where contraticker not in ('','N/A'))
       select ticker,countif(date<=?) prior_actions,countif(date>?) later_actions,
         countif(action='split' and date<=?) prior_splits,countif(action='split' and date>?) later_splits
       from mentions group by ticker""",[list(EVENTS),DAY,DAY,DAY,DAY])
    q("""create temp table comparison as with mapped as (
        select g.accession_number,g.cusip,r.ref_day,r.price_state,r.px,count(*) n,
          bool_and(abs(l.units*r.px-l.amount)*2<=1) usd,
          bool_and(abs(l.units*r.px-1000*l.amount)*2<=1000) k
          from groups g join l using(accession_number,cusip) join quotes r using(ticker)
          group by 1,2,3,4,5),
        keys as (select g.*,r.ref_day,r.price_state,r.px,r.n,
          case when price_state<>'SAME' then 'UNTESTED' when usd and k then 'B'
            when k then 'K' when usd then 'D' else 'N' end result,
            coalesce(prior_actions,0) prior_actions,coalesce(later_actions,0) later_actions,
            coalesce(prior_splits,0) prior_splits,coalesce(later_splits,0) later_splits
          from mapped r join groups g using(accession_number,cusip) left join exposure using(ticker))
        select *,countif(result='D' and unit_case='N') over(partition by accession_number,ref_day)
           -if(result='D' and unit_case='N',1,0) other_d,
           countif(result='K') over(partition by accession_number,ref_day)-if(result='K',1,0) other_k
        from keys""")
    check(q("""select count(*),count(distinct(accession_number,cusip,ref_day)),
       countif(ref_day=? and (result<>unit_case or close_px<>px)) from comparison""",[DAY]).fetchall()==[(247896,247896,0)],'季度或重复')
    q('copy (select * from comparison order by accession_number,cusip,ref_day) to ? (format parquet, compression zstd)',
        [str(folder/'日期对照.parquet')])
    def groups(sql):
        cur=q(sql)
        cols=[r[0] for r in cur.description]
        return [dict(zip(cols,row)) for row in cur.fetchall()]
    return dict(bydate=groups("""select category,unit_case,ref_day,count(*) n,countif(result='D') d,
               countif(result='D' and other_d>0) d_other,countif(result='K') k,countif(result='UNTESTED') missing,
               countif(result='K' and other_k>0) k_other
               from comparison where category<>'OTHER' group by 1,2,3 order by 1,2,3"""),
      events=groups("""select category,unit_case,count(*) n,countif(prior_actions>0) actions_before,
              countif(later_actions>0) actions_after,countif(prior_splits>0) split_before,
              countif(later_splits>0) split_after,countif(amendment<>'') amended
              from comparison where ref_day='2026-09-30' group by 1,2 order by 1,2"""),
      scope=groups("""with grouped as (select category,unit_case,accession_number,cusip,
          countif(ref_day<'2026-09-30' and result='D') earlier,
          countif(ref_day<'2026-09-30' and result='D' and other_d>0) shared,
          countif(ref_day>'2026-09-30' and result='D') future,
          countif(ref_day<'2026-09-30' and result='UNTESTED') no_quote
          from comparison group by 1,2,3,4)
          select category,unit_case,count(*) n,countif(earlier>0) earlier_match,countif(earlier>1) multiple,
             countif(shared>0 and earlier=1 and future=0) with_other,countif(future>0) later_match,countif(no_quote>0) missing
             from grouped group by 1,2 order by 1,2"""))
def run():
    guard(OUT,4<<30)
    cfg=inputs()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'条件.json',cfg)
    if not FOLDER.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            folder=Path(tmp)
            stats=calc(db,cfg,folder)
            save_new(folder/RESULT.name,dict(binding=mark,stats=stats,sha256=sha(folder/'日期对照.parquet'),eligible=False,corrected=0))
            folder.rename(FOLDER)
    r=read(RESULT)
    check(mark==r['binding'] and sha(FOLDER/'日期对照.parquet')==r['sha256'],'回读')
    print(RESULT,sha(RESULT))
    for k,values in r['stats'].items():
        print(k,[v for v in values if v['category']=='CHECK'])
if __name__=='__main__':
    with external_output_lock(M/'机构持仓日期核验.lock'):run()
