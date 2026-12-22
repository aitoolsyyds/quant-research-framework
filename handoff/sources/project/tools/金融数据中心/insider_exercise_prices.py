"""Full DA/DD screen for possible confusion of exercise and per-share transaction price."""
from pathlib import Path
import tempfile
from collections import Counter
from center import M,V,guard,sha,read,check,external_output_lock
from governance import PLAN,RULE,WORK,FIELDS
from evidence import save_new
from normalize import connect
from insider_column_impact import BASE,PRIOR,VERS,VERSIONS,scope,PK,setup
from insider_term_dates import OUT as TERMS,REPORT,INDEX,LEDGER
from insider_nature_precision import CHECK
from insider_nature_queue import QUEUE
SCRIPT=Path(__file__)
OUT=WORK/'内部人衍生交易两种价格'/sha(SCRIPT)[:16]
RESULT=OUT/'双价格全表初筛.json'
def inputs(db,yr,src,cfg):
    path=BASE/yr/'对账.json';links=BASE/yr/'links.parquet';f=VERSIONS/(yr+'.json');flags=f.with_suffix('.parquet')
    file,=[Path(k) for k in cfg['files']['insiders'] if 'year='+yr+'/' in k]
    check(sha(path)==src and sha(links)==read(path)['links'] and sha(f)==read(VERS)['annual'][yr] and
       sha(flags)==read(f)['sha256'] and sha(file)==cfg['files']['insiders'][str(file)],'年度 '+yr)
    for n,p in [('vendor',file),('links',links),('versions',flags)]:db.read_parquet(str(p),hive_partitioning=False).create_view(n,replace=True)
    return dict(program=sha(SCRIPT),links=src,vendor=sha(file),versions=sha(f),sec=sha(REPORT),scope=sha(CHECK))
def one(db,yr,src,cfg):
    binding=inputs(db,yr,src,cfg);dest=OUT/yr
    guard(OUT,4<<30)
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp:
            stage=Path(tmp);part=stage/'价格分层.parquet'
            n=db.sql("select count(*) from vendor where securityadcode in ('DA','DD')").fetchall()[0][0]
            db.execute(f"""create or replace temp table scoped as
              select {PK},securityadcode kind,transactioncode as tcode,linkage,flags,
                sec.q as q,sec.acc as acc,sec.sk as sk,sec.branch as branch,sec.sec_price as price,
                transactionpricepershare as vendor_price,priceexercisable as vendor_exercise,sec.reporter reporter,
                issuer,raw_name_equal,raw_ticker_equal,date_check,price_check
              from vendor join links using({PK}) join versions using({PK})
              where securityadcode in ('DA','DD')""")
            check(db.sql(f"""select count(*),count(distinct({PK})),
               countif(linkage='CANDIDATE' and (branch is distinct from 'DERIV_TRANS' or acc is null))
               from scoped""").fetchall()==[(n,n,0)],'完整键')
            db.execute(f"""copy (with x as (
                select s.*,e.conv_exercise_price as exercise,e.accession_number is not null located,
                num(vendor_price) vp,num(vendor_exercise) ve,num(price) sp,num(e.conv_exercise_price) se
                from scoped s left join exercise_data e on s.q=e.q and s.acc=e.accession_number and s.sk=e.deriv_trans_sk)
               select * exclude(vp,ve,sp,se),
                 case when flags<>0 then 'VERSION_HOLD'
                  when linkage<>'CANDIDATE' then 'NO_SINGLE_LINK'
                  when (vendor_price<>'' and vp is null) or (vendor_exercise<>'' and ve is null)
                    or (price<>'' and sp is null) or (exercise<>'' and se is null) then 'FORMAT'
                  when se is null then 'EXERCISE_EMPTY'
                  when vp is null then 'VENDOR_EMPTY'
                  when sp is null and vp=se then 'EXERCISE_ONLY'
                  when sp is null then 'TRANSACTION_EMPTY'
                  when sp=se then 'SAME_SEC_PRICE'
                  when vp=sp then 'TRANSACTION_EXACT'
                  when vp=se then 'EXERCISE_EXACT'
                  when abs(vp-se)<=0.0005 and abs(vp-sp)>0.0005 then 'EXERCISE_PRECISION_TEST'
                  when abs(vp-sp)<=0.005 and abs(vp-se)>0.005 then 'TRANSACTION_PRECISION_TEST'
                  else 'OTHER' end as reason,
                 coalesce(vp=ve,false) as same_vendor,coalesce(sp<>se,false) as sec_distinct,
                 coalesce(vp=se,false) as same_exercise,coalesce(vp=sp,false) as same_trade,
                 false as eligible
               from x order by {PK}) to ? (format parquet,compression zstd)""",[str(part)])
            db.read_parquet(str(part)).create_view('audited',replace=True)
            check(db.sql(f"""select count(*),count(distinct({PK})),countif(eligible or
              located<>(linkage='CANDIDATE') or (reason like 'EXERCISE_%' and flags<>0))
              from audited""").fetchall()==[(n,n,0)],'关联遗漏')
            counts=dict(db.sql("select reason,count(*) from audited group by 1").fetchall())
            stats=db.sql("""select countif(same_vendor),countif(located),countif(located and flags=0),
                countif(sec_distinct and flags=0),countif(reason='EXERCISE_EXACT' and same_vendor),
                countif(reason='EXERCISE_EXACT' and date_check='EXACT' and raw_name_equal and raw_ticker_equal),
                countif(reason='EXERCISE_EXACT' and num(price)=0) from audited""").fetchall()[0]
            nums=dict(zip('same_vendor located clear_link sec_distinct exercise_vendor_also exact_date_raw_names zero_trade'.split(),stats))
            save_new(stage/'分区.json',dict(binding=binding,rows=n,counts=counts,metrics=nums,sha256=sha(part),eligible=False))
            stage.rename(dest)
    p=dest/'分区.json';r=read(p)
    check(r['binding']==binding and r['sha256']==sha(dest/'价格分层.parquet') and sum(r['counts'].values())==r['rows'] and not r['eligible'],'分区复核')
    return sha(p),r
def run():
    cfg=scope();guard(OUT,4<<30)
    check(sha(CHECK)=='1ba89edb213bf70c4c57bf2e5371a13e9fbcc8efff8ee653efacf9610022cf3e'
       and sha(REPORT)=='ed0acef87da09c46e2b1f509cedebd3eac3d3d1ffa5cf45e88dc4292ee3ee3e4'
       and sha(FIELDS)==read(PLAN)['artifacts'][FIELDS.name],'依据')
    paths=[]
    for q in read(REPORT)['archives']:
        p=TERMS/q/'DERIV_TRANS/核对.json';f=p.with_name('补充列.parquet')
        check(sha(p)==read(REPORT)['files'][q+'/DERIV_TRANS'] and sha(f)==read(p)['sha256'],'行权价格')
        paths.append(str(f))
    OUT.mkdir(exist_ok=True,parents=True);parts={};counts=Counter();metrics=Counter()
    with connect() as db:
        setup(db)
        db.read_parquet(paths,filename=True).create_view('prices')
        db.execute(r"""create temp view exercise_data as select regexp_extract(filename,'/([0-9]{4}q[1-4])/',1) q,
          accession_number,deriv_trans_sk,conv_exercise_price from prices""")
        check(db.sql('select count(*),count(distinct(q,accession_number,deriv_trans_sk)),countif(q=\'\') from exercise_data').fetchall()==[(2757824,2757824,0)],'交易键')
        for yr,h in sorted(read(PRIOR)['years'].items()):
            parts[yr],r=one(db,yr,h,cfg)
            counts.update(r['counts']);metrics.update(r['metrics'])
            if len(parts)%5==0:print(yr,sum(counts.values()),flush=True)
        db.read_parquet([str(OUT/yr/'价格分层.parquet') for yr in parts]).create_view('all_keys')
        db.read_parquet(str(QUEUE)).create_view('probes')
        overlap=dict(db.sql(f"""select a.reason,count(*) from all_keys a join probes p using({PK})
            where p.branch='DERIV_TRANS' group by 1""").fetchall())
    check(len(parts)==19 and sum(counts.values())==2318190 and metrics['same_vendor']==1427957 and
          sum(overlap.values())==overlap.get('NO_SINGLE_LINK')==421,'分母及先前候选')
    print(save_new(RESULT,dict(version=RULE,plan=sha(PLAN),snapshot=V,source=sha(CHECK),script=sha(SCRIPT),dictionary=sha(FIELDS),
        parts=parts,counts=dict(counts),metrics=dict(metrics),prior_ambiguity=overlap,eligible=False,applied=0,
        scope='仅 DA/DD。修订风险优先隔离。旧单候选不是已确认身份。各金额精确比较，显示精度邻近单列。未归类为错误或修正。')),dict(counts),dict(metrics))
if __name__=='__main__':
    with external_output_lock(M/'内部人全列复验.lock'):run()
