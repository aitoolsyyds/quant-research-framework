"""Reconcile non-unique share families and option identifiers against contemporaneous SEC lists."""
import tempfile
from evidence import acquisition,save_new
from quote_check import checked_manifest
from normalize import connect
from center import external_output_lock
from governance import PLAN,RULE,WORK
from form13_list_check import OUT as LIST, RAW,parse_text,POLICY as BASE
from form13_security_list import OUT as ORIGINAL
from form13_version_pairs import validate, CONTROL,REVIEW,DELTA,HISTORY
from form13_pair_replay import OUT as PAIR,SOURCE
from form13_direct import DAY
from form13_match import verify_master
from collections import Counter
from pathlib import Path
from center import M,read,sha,check,guard,V
def load_scopes(db):
    people,files,delta,stats=validate()
    refs=read(DELTA/'范围.json')
    check(verify_master(db)==refs['identity'],'证券映射')
    db.read_parquet(files,hive_partitioning=False).create_view('old_data')
    db.read_parquet(str(delta/'逐键.parquet'),hive_partitioning=False).create_view('extra')
    db.read_parquet(str(SOURCE.parent/'候选.parquet'),hive_partitioning=False).create_view('compare_pairs')
    db.execute('create temp table cohort(investorid varchar primary key,cik varchar,usable boolean,flags varchar,changed boolean)')
    db.executemany('insert into cohort values(?,?,?,?,?)',[(p['vendor']['id'],cik,bool(p['candidate']),'+'.join(p['risks']),cik in refs['people']) for cik,p in people.items()])
    db.execute('create temp table live(investorid varchar,accession_number varchar primary key)')
    db.executemany('insert into live values(?,?)',[(p['vendor']['id'],a) for p in people.values() for a in p['candidate']])
    db.execute("""create temp table allrows as select * from old_data anti join (select investorid from cohort where changed) using(investorid)
                    union all select * from extra""")
    db.execute("""create temp table missing as 
      select x.investorid,x.ticker,x.family,x.securitytype,x.vendor_groups,x.diagnostic,x.usable_as_hint,x.vendor_cash,x.vendor_units,
       x.accession_number prior,c.cik,c.usable,c.flags,d.change_type
      from allrows x join cohort c using(investorid) left join compare_pairs d using(investorid,ticker,securitytype)
      where x.securitytype is not null and (case when d.change_type is null then x.accession_number else d.new_ref end) is null""")
    db.execute("""create temp view src as select * from allrows semi join live using(investorid,accession_number)""")
    return people,files,stats

SCRIPT=Path(__file__)
OUT=WORK/'季度证券类别与缺口'/sha(SCRIPT)[:16]/LIST.name
QUARTER='2026q3'
FILE=LIST/'逐季检查.json'
ORIGINALS=ORIGINAL/'本批来源.json'
REPLAY=PAIR/'配对核对.json'
POLICY=dict(BASE,目标='按现行分母查清全部未配对明细，用同季度证券清单检验两类候选。不得作为已验证配对。',
 范围='2026 年第三季度全体 2557930 键及其未配对 91852 键。仅测试原方法未能对应的明细。',
 输入='同季度 SEC 证券清单两种格式、D002 原始主档、完整申报链及已独立复核逐键证据。',
 判断规则='可选版管理人中，对期权使用同名同状态连续三行和全表唯一的方向、标的及编号。普通股要求 D002 股票类别、精确证券号及清单明确股类。禁止凭金额、名称相似或前缀猜测。',
 容差='先冻结对应关系，再核金额五万美元、数量五十个原始单位的显示边界。含边界单列，不能据此改数。',
 输出='逐键原因和新线索，按原级别保留历史版本、合报、金额及时间风险。清单编码路径不是申报口径合规证明。',
 异常分类='时点或版本禁配、撤去、类型不明、多类、多源、缺编码、同股不同口径及无同码。',
 独立验收='从全部原件信息表重建申报组，按原始主档和证券清单重新求解，验证每个未配对键与两汇总方向。')
COMMON=('COM','COMMON','COMMON STOCK','COMMON SHARES','COM NEW','COM CL A','COM CL B','COM SHS',
        'ORD SHS','ORDINARY SHARES','ORD SHS CL A','ORD SHS CL B','CL A ORD SHS','CL B ORD SHS',
        'CL A COM','CL B COM','COM STK','SHS CL A','SHS CL B','USD CL A ORD SHS')
def binding():
    check(sha(FILE)=='4530c3a4ac4b0f8e0b704224c2746cacdefd4b956f75a2c9403a794501a5f50a' and
          sha(ORIGINALS)=='68e3648765fb5e3653f8c498b5bcad273fca14cdac63023c8b41996510ef669d','跨期清单')
    proof=read(REPLAY)
    check(sha(REPLAY)=='764a54640aaae30491c253d4d6de65c39aee478c1ad753912783a58d3a18867a'
        and proof['source']==sha(SOURCE) and read(SOURCE)['file']==sha(SOURCE.parent/'候选.parquet')
        and read(SOURCE)['binding']==sha(SOURCE.parent.parent/'范围.json') and
        read(SOURCE.parent.parent/'范围.json')['source']==sha(CONTROL),'上期分母')
    report=read(FILE)
    part=report['periods'][QUARTER]
    check(report['binding']==sha(LIST/'依据.json') and read(LIST/'依据.json')['directory']==sha(ORIGINAL/'清单.json')
        and read(ORIGINALS)['binding']==sha(ORIGINAL/'清单.json') and part['period']==DAY
        and not part['flags'] and part['text_rows']==part['rows']==25789
        and all(sha(RAW/k)==h for k,h in part['files'].items()),'清单时点及校验')
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,script=sha(SCRIPT),policy=POLICY,
          refs={str(f):sha(f) for f in [FILE,ORIGINALS,CONTROL,REPLAY,SOURCE]},quarter=DAY,eligible=False)
def controls(db):
    text=parse_text(RAW/(QUARTER+'.txt'))
    items=[];side_count=0
    for i,code,star,issuer,desc,status,_ in text:
        under=None
        if desc in ('CALL','PUT'):
            begin=i-(1 if desc=='CALL' else 2)
            triplet=text[begin-1:begin+2]
            check(len(triplet)==3 and triplet[0][2] and all(t[3]==issuer and t[5]==status for t in triplet)
                  and [k[4] for k in triplet[1:]]==['CALL','PUT'],'清单次序')
            under=triplet[0][1]
            side_count+=1
        items.append((i,code,desc,status,under))
    check(side_count==sum(t[2] for t in text)*2==12266,'期权边界')
    db.execute('create temp table official(row_no int,cusip varchar,label varchar,flag varchar,underlying varchar)')
    db.executemany('insert into official values (?,?,?,?,?)',items)
    master=checked_manifest('tickers',acquisition()['tables'])
    db.read_parquet(list(master),hive_partitioning=False).create_view('master')
    db.execute("""create temp table current_stock as
        select ticker,permaticker from master where "table"='stocks' and category like '%Common Stock%'
        group by 1,2""")
    db.execute("""create temp view distinct_list as select * from
        (select *,count(*) over(partition by cusip) multiplicity from official) where multiplicity=1 and flag<>'*D*'""")
    db.execute("""create temp view listed as select f.*,m.ticker,m.permaticker from distinct_list f
          join cusip_index m on m.cusip=coalesce(f.underlying,f.cusip) and m.multiplicity=1 and m.check_digit_ok""")
def test_links(db):
    q=db.execute
    q("""create temp table hints as
    with options as (
        select s.investorid,o.ticker,s.family,s.accession_number,s.cusip,s.sec_cash,s.sec_units,s.source_lines,s.class_count,
            s.shared_lines,s.sum_check,o.row_no,o.label,o.underlying,o.permaticker,'OPTION_ID' method
          from src s join listed o using(cusip)
          anti join cusip_index b on b.cusip=s.cusip
          where s.family in ('CALL','PUT') and s.family=o.label and s.ticker is null and o.underlying is not null
    ), common as (
        select s.investorid,s.ticker,s.family,s.accession_number,s.cusip,s.sec_cash,s.sec_units,s.source_lines,s.class_count,
            s.shared_lines,s.sum_check,o.row_no,o.label,o.underlying,o.permaticker,'SHARE_TYPE' method
          from src s join listed o using(cusip,ticker,permaticker) join current_stock using(ticker,permaticker)
          where s.family='SH' and o.underlying is null and o.label in (select unnest(?))
    ), seeds as (select * from options union all select * from common)
    select b.*,m.securitytype,count(*) over(partition by b.investorid,b.ticker,m.securitytype) candidates
        from seeds b join missing m using(investorid,ticker,family)
        where m.usable and coalesce(m.change_type,'')<>'REMOVED' and (
          (b.method='OPTION_ID' and m.securitytype in ('PUT','CLL') and m.vendor_groups=1) or
          (b.method='SHARE_TYPE' and m.securitytype='SHR' and m.vendor_groups>1))""",[list(COMMON)])
    q("""create temp table source_counts as
       select investorid,ticker,family,count(*) n from src where ticker is not null group by 1,2,3""")
    q("""create temp table gap_rows as
       with one as (select * from hints where candidates=1 and class_count=1), 
       quantities as (select investorid,ticker,sum(n) total from source_counts group by 1,2)
       select m.*,coalesce(n,0) same_count,coalesce(t.total,0) any_count,
         case when not m.usable then 'VERSION_OR_TIME'
              when m.change_type='REMOVED' then 'SUPERSEDED'
              when m.family='UNCLASSIFIED' then 'NO_TYPE'
              when m.vendor_groups>1 then 'MULTIPLE_TYPES'
              when n>1 then 'MULTIPLE_SOURCES'
              when coalesce(m.usable_as_hint,0)=0 then 'NO_IDENTIFIER'
              when t.total>0 then 'OTHER_FAMILY'
              else 'NO_SAME_TICKER' end cause,
         b.method,b.accession_number,b.cusip,b.underlying,b.row_no,b.label,b.permaticker,b.sec_cash,b.sec_units,b.source_lines,
         b.shared_lines,b.sum_check,
         case when b.method is null then 'NO_LINK'
              when b.sec_cash is null or b.sec_units is null or m.vendor_cash is null or m.vendor_units is null then 'UNKNOWN'
              when abs(vendor_cash-sec_cash)>50000 or abs(vendor_units-sec_units)>50 then 'OUTSIDE'
              when abs(vendor_cash-sec_cash)=50000 or abs(vendor_units-sec_units)=50 then 'BOUNDARY' else 'INSIDE' end numeric_test
          from missing m left join source_counts using(investorid,ticker,family)
          left join quantities t using(investorid,ticker)
          left join one b on b.investorid=m.investorid and b.ticker=m.ticker and b.securitytype=m.securitytype
           and ((method='OPTION_ID' and n is null) or (method='SHARE_TYPE' and n=1))""")
    check(q("""select count(*),count(distinct (investorid,ticker,securitytype)),count(method),
          count(distinct (accession_number,cusip,family)) filter(where method is not null)
          from gap_rows""").fetchone()[:2]==(91852,91852),'未配分母')
    check(not q("""select 1 from gap_rows where method is not null group by accession_number,cusip,family
             having count(*)>1 limit 1""").fetchall(),'重复')
    return dict(causes=dict(q('select cause,count(*) from gap_rows group by 1').fetchall()),
       checks=[list(r) for r in q('select method,numeric_test,count(*) from gap_rows group by 1,2 order by 1,2').fetchall()],
       categories=dict(q('select securitytype,count(*) from gap_rows group by 1').fetchall()),
       tickers=q('select count(distinct ticker) from gap_rows').fetchone()[0],
       managers=q('select count(distinct investorid) from gap_rows').fetchone()[0])
def run():
    guard(OUT,7<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'依据.json',binding())
    dest=OUT/'全部未配'
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as t,connect() as db:
            folder=Path(t)
            load_scopes(db)
            controls(db)
            stats=test_links(db)
            f=folder/'逐键.parquet'
            db.execute('copy (select * from gap_rows order by investorid,ticker,securitytype) to ? (format parquet,compression zstd)',[str(f)])
            save_new(folder/'缺口.json',dict(binding=mark,stats=stats,file=sha(f),eligible=False))
            folder.rename(dest)
    p=dest/'缺口.json'
    check(read(p)['binding']==mark and read(p)['file']==sha(dest/'逐键.parquet'),'回读')
    print(p,sha(p),read(p)['stats'])
if __name__=='__main__':
    with external_output_lock(M/'季度持仓缺口.lock'):run()
