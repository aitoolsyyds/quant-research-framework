"""Map institutional holders and securities independently. No automatic historical splice."""
from collections import Counter,defaultdict
import csv
import io
from pathlib import Path
import re
import sys
import tempfile
import zipfile

from center import M,V,check,external_output_lock,guard,read,sha
from evidence import acquisition,commit,save_new
from governance import PLAN,QUEUE,WORK,RULE,SNAP
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓身份'/sha(SCRIPT)[:16]
PRIOR='dc0e09271a8b37f5c7d93df60f95506849c1dd69e1f644114197fe3102d6cfc5'
RULES={
 '目标':'给每行持仓提供管理人、证券主档、CUSIP 线索与未关联原因，查清缺口分母。',
 '范围':'D002 主档全表，D007 公司行动、D010 明细、D011 和 D012 两类汇总全期。',
 '业务边界':'管理人 CIK 与证券 permaticker 分开。当前代码关系和历史类别不得互相替代。',
 '输入':'冻结原始主档 ZIP、分区、字段及主键核验的逐年缺码清单。',
 '输出':'管理人编号表、证券标识候选、分年未关联键和各类别明细数，月份按真实报告日。',
 '判断规则':'先按专属管理人编号和证券代码两个独立域核对。CUSIP 核位、映射冲突、类别、原码与相关代码分别标识，不根据近似名称确定身份。',
 '核验依据':'D002 永久编号、SEC 路径、空格分隔多标识及相关代码说明，D007 关系，CUSIP 校验位规则。',
 '容差':'主键、8 位主体加校验位和原始映射精确复核，不按大小写或相似度猜测。',
 '异常分类':'缺主档 D，标识多解和冲突待查。名称、代码或校验位一致仍缺历史有效期与申报原件。',
 '修复方法':'按申报人、报告日、申报号、CUSIP、原证券类别、代码沿革和修订复核。',
 '修复边界':'不拼接新旧主体，不借用其他股权类别，相关代码、同名及公司行动只作线索。',
 '关联影响':'Q03、Q16、Q19、历史池和持仓派生输入。不得生成交易与因子。',
 '独立验收':'Python 从原包按域重建映射，与 SQL 双向差集和既有 Q02 原键分区逐项相符。保留坏校验位、缺值和碰撞试例。',
 '失败恢复':'年度原子写入与回读，原始证据或程序变化后重新绑定。',
 '完成条件':'每条来源记录恰一次归类，缺码及候选均可追溯，阶段证据只登记部分。',
 '持续维护':'按新旧版本、公司行动、代码重用和披露版本重查受影响分区。'}

def valid(code):
    if not re.fullmatch('[A-Z0-9]{8}[0-9]',code):
        return False
    n=0
    for i,c in enumerate(code[:8]):
        value=int(c,36)*(1+i%2)
        n+=value//10+value%10
    return (n+int(code[8]))%10==0

def crosswalk(db):
    check(valid('037833100') and valid('594918104') and not any(valid(k) for k in ('037833101','','XYZ','0000000?0')),'CUSIP tests')
    source=read(SNAP)['tickers']
    people=set()
    stocks=set()
    codes=set()
    with zipfile.ZipFile(source['path']) as z,z.open(z.namelist()[0]) as f:
        data=csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
        check(data.fieldnames==source['fields'],'master schema')
        for r in data:
            if r['table']=='holdings_investor':
                cik=re.fullmatch(r'https://www\.sec\.gov/cgi-bin/browse-edgar\?action=getcompany&CIK=([0-9]{10})',r['secfilings'])
                check(cik and int(cik[1])!=0,'unresolved manager CIK')
                people.add((r['ticker'],cik[1],r['name']))
            else:
                stocks.add((r['ticker'],r['permaticker']))
                for cusip in r['cusips'].split():
                    codes.add((r['ticker'],r['permaticker'],cusip))
    db.execute("""create temp table managers as select ticker investorid,right(secfilings,10) cik,name
        from tickers where "table"='holdings_investor'""")
    db.execute("""create temp view instruments as select * from tickers where "table"<>'holdings_investor'""")
    db.execute('create temp table securities as select distinct ticker,permaticker from instruments')
    db.execute("""create temp table codes as select distinct ticker,permaticker,unnest(string_split(cusips,' ')) cusip
          from instruments where cusips<>''""")
    for name,expected in [('managers',people),('securities',stocks),('codes',codes)]:
        rows=db.sql('select * from '+name).fetchall()
        check(set(rows)==expected and len(rows)==len(expected),'raw reference '+name)
    check(len({v[0] for v in people})==len(people)==len({v[1] for v in people}),'CIK collision')
    check(len({v[0] for v in stocks})==len(stocks),'ambiguous ticker')
    invalid=sorted({c for _,_,c in codes if not valid(c)})
    db.execute("create temp table bad(cusip varchar)")
    if invalid:
        db.executemany("insert into bad values(?)",[(x,) for x in invalid])
    db.execute("""create temp table cusip_index as
        with refs as (select cusip,count(distinct permaticker) multiplicity from codes group by 1)
        select c.*,multiplicity,b.cusip is null as check_digit_ok
        from codes c join refs using(cusip) left join bad b using(cusip)""")
    db.execute("""create temp table sec_index as
      select s.ticker,s.permaticker,count(c.cusip) identifier_count,
          count(c.cusip) filter (c.check_digit_ok and c.multiplicity=1) usable_as_hint
      from securities s left join cusip_index c using(ticker,permaticker) group by 1,2""")
    db.execute("""create temp table related as select alias,count(distinct permaticker) related_ids from
        (select unnest(string_split(relatedtickers,' ')) as alias,permaticker from instruments
         where relatedtickers<>'') group by alias""")
    db.execute("""create temp table events as select alias,min(date) first_seen,max(date) last_seen,count(*) mentions
        from (select date,ticker alias from actions union all select date,contraticker from actions)
        where alias<>'' group by alias""")
    return dict(managers=len(people),securities=len(stocks),cusip_links=len(codes),bad_checksum=len(invalid),
                shared_codes=db.sql('select count(distinct cusip) from cusip_index where multiplicity>1').fetchall()[0][0])

def coverage(db,yr,old):
    count=db.sql('select count(*) from holdings').fetchall()[0][0]
    check(db.sql("""select count(*),count(*) filter(m.cik is null),count(*) filter(m.name<>h.investorname)
        from holdings_investor h left join managers m using(investorid)""").fetchall()[0][1:]==(0,0),'manager summary')
    check(db.sql("""select count(*) from holdings h join holdings_investor i using(date,investorid)
        join managers m using(investorid)""").fetchall()==[(count,)],'detail manager coverage')
    db.execute("""create or replace temp table positions as select date,ticker,securitytype,count(*) as n
           from holdings group by all""")
    db.execute("""create or replace temp table exposure as
       select p.*,s.permaticker,s.identifier_count,s.usable_as_hint,h.name,
            r.related_ids,e.mentions,e.first_seen,e.last_seen,
            case when permaticker is null then 'NO_SECURITY_MASTER'
                 when usable_as_hint=0 then 'NO_USABLE_IDENTIFIER'
                 when usable_as_hint>1 then 'MULTIPLE_HISTORICAL_CODES'
                 else 'SINGLE_CANDIDATE' end as status
       from positions p join holdings_ticker h using(date,ticker)
       left join sec_index s using(ticker) left join related r on r.alias=p.ticker
       left join events e on e.alias=p.ticker""")
    total,keys,entries=db.sql('select sum(n),count(distinct(date,ticker)),count(*) from exposure').fetchall()[0]
    check(count==total and keys==db.sql('select count(*) from holdings_ticker').fetchall()[0][0]
          and entries==db.sql('select count(*) from positions').fetchall()[0][0],'expanded/lost keys')
    missing=db.sql("""select ticker,sum(n),count(distinct date) from exposure
                    where status='NO_SECURITY_MASTER' group by ticker""").fetchall()
    for t,col in [('holdings',1),('holdings_ticker',2)]:
        path,=old.parent.glob('Q02.01.'+t+'.*year='+yr+'_*.json')
        check(read(old.parent/'分区清单.json')['files'][path.name]==sha(path),'prior binding')
        check({r[0]:r[col] for r in missing}==dict(read(path)['refs']['ticker']['missing']),'per-code gap '+t)
    bykind=[list(r) for r in db.sql("""select status,securitytype,sum(n),count(*),
      sum(if(related_ids is not null,n,0)),sum(if(mentions is not null,n,0)),
      sum(if(related_ids is not null or mentions is not null,n,0))
      from exposure group by 1,2 order by 1,2""").fetchall()]
    return dict(rows=count,keys=keys,groups=bykind,orphans=len(missing))

def store_table(db,table,path):
    db.execute('copy '+table+' to ? (format parquet, compression zstd)',[str(path)])
    for sql in ('select * from '+table+' except all select * from read_parquet(?)',
                'select * from read_parquet(?) except all select * from '+table):
        check(not db.execute('select 1 from ('+sql+') limit 1',[str(path)]).fetchall(),'index readback '+table)

def run(register):
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    proof=acquisition()['tables']
    inputs={k:checked_manifest(k,proof) for k in ('holdings','holdings_investor','holdings_ticker','tickers','actions')}
    master=Path(read(SNAP)['tickers']['path'])
    check(sha(master)==proof['tickers']['sha256'] and sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'bindings')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[r for r in csv.DictReader(f) if r['dataset'] in ('holdings','holdings_ticker') and r['parent']=='Q03']
    check({r['input']:r['expected_sha256'] for r in jobs}=={**inputs['holdings'],**inputs['holdings_ticker']},'queue')
    old,=[p for p in (WORK/'主键与引用').glob('*/主键回读.json') if sha(p)==PRIOR]
    check(sha(old.parent/'分区清单.json')==read(old)['references'][str(old.parent/'分区清单.json')],'Q02 source')
    cfg=dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),rule=RULES,prior=PRIOR,
        inputs=inputs,master=sha(master),standard='https://www.cusip.com/pdf/news/CUSIP-ACommonLanguageForEfficientMarkets_2022.pdf')
    policy=save_new(OUT/'规则与范围.json',cfg)
    summary=Counter()
    years={}
    all_missing=set()
    with connect() as db:
        for t in ('tickers','actions'):
            db.read_parquet(list(inputs[t]),hive_partitioning=False).create_view(t)
        info=crosswalk(db)
        folder=OUT/'主档'
        if not folder.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as td:
                tmp=Path(td)
                for t in ('managers','sec_index','cusip_index'):
                    store_table(db,t,tmp/(t+'.parquet'))
                save_new(tmp/'清单.json',dict(policy=policy,stats=info,files={p.name:sha(p) for p in tmp.glob('*.parquet')}))
                tmp.rename(folder)
        roll=read(folder/'清单.json')
        check(roll['policy']==policy and info==roll['stats'] and all(sha(folder/k)==v for k,v in roll['files'].items()),'master')
        for path in sorted(inputs['holdings']):
            yr=Path(path).parent.name[5:]
            target=OUT/yr
            if not target.exists():
                guard(target,3<<30)
                for t in ('holdings','holdings_investor','holdings_ticker'):
                    file,=[p for p in inputs[t] if Path(p).parent.name=='year='+yr]
                    db.read_parquet(file,hive_partitioning=False).create_view(t,replace=True)
                result=coverage(db,yr,old)
                with tempfile.TemporaryDirectory(dir=OUT) as td:
                    tmp=Path(td)
                    store_table(db,'exposure',tmp/'身份.parquet')
                    save_new(tmp/'统计.json',dict(policy=policy,yr=yr,stats=result,sha256=sha(tmp/'身份.parquet')))
                    check(sha(SCRIPT)==cfg['program'],'code drift')
                    tmp.rename(target)
                print(yr,result['rows'],flush=True)
            rec=read(target/'统计.json')
            check(rec['policy']==policy and rec['yr']==yr and sha(target/'身份.parquet')==rec['sha256'],'annual hash')
            years[yr]=sha(target/'统计.json')
            summary['tickers_quarters']+=rec['stats']['keys']
            all_missing.update(r[0] for r in db.execute("select distinct ticker from read_parquet(?) where status='NO_SECURITY_MASTER'",
                                                       [str(target/'身份.parquet')]).fetchall())
            for status,kind,n,_,related,events,either in rec['stats']['groups']:
                summary['rows']+=n
                summary[status]+=n
                if status=='NO_SECURITY_MASTER':
                    summary['related_hint']+=related
                    summary['action_hint']+=events
                    summary['either_hint']+=either
    check(summary['rows']==proof['holdings']['rows'] and summary['tickers_quarters']==proof['holdings_ticker']['rows']
          and summary['NO_SECURITY_MASTER']==read(old)['tables']['holdings']['counts']['ticker_unmatched_rows']
          and len(all_missing)==read(old)['tables']['holdings_ticker']['missing_codes']['ticker'],'scope')
    report=dict(policy=policy,plan=sha(PLAN),version=RULE,snapshot=V,states={j['id']:'PARTIAL' for j in jobs},
        master=sha(folder/'清单.json'),years=years,totals=dict(summary),unlinked_tickers=len(all_missing),reference=info,
        limits='仅确认当前主档映射与逐码缺口。未证明季度有效身份、证券类别及申报日，不合并相关证券。')
    receipt=OUT/'身份核对.json'
    if register:
        save_new(receipt,report)
        commit({j['id']:('PARTIAL',receipt) for j in jobs})
    check(report==read(receipt),'identity confirmation')
    print(receipt,sha(receipt),info,dict(summary),len(all_missing))

if __name__=='__main__':
    with external_output_lock(M/'机构持仓身份.lock'):
        check(sys.argv[1:] in ([],['--register']),'command')
        run('--register' in sys.argv)
