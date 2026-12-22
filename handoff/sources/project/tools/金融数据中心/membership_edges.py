"""Resolve where snapshot edges diverge from the price history without extending the security lifetime."""
from collections import Counter,defaultdict
from bisect import bisect_right
import csv
import gzip
import io
from pathlib import Path
import zipfile
from center import V,M,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import acquisition,save_new
from normalize import connect
from quote_check import checked_manifest
from version_delta import OLD,OUT as DELTA
from membership_replay import BASE
from membership_check import OUT as CHECKS

SCRIPT=Path(__file__)
OUT=WORK/'指数成分日期边界'/sha(SCRIPT)[:16]
CAL=Path('因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').resolve()
RULES={
'目标':'定位主档缺失和末次行情早于季度名册的全部异常。',
'范围':'全体缺股票主档的成员和全部越过价格期的季度成分，保留无该例外记录的分母。',
'业务边界':'被指数纳入不代表当日可交易。参考日历为 XNYS 别名，只能用于排查。',
'输入':'全部成分、主档和公司行动、旧 ZIP、实际股票价格日期、交易日参考表及来源。',
'输出':'逐键旧档关联、末报价、退市、收购、下一移除与在间的参考开市日。',
'判断规则':'现行供应商标识精确对照。缺股票档不按名称替换。以原行情日期和历史日历分别观察。',
'核验依据':'原始 ZIP 回读，独立聚合股票实际日期，区别同源观察与独立确认。',
'容差':'标识与日期零偏差。遇非交易日不挪动成分更改日期。',
'异常分类':'全部旧表亦缺、当期主档未收录、末报价后无开市日、存在开市日、收购与移除日期间隔。',
'修复方法':'按原公告和交易所状态补证上市、停牌、退市和结算。保留全部原始值。',
'修复边界':'不补价格，不构造交易，不把停牌期间等同可卖出或零收益。',
'关联影响':'Q03、Q04、Q05、Q18、Q19 及涉及成分和未来收益的用途。',
'独立验收':'重读历史 ZIP 原件、当前行情日期与标准化事件，逐行保留核实依据和证据局限。',
'失败恢复':'先验输入再重放，完成后校验不可变回执。历史资料缺失时保留未知。',
'完成条件':'全部异常具备关联证据或缺证说明，仅作诊断。',
'持续维护':'主档、旧版来源、日历、公司行动和申报变化后独立重查。'}

def run():
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    proof=acquisition()['tables']
    source=CHECKS/'成分独立核验.json'
    checks=read(source)
    paper=BASE/'区间回放.json'
    check(checks['source']==sha(paper) and checks['plan']==sha(PLAN),'checks')
    provenance=CAL.with_name('calendar_provenance.json')
    meta=read(provenance)
    check(meta['sha256']==sha(CAL) and meta['resolved_calendar']=='XNYS','reference')
    with gzip.open(CAL,'rt') as f:
        days=[r['session_date'] for r in csv.DictReader(f)]
    check(len(days)==meta['rows']==len(set(days)) and days==sorted(days),'reference dates')
    data={k:checked_manifest(k,proof) for k in ('stocks','actions','tickers')}
    binding=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,rules=RULES,
            inputs=data,calendar=sha(provenance),metadata=meta,source=sha(source),archives=sha(OLD)))
    with connect() as db:
        for t,files in data.items():
            db.read_parquet(list(files),hive_partitioning=False).create_view(t)
        for k,h in read(paper)['files'].items():
            check(sha(BASE/k)==h,'source drift')
            db.read_parquet(str(BASE/k),hive_partitioning=False).create_view(Path(k).stem)
        no_stock=set(checks['review']['missing_stocks'])
        dates=db.sql("""select id,ticker,date,lastpricedate from labels where id_state='OUTSIDE_PRICE_SPAN'
              and action in ('historical','current') order by id""").fetchall()
        symbols={t for _,t,_,_ in dates}
        check(len(dates)==len(checks['review']['outside']) and not (symbols&no_stock),'sample')
        db.execute("""create temp table chosen as select distinct ticker from labels where id_state='NO_STOCK_ID'
           or (id_state='OUTSIDE_PRICE_SPAN' and action in ('historical','current'))""")
        actual=dict(db.sql('select ticker,max(date) from stocks semi join chosen using(ticker) group by ticker').fetchall())
        membership={t:[a,b] for t,a,b in db.sql("""select ticker,min(date),max(date) from labels
                   where id_state='NO_STOCK_ID' group by ticker""").fetchall()}
        check(set(membership)==no_stock,'scope')
        current=defaultdict(list)
        for t,domain,perm in db.sql('select ticker,"table",permaticker from tickers semi join chosen using(ticker) order by 1,2').fetchall():
            current[t].append([domain,perm])
        past={}
        for k,ref in read(OLD).items():
            path=Path(k)
            if path.stem not in ('tickers','actions','sp500'):
                continue
            previous=DELTA/path.stem/'历史对账.json'
            check(sha(path)==ref['sha256'] and read(previous)['pairs'][k]==sha(previous.parent/ref['sha256']/'版本差异.json'),'legacy fingerprint')
            hits=defaultdict(list)
            with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as f:
                for r in csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True):
                    t=r['ticker']
                    if t not in no_stock|symbols:
                        continue
                    if path.stem=='tickers':
                        hits[t].append([r['table'],r['permaticker']])
                    elif r['action'] in ('delisted','acquisitionby','removed','added','tickerchangefrom'):
                        hits[t].append([r['date'],r['action'],r['contraticker']])
            past[k]=dict(archive=sha(path),evidence=sha(previous),hits=dict(hits))
        missing={t:dict(span=membership[t],current=current[t],last_price=actual.get(t),
            old_master_hits=sum(any(row[0]=='stocks' for row in v['hits'].get(t,[]))
                 for path,v in past.items() if Path(path).stem=='tickers')) for t in sorted(no_stock)}
        cases=[]
        for i,t,d,px in dates:
            check(days[0]<=px<d<=days[-1] and actual[t]==px,'outside price data')
            events=db.execute("""select date,action,contraticker from actions where ticker=? and
                   action in ('acquisitionby','delisted','tickerchangeto','tickerchangefrom') and date>=? order by 1,2,3""",[t,px]).fetchall()
            exit_day=db.execute("""select min(date) from transitions where ticker=? and action='removed' and date>?""",[t,d]).fetchall()[0][0]
            cases.append(dict(id=i,ticker=t,last=px,snapshot=d,removed=exit_day,
                sessions_to_snapshot=days[bisect_right(days,px):bisect_right(days,d)],events=[list(v) for v in events],
                acquisition=any(v[:2]==(px,'acquisitionby') for v in events),delisted=any(v[:2]==(px,'delisted') for v in events)))
        stats=dict(unmapped=len(missing),unmapped_older=sum(v['old_master_hits']==0 for v in missing.values()),
            before_first_snapshot=sum(v['span'][1]<min(checks['review']['windows']) for v in missing.values()),
            with_prices=sum(v['last_price'] is not None for v in missing.values()),outside=len(cases),
            last_price_is_delisting_and_acquisition=sum(x['delisted'] and x['acquisition'] for x in cases),
            no_sessions=sum(not x['sessions_to_snapshot'] for x in cases),reference_sessions=sum(len(x['sessions_to_snapshot']) for x in cases))
        check(sha(SCRIPT)==read(OUT/'范围.json')['program'],'rule')
        print(save_new(OUT/'成分日期边界.json',dict(binding=binding,legacy=past,unknown=missing,records=cases,stats=stats,
            applied=0,eligible=False,limits='同源退市和收购以及参考日历不证明可交易时点、结算对价或缺失原因。')),stats)

if __name__=='__main__':
    with external_output_lock(M/'指数成分日期边界.lock'):
        run()
