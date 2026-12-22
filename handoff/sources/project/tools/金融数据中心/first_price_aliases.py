"""Inspect first-price dates under historical symbols, outside the claimed interval as well as on its first day."""
from collections import Counter,defaultdict
from decimal import Decimal
from pathlib import Path
from center import guard,check,sha,read,M,V,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from security_timeline import FILES
from daily_tape_identity import HASH
from first_price_tape import OUT as TAPE,POLICY as BASE
from first_price_review import PLAN_ID
from nasdaq_status import OUT as NS
from nasdaq_status_check import OUT as NQ
from listing_opening import external
from kibot_reference import LEDGER

SCRIPT=Path(__file__)
OUT=WORK/'首价边界代码与报价'/sha(SCRIPT)[:16]
REPORT=OUT/'代码对照.json'
POLICY=dict(BASE,目标='在每条共同缺价的观察日和有报价的次日核查历史代码，逐项核对独立行情和交易所新增、停牌记录。',
  判断规则='先按供应商永久编号找次日生效的历史候选代码。前一日不在区间内时，仅以该代码检索证据。逐个列出前日已存在的其他主体及并列区间。原代码与新代码均留作反例。',
  业务边界='下一日代码不倒推前一日生效。第三方同代码价格未必属于同一类股票，必须核独立身份、日期、市场及单位。无成交量不得充当成交证据。',
  输入='冻结 1672 个证券日期，原始历史区间，已授权三套 Kibot 行情、2024 和 2025 年交易所状态原文件。三种口径同源。',
  输出='完整代码覆盖表、同日其他主体、三种行情原行号与独立状态日表、首日之前的历史证据线索。按历史代码和只用最新代码分别统计。',
  独立验收='以原始行情 CSV 逐行反查。监管文件另作精确匹配，覆盖不足维持原状态，交易所预告和实际新增分开。')
def scope():
    tasks=TAPE/'计划.json'
    index=FILES/'区间.json'
    check(sha(tasks)==PLAN_ID and sha(index)==HASH and read(tasks)['plan']==sha(PLAN),'分母')
    refs=read(index)['files']
    for name in ('periods.parquet','master.parquet'):
        check(sha(FILES/name)==refs[name],'区间')
    base=read(tasks)['boundary']
    with connect() as db:
        q=db.execute
        db.read_parquet(str(FILES/'periods.parquet')).create_view('p')
        q('create temp table keys(id int primary key,old_code varchar,new_code varchar,d varchar,firstday varchar)')
        db.executemany('insert into keys values (?,?,?,?,?)',[v[:5] for v in base])
        rows=q("""select id,old_code,new_code,d,firstday,symbol_hint,exchange_hint,last_venue,issue,valid_from,valid_to
            from keys join p on security_id='SHARADAR:'||id and firstday>=valid_from and firstday<valid_to
            order by d,id""").fetchall()
        check(len(rows)==len({r[0] for r in rows})==len(base)==1672 and all(v[5] and v[4]==v[9] and not v[8] for v in rows),'候选日期')
        q("""create temp view mapping as select id,d,firstday,symbol_hint t from keys join p
             on security_id='SHARADAR:'||id and firstday>=valid_from and firstday<valid_to""")
        others=defaultdict(list)
        for sid,day,code,issuer,from_date,to_date in q("""select id,day,t,security_id,valid_from,valid_to
              from (select id,d as day,t from mapping union all select id,firstday,t from mapping) b
              join p on p.symbol_hint=b.t and day>=valid_from and day<valid_to order by id,day,security_id""").fetchall():
            others[sid,day].append([issuer,from_date,to_date])
    return [dict(id=n,old=a,current=b,day=d,first=e,symbol=s,venue=venue,last=last,
                 prior_intervals=others[n,d],active_intervals=others[n,e])
            for n,a,b,d,e,s,venue,last,*_ in rows]

def listings():
    rows=defaultdict(list);sources={}
    for y in ('2024','2025'):
        page=NS/(y+'-01-01.json')
        verify=NQ/page.name
        evidence=read(verify)
        res=read(page)
        check(evidence['window']==sha(page) and evidence['plan']==sha(PLAN) and evidence['rows']==len(res['records'])
            and evidence['script']==sha(SCRIPT.with_name('nasdaq_status_check.py')) and
            all(sha(Path(k['file']))==k['sha256'] for k in res['pages']),'交易所日表')
        for r in res['records']:rows[r[2],r[3]].append(r)
        sources[y]=sha(verify)
    return rows,sources

def run():
    guard(OUT,4<<30)
    data=scope()
    official,refs=listings()
    wanted=defaultdict(set)
    for r in data:
        for code in (r['old'],r['current'],r['symbol']):
            wanted[code].update([r['day'],r['first']])
    OUT.mkdir(exist_ok=True,parents=True)
    config=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,source=PLAN_ID,
        index=HASH,ledger=sha(LEDGER),nasdaq=refs,helper=sha(SCRIPT.with_name('listing_opening.py')))
    binding=save_new(OUT/'来源.json',config)
    cache=OUT/'独立报价位置.json'
    if not cache.exists():
        save_new(cache,dict(binding=binding,quotes=external(wanted)))
    quotes=read(cache)['quotes']
    check(read(cache)['binding']==binding and set(quotes)=={'raw','split','full'} and
          all(sha(Path(x['path']))==x['digest'] for table in quotes.values() for x in table.values()),'行情绑定')
    totals=Counter()
    for r in data:
        totals['names']+=1
        totals['renamed']+=r['symbol']!=r['current']
        totals['prior_other']+=bool(r['prior_intervals'])
        totals['multiple_first']+=len(r['active_intervals'])>1
        for k in ('day','first'):
            d=r[k]
            detail={}
            for code in sorted({r['old'],r['current'],r['symbol']}):
                matches={mode:('NO_ARCHIVE' if code not in t else 'NO_DAY' if d not in t[code]['values'] else
                    'INVALID' if t[code]['values'][d][2]&7 else 'NO_VOLUME' if Decimal(t[code]['values'][d][1][4])==0 else 'POSITIVE')
                      for mode,t in quotes.items()}
                detail[code]=dict(kibot=matches,nasdaq=official[d,code] if d>='2024' else None)
            r[k+'_evidence']=detail
            for role in ('symbol','current'):
                x=detail[r[role]]
                tag=k+'_'+role+'_'
                totals[tag+x['kibot']['raw']]+=1
                totals[tag+'actual_addition']+=any(v[5]=='Security Additions' for v in x['nasdaq'] or [])
    check(sha(SCRIPT)==config['program'],'版本')
    h=save_new(REPORT,dict(binding=binding,quotes=sha(cache),data=data,counts=dict(totals),eligible=False,corrected=0))
    print(REPORT,h,dict(totals),flush=True)
if __name__=='__main__':
    with external_output_lock(M/'首价代码历史.lock'):
        run()
