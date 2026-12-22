"""Measure false zeroes at fixed scales and replay saved date-matched volume deltas."""
from decimal import Decimal, localcontext
from pathlib import Path
from center import M, guard, read, sha, check, external_output_lock
from governance import WORK, PLAN, RULE
from evidence import acquisition, save_new
from quote_check import checked_manifest
from normalize import connect
from key_clock_price_check import OUT as VERIFY, zero_status_gate
from metrics_dates import OUT as METRICS

SCRIPT = Path(__file__)
OUT = WORK/'成交量精度影响复查'/sha(SCRIPT)[:16]/VERIFY.parent.name
REPORT = OUT/'零值与差额.json'

def check_volumes(db, table, expected):
    expr = zero_status_gate(db)
    rows = db.execute(f"""with raw as (
       select ticker,volume,{expr} status from {table})
       select count(*),countif(status=2),countif(status=3),
       countif(status=1 and volume::decimal(34,8)=0),
       countif(status=1 and volume::decimal(35,12)=0),
       countif(status=1 and volume::decimal(38,19)=0),
       count(distinct ticker) filter(status=1 and volume::decimal(34,8)=0),
       countif(status=2 and volume::decimal(38,19)<>0)
       from raw""").fetchall()[0]
    check(rows[0]==expected and rows[-1]==0,'范围或零值 '+table)
    tiny = db.execute(f"""select volume,count(*) from {table}
            where volume::decimal(34,8)=0 group by volume""").fetchall()
    check(sum(n for v,n in tiny if Decimal(v).is_zero())==rows[1] and
          sum(n for v,n in tiny if not Decimal(v).is_zero())==rows[3],'十进制独立比较 '+table)
    return dict(zip(['rows','true_zero','missing','rounded_zero_8','rounded_zero_12',
                     'rounded_zero_19','tickers_8','missed_zero_19'],rows))

def replay(db, source, expected):
    db.read_parquet(str(source),hive_partitioning=False).create_view('saved')
    db.execute("""create temp table joined as with q as (
       select ticker,date,volume from stocks semi join metrics using(ticker,date)
       union all select ticker,date,volume from funds semi join metrics using(ticker,date))
       select m.ticker,m.date,m.volume,q.volume as quote_volume
       from metrics m left join q using(ticker,date)""")
    for a,b in [('joined','saved'),('saved','joined')]:
        cols={'joined':'ticker,date,volume,quote_volume','saved':'ticker,metric_date,volume,quote_volume'}
        check(not db.execute(f'select {cols[a]} from {a} except all select {cols[b]} from {b} limit 1').fetchall(),'日期与原数')
    data=db.execute('select volume,quote_volume,volume_delta from saved').fetchall()
    check(len(data)==expected,'统计表覆盖')
    aligned=changed=0
    with localcontext() as ctx:
        ctx.prec=80
        for value,quote,delta in data:
            if quote is None:
                check(delta is None,'缺价不能有差额')
                continue
            aligned+=1
            changed+=int(Decimal(value)-Decimal(quote)!=delta)
    return dict(rows=len(data),aligned=aligned,missing=len(data)-aligned,delta_mismatches=changed)

def run():
    guard(OUT,4<<30)
    cfg=read(VERIFY/'范围.json')
    anchor=VERIFY/'原件对照.json'
    check(sha(anchor)=='74b94c38eafb558a4d8004554db3bcc6fc530b8b9cfea2a8cece53ecdab96b24'
          and sha(VERIFY/'范围.json')==read(anchor)['binding'] and cfg['plan']==sha(PLAN)
          and sha(Path(cfg['price']))==cfg['price_hash'],'观察日版本')
    source=METRICS/'明细/同日核对.parquet'
    audit=source.parent/'统计末日核对.json'
    check(sha(source)==read(audit)['file'] and read(audit)['rule']==sha(METRICS/'规则.json'),'同日统计')
    tables=acquisition()['tables']
    totals={}
    with connect() as db:
        db.read_parquet(cfg['price'],hive_partitioning=False).create_view('legacy')
        for t in ('stocks','funds','metrics'):
            paths=checked_manifest(t,tables)
            db.read_parquet(list(paths),hive_partitioning=False).create_view(t)
        for t in ('legacy','stocks','funds'):
            totals[t]=check_volumes(db,t,45635360 if t=='legacy' else tables[t]['rows'])
            print(t,totals[t],flush=True)
        metric=replay(db,source,tables['metrics']['rows'])
    check(metric['aligned']==read(audit)['counts']['same_date'],'同日分母')
    OUT.mkdir(exist_ok=True,parents=True)
    result=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,anchor=sha(anchor),
                metrics=sha(audit),manifests={t:tables[t]['manifest'] for t in ('stocks','funds','metrics')},
                scope='比较不同精度下是否误判零量，逐笔复查同日成交量差额。只涉及本版零值与差额，不证明行情来源正确。',
                totals=totals,replay=metric,eligible=False,changed=0)
    print(REPORT,save_new(REPORT,result),metric,flush=True)
    check(not any(v['rounded_zero_19'] for v in totals.values()) and not metric['delta_mismatches'],'既有字段或统计结果须追查')

if __name__=='__main__':
    with external_output_lock(M/'成交量精度复查.lock'):
        run()
