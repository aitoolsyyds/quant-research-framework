"""Trace latest-statistic dates, matching price/volume and contradictory historical evidence."""
from collections import Counter,defaultdict
import csv
from decimal import Decimal
import io
from pathlib import Path
import sys
import tempfile
import zipfile
from center import M,V,check,guard,read,sha,external_output_lock
from governance import WORK,PLAN,RULE,QUEUE,SNAP
from session_coverage import OUT as CAL,context
from session_replay import OUT as INDEPENDENT,raw
from version_delta import OUT as DELTA,OLD
from evidence import save_new,acquisition,commit
from quote_check import checked_manifest
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'价格统计末日复核'/sha(SCRIPT)[:16]
POLICY={
'目标':'核查每个统计观察日是否有对应末报价，以及成交量和价格能否按原文本一致换算。',
'范围':'全部 D014 行，D003、D004 同键报价、旧版统计与主档、公司行动和参考行情。同日字段只核价格和成交量。',
'业务边界':'日期后移可能涉及退市、场外交易或代码沿革。当前代码不等同于历史标识。仅追查差异。',
'输入':'供应商两版统计 ZIP、冻结完整行情分区、主档、行动、参考报价、逐日原件复核和字段定义。',
'输出':'逐记录原始行号、日期偏差、价格成交量原始十进制及差额、旧版指向、退市及其他主体线索。',
'判断规则':'先找同键同日，再核末次报价。精确一致与不同分列，不按观察差值设容差。无价格不取前一日。',
'核验依据':'原始 ZIP 逐列核对、标准化行情、主档及独立日期回读、历史包。所有字段来源独立性另验。',
'容差':'精确十进制，不先取整。差额保留原始精度。单位及四舍五入依据未确认前不修正。',
'异常分类':'无行情、统计日更晚、不是末价日、有同日但价格或成交量不同、可比相等、不可比逐项保留。',
'修复方法':'按原交易场所、公司行动、标识历史和来源版本核实，再查精度处理。以原始文件复算受影响窗口。',
'修复边界':'不按最大差设定通过线。不用当前代码把已经退市的证券转接到其他公司。',
'关联影响':'Q03、Q05、Q15、Q19、Q21。缺来源不得用于历史研究。',
'独立验收':'Python 从 ZIP 逐行取原数，与 SQL 百分百重算金额、成交量差异。独立日期位图核所有观察日。',
'失败恢复':'临时分区原子写入，核对所有摘要后再复用。历史差异保留不覆盖。',
'完成条件':'只登记本期所做日期、价格和成交量的部分复核。历史身份、原始口径和其他派生项必须另验。',
'持续维护':'供应商历史或公司行动修改后重查受影响的证券，包括已经消失的原始键。'}

def archive(path):
    out={}
    with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as f:
        records=csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
        for i,r in enumerate(records,1):
            k=r['ticker']
            check(k not in out,'duplicate metric')
            out[k]=(i,r)
    return out

def build(db,cfg,folder,proof,legacy):
    for k in ('stocks','funds','metrics','tickers','descriptions'):
        db.read_parquet(list(cfg['inputs'][k]),hive_partitioning=False).create_view(k)
    db.read_parquet(str(CAL/'latest/metrics.parquet'),hive_partitioning=False).create_view('dates')
    db.read_parquet(cfg['kibot'],hive_partitioning=False).create_view('kibot')
    db.read_parquet(list(checked_manifest('actions',proof)),hive_partitioning=False).create_view('actions')
    db.execute("""create temp table comparison as with q as (
       select ticker,date,close,closeunadj,volume from stocks semi join metrics using(ticker,date)
       union all select ticker,date,close,closeunadj,volume from funds semi join metrics using(ticker,date)),
       m as (select d.*,s.price,s.volume from dates d join metrics s on d.ticker=s.ticker and d.metric_date=s.date),
       events as (select a.ticker,countif(action='delisted' and a.date=m.last_date)>0 as exit_observed,
           countif(action='bankruptcyliquidation' and a.date=m.last_date)>0 as liquidation,
           countif(action='tickerchangefrom' and a.date>=m.last_date) recodes
           from actions a join m using(ticker) group by 1),
       aliases as (select m.ticker,list(distinct a.ticker order by a.ticker) names
           from actions a join m on a.contraticker=m.ticker and a.action='tickerchangefrom' group by 1)
       select m.*,q.close,q.closeunadj,q.volume as quote_volume,
          m.price::decimal(35,12)-q.close::decimal(35,12) price_delta,
          m.volume::decimal(35,12)-q.volume::decimal(35,12) volume_delta,
          t.permaticker,t.lastpricedate,t.isdelisted,coalesce(e.exit_observed,false) as exit_observed,
          coalesce(e.liquidation,false) liquidation,e.recodes,n.names,k.date is not null as reference_symbol_day,
          m.metric_date>m.last_date as later, 'D' as quality
       from m left join q on m.ticker=q.ticker and m.metric_date=q.date
        left join tickers t on m.dataset=t."table" and t.ticker=m.ticker
        left join events e on e.ticker=m.ticker left join aliases n on n.ticker=m.ticker
        left join kibot k on m.ticker=k.ticker and m.metric_date=k.date""")
    file=folder/'同日核对.parquet'
    db.execute('copy comparison to ? (format parquet,compression zstd)',[str(file)])
    db.read_parquet(str(file),hive_partitioning=False).create_view('saved')
    check(not db.sql('select * from comparison except all select * from saved limit 1').fetchall() and
        not db.sql('select * from saved except all select * from comparison limit 1').fetchall(),'roundtrip')
    originals=archive(raw('metrics',proof))
    old=archive(legacy)
    counts=Counter()
    high=Decimal(0)
    size=Decimal(0)
    cases=[]
    for t,d,px,qty,close,cvol,a,b,status,exit_event,bankrupt,late,ref,hi,last in db.sql("""select ticker,metric_date,price,volume,
          close,quote_volume,price_delta,volume_delta,diagnosis,exit_observed,liquidation,later,reference_symbol_day,
          lastpricedate,last_date from saved order by ticker""").fetchall():
        i,r=originals.pop(t)
        check((r['date'],r['price'],r['volume'])==(d,px,qty),'raw value')
        counts['all']+=1
        if status=='DATE_ALIGNED':
            check(a==Decimal(px)-Decimal(close) and b==Decimal(qty)-Decimal(cvol),'exact difference')
            high=max(abs(a),high)
            size=max(abs(b),size)
            counts['same_date']+=1
            counts['both_exact']+=int(not a and not b)
            counts['price_diff']+=int(bool(a))
            counts['volume_diff']+=int(bool(b))
            continue
        check(a is None and b is None,'not-last with matching quote needs additional review')
        old_i,before=old.get(t,(None,{}))
        tag='NO_QUOTE' if not last else 'DELIST_ON_LAST_QUOTE' if exit_event else 'ENDPOINT_WITHOUT_QUOTE' if hi==d else 'OTHER'
        counts[tag]+=1
        counts['same_day_in_older_metrics']+=int(before.get('date')==d)
        counts['liquidation']+=int(bankrupt)
        counts['later']+=int(bool(late))
        counts['reference_hint']+=int(ref)
        cases.append(dict(ticker=t,raw_row=i,old_row=old_i,old_date=before.get('date'),date=d,last=last,lead=tag))
    check(not originals and counts['all']==proof['metrics']['rows'] and counts['same_date']+len(cases)==counts['all'],'scope')
    return dict(counts=dict(counts),cases=cases,high_price_delta=str(high),high_volume_delta=str(size),file=sha(file))

def run(register):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=context()
    proof=acquisition()['tables']
    cal=CAL/'日历诊断.json'
    ind=INDEPENDENT/'原始日期位图复核.json'
    check(read(ind)['source']==sha(cal) and read(cal)['rule']==sha(CAL/'规则.json') and cfg==read(CAL/'规则.json')
       and read(cal)['parts']['latest']==sha(CAL/'latest/回读.json') and
       sha(CAL/'latest/metrics.parquet')==read(CAL/'latest/回读.json')['files']['metrics.parquet'],'session reference')
    key,=[k for k in read(OLD) if k.endswith('/metrics.zip')]
    old=Path(key)
    h=sha(old)
    check(h==read(OLD)[key]['sha256'] and read(DELTA/'metrics/历史对账.json')['pairs'][key]==sha(DELTA/'metrics'/h/'版本差异.json'),'prior snapshot')
    with QUEUE.open(encoding='utf-8-sig') as f:
        job,=[r for r in csv.DictReader(f) if r['dataset']=='metrics' and r['parent']=='Q15']
    check({job['input']:job['expected_sha256']}==cfg['inputs']['metrics'],'Q15')
    rule=save_new(OUT/'规则.json',dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,
          replay=sha(ind),session=sha(cal),old=h,source=proof['metrics'],actions=checked_manifest('actions',proof)))
    dest=OUT/'明细'
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            result=build(db,cfg,Path(tmp),proof,old)
            check(sha(SCRIPT)==read(OUT/'规则.json')['program'],'script')
            save_new(Path(tmp)/'统计末日核对.json',dict(version=RULE,snapshot=V,plan=sha(PLAN),rule=rule,states={job['id']:'PARTIAL'},
                eligible=False,corrections=0,**result))
            Path(tmp).rename(dest)
    final=dest/'统计末日核对.json'
    doc=read(final)
    check(doc['rule']==rule and sha(dest/'同日核对.parquet')==doc['file'],'readback')
    print(sha(final),doc['counts'],doc['high_price_delta'],doc['high_volume_delta'])
    if register:
        commit({job['id']:('PARTIAL',final)})

if __name__=='__main__':
    with external_output_lock(M/'价格统计末日核对.lock'):
        check(sys.argv[1:] in ([],['--register']),'mode')
        run('--register' in sys.argv)
