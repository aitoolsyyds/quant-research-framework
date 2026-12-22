"""07T fiscal evidence. Derivations are separate from direct annual gross profit."""
from collections import Counter
from datetime import date
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import json

from center import M,sha,check,read,write,guard,external_output_lock
from normalize import connect
from trial_v32 import TARGET,FISCAL,bind,task_check,record,csvfile,clock
from trial_risk_v32 import frame
from verify_trial_v32 import rows

SALES=('Revenue','RevenueFromContractWithCustomerExcludingAssessedTax',
       'RevenueFromContractWithCustomerIncludingAssessedTax','Revenues','SalesRevenueNet')
COST=('CostOfGoodsAndServicesSold','CostOfGoodsSold','CostOfRevenue','CostOfSales')
HOLD='年报直接金额未对齐'
MATCH='收入与成本分别匹配，推导毛利一致'
SCRIPT=Path(__file__).resolve()


def matches(facts,names,row):
    found=set()
    for key in names:
        for fact in facts.get(key,{}).get('units',{}).get('USD',[]):
            if (fact['accn']!=row['accession'] or fact['form']!='10-K' or fact['filed']!=row['file_day']
                    or fact['end']!=row['reportperiod'] or not fact.get('start') or
                    str(fact.get('fy'))!=row['fiscalperiod'][:4] or fact.get('fp')!='FY'):
                continue
            span=(date.fromisoformat(fact['end'])-date.fromisoformat(fact['start'])).days+1
            if 350<=span<=380:
                found.add((fact['start'],D(fact['val']),key))
    return sorted(found)


def classify(row,sales,cost,first):
    if row['asset_status']!='EQUAL':
        return '资产缺原件或金额不一致'
    if row['gp_status']!='NO_DIRECT_CONCEPT':
        return '直接毛利存在差异，不用推导覆盖'
    if first and first>row['reportperiod']:
        return '报告期早于证券行情起点'
    if D(row['assets'])<=0:
        return '总资产非正'
    if not row['cor'] or not row['revenue']:
        return '原始收入或成本留空'
    if D(row['cor'])<=0:
        return '成本为零或负值，单独核实'
    if not sales or not cost:
        return '未找到对应收入和成本' if not sales and not cost else '缺少对应收入' if not sales else '缺少对应成本'
    if len({x[:2] for x in sales})!=1 or len({x[:2] for x in cost})!=1:
        return '多组金额或期间'
    if sales[0][0]!=cost[0][0]:
        return '起始日期不同'
    revenue,expense=sales[0][1],cost[0][1]
    if revenue!=D(row['revenue']) or expense!=D(row['cor']):
        return '收入或成本不一致'
    if revenue-expense!=D(row['gp']):
        return '推导毛利不同'
    return MATCH


def prepare(pins):
    folder,doc,files,pool=frame('long',pins)
    bind(FISCAL,'a2f19f27549b89a747106aaf8e1649544b4619686aca2a2905eb5b3e8adb2565',pins)
    receipt=read(FISCAL)
    check(not receipt['formal'] and not receipt['returns_read'],'evidence')
    source,=[Path(k) for k in receipt['pins'] if k.endswith('/companyfacts.zip')]
    meta=source.with_suffix('.zip.meta.json')
    for f in (meta,source):
        bind(f,receipt['pins'][str(f)],pins)
    received=read(meta)['downloaded_at_utc']
    check(clock(received)<=clock(doc['cutoff']) and read(meta)['sha256']==pins[str(source)],'archive')
    name='十一月末SEC金额对照.parquet'
    path=bind(FISCAL.parent/name,receipt['files'][name],pins)
    raw=files['fundamentals.parquet']
    bind(raw,doc['pins'][str(raw)],pins)
    with connect() as db:
        result=db.execute("""select a.*,f.revenue,f.cor from read_parquet(?) a join read_parquet(?) f
            on a.ticker=f.ticker and a.reportperiod=f.reportperiod and a.dimension=f.dimension
            and a.fiscalperiod=f.fiscalperiod and a.file_day=f.date and a.lastupdated=f.lastupdated
            and f.gp=a.gp and f.assets=a.assets where a.dimension='ARY' and a.slot=1 and a.expected='10-K'
            and a.id_state='CIK_MATCH' and a.currency='USD' order by a.cik,a.sid""",[path,str(raw)])
        cols=[x[0] for x in result.description]
        facts=[dict(zip(cols,r)) for r in result.fetchall()]
    ref={r['sid']:r for r in facts}
    check(len(facts)==len(ref)==2137 and all(clock(r['accepted'])<=clock(received)==r['facts_received']
             and not r['qualified'] for r in facts),'fiscal identity')
    return folder,pool,source,ref


def run():
    task_check()
    pins={}
    folder,pool,source,ref=prepare(pins)
    income=rows(folder/'gross_profit_assets.csv')
    momentum={r['永久ID'] for r in rows(folder/'momentum_12_1.csv') if r['名次']}
    result=[['永久ID','代码','原名次','原榜状态','动量有值','年报补证','CIK','申报编号','申报日','截止期间','币种',
             '供应商收入','供应商成本','供应商毛利','供应商资产','原报毛利状态','原报资产状态','SEC收入候选','SEC成本候选','核对用推导毛利']]
    status=Counter()
    eligible=Counter()
    def fmt(found):
        return ';'.join('|'.join([k,d,str(v)]) for d,v,k in found)
    with ZipFile(source) as z:
        for r in sorted(income,key=lambda item:item['永久ID']):
            sid,t=r['永久ID'],r['代码']
            check(pool[t]['security_id']==sid,'pool')
            gap=r['入榜依据或未评分原因'] if not r['名次'] else '原榜直接核对'
            row=ref.get(sid)
            key=gap
            sales=cost=[]
            if gap==HOLD:
                check(row and row['ticker']==t,'missing issuer')
                issuer=json.loads(z.read(f"CIK{int(row['cik']):010}.json"),parse_float=D)
                check(int(issuer['cik'])==row['cik'],'cik')
                facts=issuer['facts'].get('us-gaap',{})
                sales=matches(facts,SALES,row)
                cost=matches(facts,COST,row)
                key=classify(row,sales,cost,pool[t]['vendor_first_price_date'])
                if key==MATCH:
                    check(not matches(facts,('GrossProfit',),row),'unexpected direct tag')
            status[key]+=1
            if sid in momentum:
                eligible[key]+=1
            values=[row[k] if row else '' for k in ('cik','accession','file_day','reportperiod','currency',
                                                     'revenue','cor','gp','assets','gp_status','asset_status')]
            result.append([sid,t,r['名次'],gap,int(sid in momentum),key,*values,fmt(sales),fmt(cost),
                           str(sales[0][1]-cost[0][1]) if key==MATCH else ''])
    check(len(result)==len(pool)+1 and status['原榜直接核对']==749 and eligible['原榜直接核对']==668,'original')
    code=sha(SCRIPT)
    dest=TARGET/('年报补证-'+code[:12])
    guard(dest)
    with TemporaryDirectory(dir=TARGET) as scratch:
        p=Path(scratch)/'annual'
        p.mkdir()
        name='逐股年报核对.csv'
        csvfile(p/name,result)
        check(len(rows(p/name))==len(pool),'csv')
        report=dict(grade='C',formal=False,returns_read=False,code=code,inputs=pins,files={name:sha(p/name)},
            counts=status,momentum_subset=eligible,added_to_board=0,policy=dict(revenue=SALES,cost=COST),
            scope='固定原榜。仅查年报直接金额未对齐的记录。收入与成本须来自同一份10-K、相同财年及期间、同币种，分别与原始字段一致且差额等于供应商毛利。零成本、直接冲突、多值、不可比不填补。派生候选未替代年报直接值，未验四季或正式用途。')
        write(p/'年报补证.json',report)
        if not dest.exists():
            p.rename(dest)
        proof=dest/'年报补证.json'
        check(json.loads(json.dumps(report))==read(proof)
              and sha(dest/name)==report['files'][name],'readback')
        record('03',proof)
        print(dest,sha(proof),status,eligible[MATCH])


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()

