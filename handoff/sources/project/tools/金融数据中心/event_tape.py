"""Public FINRA trade reporting samples for exchange effective dates. Absence does not disprove trading."""
import argparse,csv,re,time
from collections import Counter
from datetime import date,datetime
from decimal import Decimal
from pathlib import Path
from center import M,O,V,read,check,guard,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from issuer_basis import public
from nasdaq_cross_check import OUT as CROSS,POLICY as BASE
from symbol_effective_check import OUT as CORR
SCRIPT=Path(__file__)
OUT=WORK/'场内代码与场外报送参照'/sha(SCRIPT)[:16]
ROOT=O/'01_原始数据源/其他已授权验证来源'
URL='https://cdn.finra.org/equity/regsho/daily/'
HEAD=['Date','Symbol','ShortVolume','ShortExemptVolume','TotalVolume','Market']
WINDOWS={
'OMCC':('OMCC','20251231 20260102'),'VERO':('VERO','20260206 20260209'),
'MAPS':('MAPS','20260424 20260427'),'STRS':('STRS','20260807 20260810'),
'EMAT':('WTMA','20260105 20260106 20260107'),'YARW':('VYNE','20260727 20260728 20260729'),
'TRBG':('TURGF','20260828 20260831 20260901 20260902 20260903 20260904'),
'CRMTQ':('CRMT','20261130 20261201 20261202 20261203 20261204'),
'ASPCF':('ASPC','20261207 20261208 20261209 20261210 20261211'),
'OMSW':('OMH','20261204 20261207 20261208 20261209'),
'ZYMX':('JBDI','20261204 20261207 20261208 20261209'),
'TRLN':('LAB','20261207 20261208 20261209 20261210'),
'AOMC':('OMEX','20261208 20261209 20261210 20261211')}
POLICY=dict(BASE,目标='核实选定日期监管汇总文件是否出现相关交易代码，区分交易所挂牌、停牌与不同市场的报送记录。',
    范围='2026 年七项日表与原区间不符事件，三次已核实更名，以及 CRMT、ASPC、JBDI。按窗口全查新旧代码，保留日期对照。四次退市另取相应 ORF。',
    业务边界='CNMS 为交易所上市证券向 FINRA TRF 或 ADF 报送的公开交易子集，不代表全成交。FORF 为 OTC 报送。无记录不能证明无交易、停牌、退市或资格。',
    输入='监管公开日文件、日期、报告来源、原始行号、交易所复核及更正候选。',
    判断规则='原始逐日表头、日、明细条数、每市场单代码及数值格式全检。只将总成交为正且按当日准确代码检出列为观察。空集合保留。',
    核验依据='https://www.finra.org/finra-data/browse-catalog/short-sale-volume-data/daily-short-sale-volume-files',
    容差='保留原始小数及字段顺序。不把汇总成交和全市场量比较，不作价格或卖空占比推断。',
    输出='逐日原件、摘要、涉及代码和逐证券观察日，限定用途为补充交叉核对。',
    异常分类='文件不全、代码不唯一、数值异常、同一代码跨市场、未检出。暂停受影响文件。',
    修复方法='核交易场所公告、正式证券身份和历史行情，重查原件。',
    修复边界='不填成交量或价格。发现交易报告不自动认定上市资格。',
    关联影响='Q03、Q04、Q05、Q06、Q09、Q14、Q19、Q21。',
    独立验收='原始文本按日、代码与行号独立反查，检查同日新旧码并存、无报送和异市场对照。',
    失败恢复='默认离线。仅在确认尚未获取且无拒绝或限流后，以明确数量单序列补件。',
    完成条件='全部限定窗口读回，所有空值与无覆盖保留，不代表全市场验收。')
def targets():
    days={day for _,keys in WINDOWS.values() for day in keys.split()}
    otc=set()
    for sym in ('OMCC','VERO','MAPS','STRS','CRMTQ','ASPCF'):otc.update(WINDOWS[sym][1].split())
    return sorted([('CNMS',d) for d in days]+[('FORF',d) for d in otc])
def run(limit):
    guard(OUT,2<<30)
    prior={str(p):sha(p) for p in [CROSS/'2026-01-01.json',CROSS/'2026-11-01.json',CORR/'边界复核.json']}
    check(set(z['symbol'] for z in read(CROSS/'2026-01-01.json')['conflicts'])==set(list(WINDOWS)[:7]),'历史差异')
    conf=dict(version=RULE,snapshot=V,plan=sha(PLAN),script=sha(SCRIPT),policy=POLICY,inputs=prior,scope={k:list(v) for k,v in WINDOWS.items()})
    files={};selected={}
    symbols=set(WINDOWS)|{z[0] for z in WINDOWS.values()}
    for feed,d in targets():
        name=feed+'shvol'+d+'.txt'
        url=URL+name
        path=ROOT/name
        meta=path.with_suffix('.json')
        if not path.exists():
            if not limit:
                print('未取',name,len(files),flush=True)
                return
            check(not meta.exists() and not path.with_suffix('.part').exists(),'原始文件未收尾')
            time.sleep(1.25)
            public(name,url)
            limit-=1
        info=read(meta)
        check(info['url']==url and info['path']==str(path) and sha(path)==info['sha256'],'原件')
        with path.open(encoding='ascii',newline='') as f:rows=list(csv.reader(f,delimiter='|',strict=True))
        check(rows[0]==HEAD and rows[-1]==[str(len(rows)-2)],'头尾')
        seen=set();sample={}
        for n,v in enumerate(rows[1:-1],2):
            day,t,a,b,c,m=v
            check(day==d and t and t not in seen and m and (m=='O')==(feed=='FORF'),'键 '+name+' '+t)
            seen.add(t)
            amounts=[Decimal(k) for k in [a,b,c]]
            check(all(k.is_finite() and k>=0 for k in amounts),'总量')
            if t in symbols:sample[t]=dict(row=n,fields=v,positive=amounts[-1]>0)
        files[name]=dict(**info,proof=sha(meta),feed=feed,date=d,count=len(seen))
        selected[name]=sample
    reports={}
    for t,(old,dates) in WINDOWS.items():
        reports[t]={}
        for d in dates.split():
            reports[t][d]={}
            for k,ref in files.items():
                if ref['date']!=d:continue
                reports[t][d][ref['feed']]={s:selected[k].get(s) for s in sorted({t,old})}
    OUT.mkdir(parents=True,exist_ok=True)
    refs={n:save_new(OUT/n,x) for n,x in [('口径.json',conf),('原件.json',files),('对照.json',reports)]}
    out=OUT/'核对.json'
    print(out,save_new(out,dict(refs=refs,files=len(files),rows=sum(v['count'] for v in files.values()),eligible=False)),len(files))
if __name__=='__main__':
    a=argparse.ArgumentParser()
    a.add_argument('--fetch-limit',type=int,default=0)
    limit=a.parse_args().fetch_limit
    check(limit>=0,'数量')
    with external_output_lock(M/'公开成交参照.lock'):run(limit)
