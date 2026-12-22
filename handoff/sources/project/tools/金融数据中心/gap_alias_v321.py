"""Time intersection of same-code validation files with each snapshot. Do not join prices."""
from collections import Counter
from tempfile import TemporaryDirectory
from pathlib import Path
from hashlib import sha256
from datetime import datetime
from time import perf_counter
import json
from gap_prices_v321 import BOARD,SNAP3,TAPE
from third_trial_v321 import LATEST
from verify_gap_prices_v321 import PROOF
from trial_risk_v32 import frame
from trial_v32 import task_check,record,bind,csvfile
from verify_trial_v32 import rows
from center import guard,check,sha,read,write,M,external_output_lock,ROOT
from kibot_reference import LEDGER,BRANCH,MODES

CODE=Path(__file__).resolve()
OUT=BOARD/('两期同码日期-'+sha(CODE)[:12])
REPORT=OUT/'同码日期.json'
MODES3=['raw','split','full']
LONG=['momentum_12_1','gross_profit_assets','equal_weight']
SHORT=['roc10_trend','roc10_reversal']

def scan(pins,td):
    task_check()
    bind(PROOF,'f074f486a438e039ef37a5e778f71f05a665930dac85c3b0e14149fe127735ec',pins)
    bind(LATEST,'f15477c7f017fe1fc41af088abf215c8da4a73153bbcf491ae79cedb92b23732',pins)
    bind(LEDGER,'06ee711db31fe0a994f56f97667ec43d742f1f45dbbcc95875a9566c0ce86f2a',pins)
    bind(SNAP3,'a0274860db1215e1ec6b63c64fe4076ca1280657143c9b04ab21c7bc25742201',pins)
    from close_tape_v321b import REPORT as S
    bind(S,'77093e49cad72f0a48b5b567a82690428fc6d730f8e63aa247a11b5201621920',pins)
    _,_,_,long=frame('long',pins)
    short={r['symbol']:r for r in read(SNAP3)['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    universe=set(long)|set(short)
    reg={}
    for name in SHORT+LONG:
        src=S if name in SHORT else LATEST
        tab=src.parent/(name+'.csv')
        bind(tab,read(src)['files'][tab.name],pins)
        reg[name]={r['代码']:r for r in rows(tab)}
        check(reg[name].keys()==(short if name in SHORT else long).keys(),'pool')
    entries={}
    for i,line in enumerate(LEDGER.open(),1):
        r=json.loads(line)
        if r['symbol'] in universe:entries[r['symbol'],r['adjustment_mode']]=i,r
    hdr='代码 口径 清单行号 文件起点 文件终点 行数 SHA256'.split()
    table=[hdr]
    period={}
    for (t,m),(i,r) in sorted(entries.items()):
        p=BRANCH/'raw/kibot'/m/(t+'.csv')
        check(m in MODES3 and p.resolve().is_relative_to(ROOT) and r['status']=='downloaded' and
           r['monotonic'] and not r['duplicate_dates'] and Path(r['path']).resolve()==p.resolve(),'ledger')
        data=p.read_bytes()
        check(sha256(data).hexdigest()==r['sha256'] and len(data)==r['bytes'],'digest '+t)
        lines=data.splitlines()
        first,last=[datetime.strptime(line.split(b',')[0].decode(),'%m/%d/%Y').date().isoformat() for line in (lines[0],lines[-1])]
        check((first,last,len(lines))==(r['first_date'],r['last_date'],r['rows']) and last<='2026-11-27','dates '+t)
        period[t,m]=(first,last)
        table.append([t,m,i,first,last,len(lines),r['sha256']])
        if len(table)%2000==0:print('verified',len(table)-1,flush=True)
    csvfile(td/'物理件.csv',table)
    heads=['日期','代码','永久ID','供应商首日','供应商末日','原价件','拆股件','综合调整件','时段提示','实际前20席','已评分榜']
    audit=[heads]
    counts={}
    for d,pool,keys in [('2026-11-30',long,LONG),('2026-12-15',short,SHORT)]:
        cnt=Counter()
        for t,x in sorted(pool.items()):
            first=x['vendor_first_price_date']
            end=min(d,x['vendor_last_price_date'])
            check(first and end>=first and all(reg[k][t]['永久ID']==x['security_id'] for k in keys),'dates')
            marks=[]
            for m in MODES3:
                pair=period.get((t,m))
                label='无件' if not pair else '全段早于首日' if pair[1]<first else '晚于末日' if pair[0]>end else '起点在首日前' if pair[0]<first else '日期相交'
                marks.append(label)
                cnt[m+label]+=1
            flag=('无同码件' if '无件' in marks else '三件时段隔离' if marks.count('全段早于首日')==3 else
                '口径间时段冲突' if '全段早于首日' in marks or '晚于末日' in marks else
                '存在更早记录' if '起点在首日前' in marks else '日期相交')
            scored=[k for k in keys if reg[k][t]['名次']]
            lead=[k for k in scored if int(reg[k][t]['名次'])<=20]
            audit.append([d,t,x['security_id'],first,end,*marks,flag,','.join(lead),','.join(scored)])
            cnt[flag]+=1
            cnt['前20 '+flag]+=len(lead)
        counts[d]=dict(cnt)
    csvfile(td/'两期全池.csv',audit)
    csvfile(td/'时段冲突.csv',[heads]+[r for r in audit[1:] if r[8] in ('口径间时段冲突','三件时段隔离')])
    return dict(grade='C',returns_read=False,formal=False,code=sha(CODE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},
        counts=counts,records=len(audit)-1,physical=len(period),union=len(universe),
        scope='仅按代码核验参考文件的起讫日。时间不相交的文件不能用来补现期数据。相交也不等于同一证券。更早的记录未自动使用或删除。')
if __name__=='__main__':
    guard(OUT,4<<30)
    t=perf_counter()
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=BOARD) as tmp:
        td=Path(tmp)
        doc=scan({},td)
        write(td/REPORT.name,doc)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==doc and all(sha(OUT/n)==v for n,v in doc['files'].items()),'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT),doc['counts'],doc['physical'],round(perf_counter()-t,2))
