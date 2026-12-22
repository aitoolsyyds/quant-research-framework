"""Recover frozen zero-volume day lists one calendar year at a time. Offline by default."""
from history_tape_join_v321 import OUT as BASE,REPORT as SOURCE,FIN,read_day
from verify_history_tape_join_v321 import PROOF
from event_history import tape
from collections import defaultdict,Counter
from center import M,guard,read,write,sha,external_output_lock,check
from trial_v32 import record,task_check,csvfile
from verify_trial_v32 import rows
from pathlib import Path
from tempfile import TemporaryDirectory
import argparse
from decimal import Decimal
from time import perf_counter
CODE=Path(__file__).resolve()
YEARS={2015:161,2016:175,2017:199,2018:118,2019:63,2020:81,2021:19,2022:60,2023:53}
def folder(year):return BASE/('分年报送-'+str(year)+'-'+sha(CODE)[:12])

def todo(year):
    check(sha(SOURCE)=='cb0f0e45d8b71fbccb4aac30209fc8a3fdbcc3dbb11fd19e6fffd63943d85713'
        and sha(PROOF)=='53a0d77b40f989c19fb7bace6d06e9799732cc681424d9a89e94fd4f4da3e465','scope')
    base=BASE/'逐日分场所.csv'
    check(sha(base)==read(SOURCE)['files'][base.name] and not read(SOURCE)['returns_read'],'base')
    bucket=defaultdict(dict)
    for r in rows(base):
        d=r['日期']
        if r['上市证券报送']=='未覆盖' and int(d[:4])==year:
            t=r['主档代码线索']
            check(not int(r['前20引用次数']) and t not in bucket[d],'priority already reviewed')
            bucket[d][t]=r
    check(len(bucket)==YEARS[year],'day count')
    return bucket

def process(year,limit):
    dest=folder(year)
    receipt=dest/'分年独立日表.json'
    task_check()
    guard(dest,4<<30)
    guard(FIN,4<<30)
    budget=[limit]
    all_days=todo(year)
    proof={}
    annual=['永久编号 代码 日期 Kibot状态 原件 收件UTC 报送状态 行号 同码报送量 设施'.split()]
    for day in sorted(all_days,key=lambda d:(-len(all_days[d]),d)):
        symbols=all_days[day]
        channel='CNMS' if day>='2018-08-01' else 'FNSQ'
        raw=tape(day,channel,budget)
        if raw is None:continue
        meta,regs=raw
        p=Path(meta['source']['path'])
        stamp,found=read_day(p,symbols)
        check(day not in proof and p.name==channel+'shvol'+day.replace('-','')+'.txt','feed')
        proof[day]=dict(file=p.name,hashes=stamp,needed=len(symbols))
        for t,r in sorted(symbols.items()):
            a=regs.get(t)
            b=found.get(t)
            check((not a and not b) or (a and b and [a['line'],a['raw'][4],a['raw'][5]]==b),'raw')
            status='同码正量' if b and Decimal(b[1])>0 else '同码记零' if b else '未检出'
            annual.append([r['永久编号'],t,day,r['Kibot状态'],p.name,stamp[2],status,*(b or ['','',''])])
        if len(proof)%20==0:print(year,len(proof),len(annual)-1,flush=True)
    if len(proof)!=len(all_days):
        print('verified days',len(proof),'expected',len(all_days),'no receipt issued')
        return
    check(len(annual)-1==len(set((r[0],r[2]) for r in annual[1:]))==sum(map(len,all_days.values())),'partition')
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=BASE) as tmp:
        td=Path(tmp)
        f=td/'报送逐行.csv'
        csvfile(f,annual)
        data=dict(source=sha(SOURCE),proof=sha(PROOF),grade='C',year=year,program=sha(CODE),formal=False,returns_read=False,
            days=proof,files={f.name:sha(f)},keys=len(annual)-1,counts=dict(Counter(r[6] for r in annual[1:])),
            scope='上市证券报送同日同码核查。2018-08-01前为FNSQ，其余为CNMS。未覆盖其他设施，不能代替全市场、证券身份或价格，保持原有用途限制。')
        write(td/receipt.name,data)
        if not dest.exists():td.rename(dest)
        check(read(receipt)==data and sha(dest/f.name)==data['files'][f.name],'readback')
        record('04',receipt)
        print(receipt,sha(receipt),data['keys'],data['counts'],'new',limit-budget[0],flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--year',type=int,required=True,choices=sorted(YEARS))
    parser.add_argument('--fetch-limit',type=int,default=0,choices=range(201))
    args=parser.parse_args()
    with external_output_lock(M/'V3.2监管成交量.lock'):
        process(args.year,args.fetch_limit)
