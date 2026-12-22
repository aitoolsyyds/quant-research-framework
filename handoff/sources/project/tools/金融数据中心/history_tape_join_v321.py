"""Join existing FINRA reports to the entire frozen zero-volume keyset. No price inputs."""
from pathlib import Path
from collections import defaultdict,Counter
from tempfile import TemporaryDirectory
from decimal import Decimal
from hashlib import sha256
from time import perf_counter
from event_tape import ROOT as FIN
from verify_volume_venue_v321 import REPORT as H,read_day
from fetch_volume_venue_v321 import REPORT as F
from volume_venue_v321 import CHANNELS
from center import M,external_output_lock,read,write,check,guard,sha
from trial_v32 import task_check,bind,csvfile,record
from verify_trial_v32 import rows

CODE=Path(__file__).resolve()
OUT=F.parent/('全池扩查-'+sha(CODE)[:12])
REPORT=OUT/'监管补件全池复用.json'
SEED='84f91744b79b5665e5855fcc5f5b70b9e0a10f02113a3e9f12e0dad32b87a4c8'

def run(td):
    task_check()
    pins={}
    for p,h in [(H,'005f62f8b2876871e9618ba741ee498304c4b0568816c4487dd7000b17e9c3df'),
                (F,'9061b8673818be99420a5ec02e9dda10f8f1450feb229c12311a7d48a0581a6d')]:
        bind(p,h,pins)
        check(not read(p)['returns_read'] and not read(p)['formal'],'scope')
        for k,v in read(p)['files'].items():bind(p.parent/k,v,pins)
    hist=rows(H.parent/'同码报送逐日核对.csv')
    book=defaultdict(dict)
    for x in hist:
        d=x['日期'].replace('-','')
        t=x['主档代码线索']
        check(t not in book[d],'duplicate')
        book[d][t]=x
    orig=read(H)['sources']
    patch=read(F)['sources']
    bound={**orig,**patch}
    names=sorted(read(REPORT)['feeds'] if REPORT.exists() else
                 [p.name for p in FIN.glob('*shvol*.txt') if p.name[:4] in CHANNELS and p.stem[-8:] in book])
    check(sha256('\n'.join(names).encode()).hexdigest()==SEED and set(bound)<=set(names),'inventory changed')
    info={}
    source=defaultdict(set)
    result=defaultdict(dict)
    for name in names:
        d=name[-12:-4]
        stamp,found=read_day(FIN/name,book[d])
        if name in bound:check(stamp==bound[name],'old receipt')
        info[name]=stamp
        source[d].add(name[:4])
        for t,(line,volume,venues) in found.items():
            if Decimal(volume)>0:result[d,t][name[:4]]=(line,volume,venues)
    for z in rows(F.parent/'新增逐行依据.csv'):
        k=(z['日期'].replace('-',''),z['主档代码线索'])
        v=result[k].get(z['范围'])
        check((v is not None)==(z['监管同码状态']=='同码正量'),'priority')
        if v:check(v==(int(z['行号']),z['报送量'],z['设施']),'line')
    hdr='永久编号 主档代码线索 日期 前20引用次数 Kibot状态 原核查范围 原状态 现有日表 上市证券报送 场外证券报送 新覆盖 新增上市同码线索'.split()
    details=[hdr]
    links=['永久编号 代码 日期 原件 原始行号 同码报送量 设施 收件时间'.split()]
    counts=Counter()
    for d in sorted(book):
        for t,x in sorted(book[d].items()):
            live=source[d]-{'FORF'}
            raw=result[d,t]
            prior={k for k in raw if k+'shvol'+d+'.txt' in orig}
            check(bool(prior)==(x['监管同码状态']=='同码正量'),'baseline')
            found=set(raw)-{'FORF'}
            otc='FORF' in raw
            status='同码正量' if found else ('未检出' if live else '未覆盖')
            pre_live=set(x['核查范围'].split(','))&{'CNMS','FNSQ','FNYX'}
            added=bool(live and not pre_live)
            fresh=bool(found and not (prior-{'FORF'}))
            lead=int(x['前20引用次数'])>0
            for flag,hit in [('全体',True),('有上市证券日表',bool(live)),('CNMS可查','CNMS' in live),
                    ('新增覆盖',added),('正量',bool(found)),('新增正量',fresh),('仅场外正量',otc and not found),
                    ('两地同码正量',otc and bool(found)),('未取得上市报送',not live),('已查未检出',bool(live and not found))]:
                if hit:
                    counts[flag]+=1
                    if lead:counts['前20'+flag]+=1
            details.append([x['永久编号'],t,x['日期'],x['前20引用次数'],x['Kibot状态'],x['核查范围'],x['监管同码状态'],
              ','.join(sorted(source[d])) or '未取',status,'同码正量' if otc else ('未检出' if 'FORF' in source[d] else '未覆盖'),int(added),int(fresh)])
            for k,(n,v,m) in sorted(raw.items()):
                key=k+'shvol'+d+'.txt'
                links.append([x['永久编号'],t,x['日期'],key,n,v,m,info[key][2]])
    check(len(details)==26526 and counts['前20全体']==338,'coverage')
    csvfile(td/'逐日分场所.csv',details)
    csvfile(td/'逐行出处.csv',links)
    csvfile(td/'新增同码正量.csv',[hdr]+[r for r in details[1:] if r[-1]])
    return dict(grade='C',returns_read=False,formal=False,version=SEED,code=sha(CODE),feeds=info,pins=pins,
        keys=len(hist),days=len(book),counts=dict(counts),files={p.name:sha(p) for p in td.iterdir()},
        scope='历史主期限原包量记零的证券日。FINRA 同日同码仅为线索，分开上市证券报送和场外证券报送，不合计重叠的报送设施。不确认身份、价格、流动性或收益。')
if __name__=='__main__':
    t=perf_counter()
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=F.parent) as tmp:
        td=Path(tmp)
        proof=run(td)
        write(td/REPORT.name,proof)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/n)==h for n,h in proof['files'].items()),'receipt')
        record('04',REPORT)
        print(REPORT,sha(REPORT),proof['counts'],round(perf_counter()-t,2))
