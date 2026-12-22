"""Re-read original D003 rows and Kibot CSVs without using the standardized volume column."""
from collections import Counter,defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import csv
from center import M,sha,read,write,guard,check,external_output_lock
from trial_v32 import task_check,csvfile,record
from compare_volume_v321 import a,OUT as INPUT,REPORT as SOURCE

HERE=Path(__file__).resolve()
OUT=INPUT/('原包复核-'+sha(HERE)[:12])
REPORT=OUT/'零量核对.json'
DIGEST='0dabe5d715d6c6f9c51538e2dc6fcfb0edb25f7440bcdf73f109cc2d555ddef9'


def recheck(raw,targets,meta):
    check(sha(raw)==meta['sha256'] and raw.stat().st_size==meta['bytes'],'D003 hash')
    offsets={}
    with ZipFile(raw) as z:
        member=z.getinfo('stocks.csv')
        check(member.CRC==meta['crc'] and member.file_size==meta['expanded'],'CRC and size')
        with z.open(member) as f:
            check(f.readline().decode().strip().split(',')==meta['fields'],'columns')
            for n,b in enumerate(f,1):
                sym,_,rest=b.partition(b',')
                if sym not in targets or rest[:10] not in targets[sym]:continue
                row=next(csv.reader([b.decode()]))
                k=row[0],row[1]
                check(k not in offsets and len(row)==10 and Decimal(row[6])==0,'primary row')
                offsets[k]=(n+1,row[6],row[9])
        check(n==meta['rows'] and len(offsets)==sum(map(len,targets.values())),'D003 coverage')
    return offsets


def check_kibot(registry,grouped):
    checked=0
    for sym,items in grouped.items():
        for name,lookup in registry.items():
            if sym not in lookup:
                check(all(x[name+'结果']=='无同码文件' for x in items.values()),'unknown file')
                continue
            path=a.RAW.parent/name/(sym+'.csv')
            meta=lookup[sym]
            check(sha(path)==meta['sha256'],'reference')
            found=set()
            with path.open(encoding='utf-8-sig',newline='') as f:
                for n,r in enumerate(csv.reader(f),1):
                    m,d,y=r[0].split('/')
                    day=y+'-'+m.zfill(2)+'-'+d.zfill(2)
                    if day not in items:continue
                    x=items[day]
                    check(day not in found and Decimal(r[5])>0 and x[name+'原件行']==str(n)
                          and Decimal(x[name+'参照量'])==Decimal(r[5]) and x[name+'结果']=='正成交','raw comparison')
                    found.add(day)
            check(n==meta['rows'],'size')
            for day in items.keys()-found:
                check(items[day][name+'结果']=='文件内无当日' and meta['first_date']<=day<=meta['last_date'],'coverage')
            checked+=1
    return checked


def run():
    task_check()
    guard(OUT,2<<30)
    check(sha(SOURCE)==DIGEST,'source')
    src=read(SOURCE)
    file=INPUT/'零量与同码参照.csv'
    check(sha(file)==src['files'][file.name] and not src['returns_read'],'source csv')
    registry=a.K/'规则与范围.json'
    for path in [a.STOCK,registry]:check(sha(path)==src['inputs'][str(path)],'bound')
    with file.open(encoding='utf-8-sig',newline='') as f:items=list(csv.DictReader(f))
    grouped=defaultdict(dict)
    for x in items:grouped[x['主档代码线索']][x['端点日']]=x
    check(len(items)==sum(map(len,grouped.values()))==26525,'targets')
    targets={t.encode():{day.encode() for day in data} for t,data in grouped.items()}
    meta=read(a.STOCK)
    raw=a.ROOT/'金融数据中心/01_原始数据源/Sharadar/02_股票行情/stocks'/meta['version']/'stocks.zip'
    offsets=recheck(raw,targets,meta)
    print('D003',len(offsets),flush=True)
    num=check_kibot(read(registry)['sources'],grouped)
    check(num==len(src['kibot']),'Kibot')
    header='永久编号 主档代码线索 端点日 涉及前20次数 同码核对 原包行 原包量 原包更新日 raw原件行 raw参照量 split原件行 split参照量 full原件行 full参照量'.split()
    data=[header]
    for x in items:
        key=x['主档代码线索'],x['端点日']
        data.append([x[k] for k in header[:5]]+list(offsets[key])+[x[k] for k in header[8:]])
    diff=[r for r in data[1:] if r[9] or r[11] or r[13]]
    check(len(diff)==83 and sum(int(r[3])>0 for r in diff)==11,'scope')
    with TemporaryDirectory(dir=INPUT) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        csvfile(tmp/'原包逐行定位.csv',data)
        csvfile(tmp/'同码有量待核.csv',[header]+diff)
        proof=dict(code=sha(HERE),input=DIGEST,raw=str(raw),sha256=meta['sha256'],n=len(offsets),kibot=num,
                   priority=dict(Counter(r[1] for r in diff if int(r[3]))),files={p.name:sha(p) for p in sorted(tmp.iterdir())},
                   grade='C',formal=False,returns_read=False,
                   scope='原包成交量字段明确为零。不同来源的代码、历史股类、复权、计量和覆盖范围待另核。仅作对照，不更正、不认定成交、不开放收益。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==v for k,v in proof['files'].items()),'readback')
        record('04',REPORT)
        print(REPORT,sha(REPORT),num,proof['priority'])


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
