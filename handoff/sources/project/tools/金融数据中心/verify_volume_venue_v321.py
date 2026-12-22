"""Re-read FINRA by date across every unique primary zero, using the pinned local page set."""
from pathlib import Path
from collections import Counter,defaultdict
from tempfile import TemporaryDirectory
import hashlib,csv
from decimal import Decimal
from center import M,guard,sha,write,read,check,external_output_lock
from trial_v32 import task_check,csvfile,record
from verify_trial_v32 import rows
from event_tape import ROOT,URL,HEAD
from volume_venue_v321 import PRIOR,OUT as PREV,REPORT as SOURCE,CHANNELS
from normalize import connect

HERE=Path(__file__).resolve()
OUT=PREV/('主期限报送-'+sha(HERE)[:12])
REPORT=OUT/'全表逐日回读.json'
SEED='693cb8cdbb243869a4c6ab3adc67119513d0d606219d3d374116d840f3d738f6'
BEFORE='b532630ae9d006ddf6429de7bd1a7c0f191dd2a43b01a33f77059c7748024d06'


def read_day(p,symbols):
    content=p.read_bytes()
    meta=read(p.with_suffix('.json'))
    digest=hashlib.sha256(content).hexdigest()
    check(meta['url']==URL+p.name and meta['sha256']==digest and meta['path']==str(p),'origin')
    lines=content.splitlines()
    check(lines[0].decode().split('|')==HEAD and int(lines[-1])==len(lines)-2,'format')
    targets={s.encode() for s in symbols}
    matches={}
    day=p.stem[-8:].encode()
    for n,b in enumerate(lines[1:-1],2):
        check(b[:8]==day and b[8:9]==b'|' and b.count(b'|')==5,'line')
        t=b.split(b'|',2)[1]
        if t not in targets:continue
        r=b.decode('ascii').split('|')
        symbol=r[1]
        check(symbol not in matches and set(r[5].split(','))<=set(CHANNELS[p.name[:4]]),'market')
        check(Decimal(r[4])>=Decimal(r[2])>=Decimal(r[3])>=0,'reported')
        matches[symbol]=[n,r[4],r[5]]
    return [digest,sha(p.with_suffix('.json')),meta['at'],len(lines)-2],matches


def run():
    task_check()
    guard(OUT,3<<30)
    check(sha(SOURCE)==BEFORE,'scope')
    doc=read(SOURCE)
    check(not doc['returns_read'] and all(sha(PREV/k)==h for k,h in doc['files'].items()),'upstream')
    p=PRIOR/'原包逐行定位.csv'
    check(sha(p)=='b2a8ea514594fe5ea70c9abbac650e975e43557ed1fab1bbad8b3595795d1565','census')
    book=defaultdict(dict)
    for r in rows(p):
        day=r['端点日'].replace('-','')
        t=r['主档代码线索']
        check(t not in book[day] and Decimal(r['原包量'])==0,'duplicate')
        book[day][t]=r
    names=(sorted(read(REPORT)['sources']) if REPORT.exists() else sorted(
        p.name for p in ROOT.glob('*shvol*.txt') if p.stem[:4] in CHANNELS and p.stem[-8:] in book))
    check(hashlib.sha256('\n'.join(names).encode()).hexdigest()==SEED,'new evidence needs separate version')
    inventory={}
    matches={}
    feeds=defaultdict(list)
    for name in names:
        day=name[-12:-4]
        info,found=read_day(ROOT/name,book[day])
        inventory[name]=info
        feeds[day].append(name[:4])
        for sym,(n,vol,market) in found.items():
            matches[day,sym,name[:4]]=(name,n,vol,market)
    for r in rows(PREV/'监管原行.csv'):
        k=r['端点日'].replace('-',''),r['代码'],r['设施']
        check(k[2] in feeds[k[0]],'missing facility')
        expected=(r['文件'],int(r['行号']),r['报送总量'],r['市场']) if r['行号'] else None
        check(matches.get(k)==expected,'reverse check')
    results=[]
    counts,priority=Counter(),Counter()
    for day in sorted(book):
        for t,x in sorted(book[day].items()):
            refs=[matches[day,t,k] for k in feeds[day] if (day,t,k) in matches]
            positive=[r for r in refs if Decimal(r[2])>0]
            coverage=','.join(feeds[day]) or '未取'
            status='同码正量' if positive else ('仅零量' if refs else '所查报送未见同码' if feeds[day] else '未取得该日报送')
            if int(x['涉及前20次数']):priority[status]+=1
            counts[status]+=1
            results.append([x['永久编号'],t,x['端点日'],x['涉及前20次数'],x['同码核对'],coverage,status,
                            ' | '.join(f'{file} 第{n}行 {market} {vol}' for file,n,vol,market in refs)])
    check(len(results)==26525 and sum(priority.values())==338,'keys')
    with TemporaryDirectory(dir=PREV) as td:
        tmp=Path(td)/'reports'
        tmp.mkdir()
        hdr='永久编号 主档代码线索 日期 前20引用次数 Kibot状态 核查范围 监管同码状态 文件及报送量'.split()
        csvfile(tmp/'同码报送逐日核对.csv',[hdr]+results)
        csvfile(tmp/'前20报送核对.csv',[hdr]+[r for r in results if int(r[3])])
        with connect() as db:
            db.read_csv(str(tmp/'同码报送逐日核对.csv'),header=True,all_varchar=True).create_view('audit')
            check(db.execute("""select count(*),count(distinct(永久编号,日期)),countif(前20引用次数::int>0)
                                from audit""").fetchall()==[(26525,26525,338)],'readback')
            summary=db.execute("""select Kibot状态,监管同码状态,count(*),countif(前20引用次数::int>0) from audit
                                  group by all order by 1,2""").fetchall()
            csvfile(tmp/'交叉摘要.csv',[['Kibot同码线索','FINRA同码线索','证券日','其中涉及前20']]+summary)
        proof=dict(code=sha(HERE),source=BEFORE,seed=SEED,sources=inventory,raw=sha(p),total=dict(counts),
            priority=dict(priority),grade='C',returns_read=False,formal=False,
            scope='按当期已有文件及主档代码原串。未取得、未命中、命中零量分列。设施不能相加，不推定同一身份、全日量、停牌或可交易性。',
            files={p.name:sha(p) for p in sorted(tmp.iterdir())})
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==v for k,v in proof['files'].items()),'receipt')
        record('04',REPORT)
        print(REPORT,sha(REPORT),counts,priority,summary)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
