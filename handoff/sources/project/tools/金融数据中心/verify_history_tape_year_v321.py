"""Independent annual FINRA line lookup, followed by a non-overlapping whole-key registry."""
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal as D
from tempfile import TemporaryDirectory
import argparse,csv
from center import M,external_output_lock,read,write,check,guard,sha
from trial_v32 import record,task_check,csvfile
from verify_trial_v32 import rows
from event_tape import URL,HEAD,ROOT
from history_tape_year_v321 import folder,BASE,SOURCE,PROOF,YEARS,CODE as PRODUCER
CODE=Path(__file__).resolve()

def verify(y,base,over):
    dest=folder(y)
    f=dest/'分年独立日表.json'
    metadata=read(f)
    table=dest/'报送逐行.csv'
    check(metadata['source']==sha(SOURCE) and metadata['proof']==sha(PROOF) and metadata['year']==y and
          metadata['program']==sha(PRODUCER) and sha(table)==metadata['files'][table.name] and not metadata['returns_read'],'receipt')
    need=defaultdict(dict)
    for r in base:
        if r['日期'][:4]==str(y) and r['上市证券报送']=='未覆盖':
            need[r['日期']][r['主档代码线索']]=r['永久编号'],r['Kibot状态']
    check(need.keys()==metadata['days'].keys() and len(need)==YEARS[y],'day scope')
    raw_total=0
    direct={}
    for day,targets in need.items():
        field='FNSQ' if day[:7]<='2018-07' else 'CNMS'
        filename=field+'shvol'+day.replace('-','')+'.txt'
        path=ROOT/filename
        meta=path.with_suffix('.json')
        proof=read(meta)
        check(proof['url']==URL+filename and proof['path']==str(path) and proof['sha256']==sha(path),'origin')
        daylog=metadata['days'][day]
        check(daylog['file']==filename and daylog['needed']==len(targets),'inputs')
        buf=path.read_bytes().splitlines()
        check(buf[0].decode().split('|')==HEAD and int(buf[-1])==len(buf)-2,'framing')
        check(daylog['hashes']==[sha(path),sha(meta),proof['at'],len(buf)-2],'pin')
        hits={}
        date=day.replace('-','').encode()
        universe=set()
        for n,line in enumerate(buf[1:-1],2):
            dt,t,short,exc,total,market=line.split(b'|')
            check(dt==date and t not in universe,'nonunique')
            universe.add(t)
            symbol=t.decode('ascii')
            if symbol in targets:
                v=total.decode('ascii')
                check(D(v)>=D(short.decode())>=D(exc.decode())>=0,'volume')
                hits[symbol]=(str(n),v,market.decode())
        raw_total+=len(universe)
        for ticker,(sid,kibot) in targets.items():
            no,v,fac=hits.get(ticker,('','',''))
            label='未检出' if not v else '同码正量' if D(v)>0 else '同码记零'
            direct[day,sid]=[ticker,kibot,filename,proof['at'],label,no,v,fac]
    sheet=rows(table)
    check(len(direct)==metadata['keys']==len(sheet) and Counter(x['报送状态'] for x in sheet)==metadata['counts'],'totals')
    for r in sheet:
        k=(r['日期'],r['永久编号'])
        expected=direct.pop(k)
        check(k not in over and expected==[r[a] for a in '代码 Kibot状态 原件 收件UTC 报送状态 行号 同码报送量 设施'.split()],'reverse join')
        over[k]=r
    check(not direct,'missing')
    return dict(receipt=str(f),digest=sha(f),days=len(need),keys=len(sheet),raw=raw_total,states=metadata['counts'])

def run(years):
    task_check()
    check(sha(SOURCE)=='cb0f0e45d8b71fbccb4aac30209fc8a3fdbcc3dbb11fd19e6fffd63943d85713' and
          sha(PROOF)=='53a0d77b40f989c19fb7bace6d06e9799732cc681424d9a89e94fd4f4da3e465','history')
    for n,h in read(SOURCE)['files'].items():check(sha(BASE/n)==h,'history file')
    base=rows(BASE/'逐日分场所.csv')
    over={}
    results={str(y):verify(y,base,over) for y in years}
    regions=defaultdict(Counter)
    gaps=Counter()
    evidence=['日期 永久编号 代码 前20引用次数 上市报送状态 场外报送状态 线索出处'.split()]
    seen=set()
    for r in base:
        d=r['日期']
        sid=r['永久编号']
        k=d,sid
        check(k not in seen,'duplicate')
        seen.add(k)
        status=r['上市证券报送']
        anchor='逐日分场所.csv'
        if k in over:
            check(status=='未覆盖' and not int(r['前20引用次数']) and over[k]['代码']==r['主档代码线索'],'no override')
            status=over[k]['报送状态']
            anchor=over[k]['原件']
        if status=='未覆盖':gaps[d]+=1
        for g in (d[:4],'总计'):regions[g][status]+=1
        evidence.append([d,sid,r['主档代码线索'],r['前20引用次数'],status,r['场外证券报送'],anchor])
    check(over.keys()<=seen and len(seen)==26525 and sum(gaps.values())+len(over)==11300,'reconcile')
    by_year=['年份 零量证券日 已有上市证券报送文件 同码正量 未检出 同码记零 未覆盖'.split()]
    for g,c in sorted(regions.items()):
        n=sum(c.values())
        by_year.append([g,n,n-c['未覆盖'],c['同码正量'],c['未检出'],c['同码记零'],c['未覆盖']])
    dest=BASE/('覆盖核对-'+'-'.join(map(str,years))+'-'+sha(CODE)[:12])
    p=dest/'覆盖回执.json'
    guard(dest,4<<30)
    with TemporaryDirectory(dir=BASE) as tmp:
        td=Path(tmp)
        csvfile(td/'逐年覆盖.csv',by_year)
        csvfile(td/'全池联查.csv',evidence)
        csvfile(td/'缺日顺序.csv',[['日期','待核证券日数']]+sorted(gaps.items(),key=lambda x:(-x[1],x[0])))
        body=dict(code=sha(CODE),source=sha(SOURCE),proof=sha(PROOF),years=results,totals=dict(regions['总计']),
             files={f.name:sha(f) for f in td.iterdir()},grade='C',formal=False,returns_read=False,
             scope='只核原包零量键的监管报送线索。未检出不证明没有交易，同码不能确认证券身份。')
        write(td/p.name,body)
        if not dest.exists():td.rename(dest)
        check(read(p)==body and all(sha(dest/n)==v for n,v in body['files'].items()),'readback')
        record('04',p)
        print(p,sha(p),body['totals'],len(gaps),results)
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--years',type=int,nargs='+',required=True,choices=sorted(YEARS))
    args=parser.parse_args()
    with external_output_lock(M/'V3.2.lock'):run(sorted(set(args.years)))
