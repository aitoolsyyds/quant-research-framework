"""Isolated 07T event stress only. Never replace the original board or infer a correction."""
from long_reference_v321 import OUT as SRC,REPORT as ORIGIN,LONG,LATEST,connect,rows,rank,F
from trial_v32 import bind,record,task_check,csvfile,data
from center import M,guard,check,sha,read,write,external_output_lock
from pathlib import Path
from tempfile import TemporaryDirectory
from registration_pool_v32 import RAW,PACKAGE,ZipFile,clean,verify_doc
from datetime import datetime
import json
CODE=Path(__file__).resolve()
OUT=SRC/('事件隔离-'+sha(CODE)[:12])
REPORT=OUT/'四只公司行动.json'
DOCS=["2115119/000119312526309602/d80374dex991.htm","1751783/000175178326000032/rbkb-20260721xex99d1.htm","1712184/000171218426000162/lila-20260930.htm","8063/000000806326000032/a060126exhibit991.htm","8063/000162828026073081/atro-20261003.htm"]
HASHES=['541feda184669a4e441279e8e266562853e00096b94a113f28b584f39b3b014c','847feaad63cdc0ae4df6cb68f1918365df1119167fc73c891d5c7a4cdf5caf2e','ed0eb246e9523b15a7bdaaab8d7733cd353015700d0223a1f4c69f6eb3d791c3','f6a410c7bdbb8d1d82ada85b5a34dc7586246618bde1af79907e42d6b8cb0aff','44c6f9a3aeae54434c4930a4fffdeefb60ece9e54c866a534033567e4fb25a66']
EVENTS={
 'CLBK':('2026-07','原公众股每股换 2.2000 股。另案 Northfield 对价不适用。','119532'),
 'RBKB':('2026-07','公众股按 1.3978 换股。','111669'),
 'LILA':('2026-06','每十股普通股分配一股 A 系列优先股，清算价不能代替市价。','121104'),
 'ATRO':('2026-06','每五股分一股 B 类股。不同股类的价值待核。','199935')}
def evidence(pins):
    proof=[]
    patterns=[['exchanged for 2.2000 shares','Holding Company common stock owned by public stockholders','July 20, 2026'],
      ['exchange ratio of 1.3978','as of July 21, 2026'],['every ten Liberty Latin America Common Shares','distributed on June 16, 2026'],
      ['one Class B share for every 5 shares','on or about June 29, 2026'],
      ['twenty percent Class B stock distribution','Cash Paid in Lieu of Fractional Shares from Stock Distribution']]
    with ZipFile(PACKAGE) as z:
        for i,rel in enumerate(DOCS):
            t=['CLBK','RBKB','LILA','ATRO','ATRO'][i]
            f=RAW/rel
            d=verify_doc(rel)
            bind(f,HASHES[i],pins)
            bind(f.with_suffix('.htm.json'),d['receipt'],pins)
            c,a,_=rel.split('/')
            acc=a[:10]+'-'+a[10:12]+'-'+a[12:]
            j=json.loads(z.read('CIK'+c.zfill(10)+'.json'))['filings']['recent']
            k=j['accessionNumber'].index(acc)
            when=j['acceptanceDateTime'][k]
            text=clean(f.read_text(errors='replace'))
            check(all(substr in text for substr in patterns[i]) and when<'2026-11-30T21:00:01Z' and d['at'][:10]>'2026-11-30',rel)
            proof.append(dict(t=t,accession=acc,form=j['form'][k],url='https://www.sec.gov/Archives/edgar/data/'+rel,accepted=when,**d))
    return proof

def run(td):
    task_check()
    pins={}
    bind(ORIGIN,'9c53dedfb7d3368ef893b8153eb6e787ed8335d7a054693352dc46fddc5b1b8f',pins)
    doc=read(ORIGIN)
    for n,h in doc['files'].items():bind(SRC/n,h,pins)
    for p,h in doc['pins'].items():bind(Path(p),h,pins)
    proof=evidence(pins)
    keys=sorted(rows(SRC/'价格差异.csv'),key=lambda r:-float(r['最大月间倍率相对差百分比'] or 0))
    check({x['代码'] for x in keys[:4]}==set(EVENTS),'investigation order')
    detail={}
    grid=rows(SRC/'12个月末逐项.csv')
    for t,(month,note,num) in EVENTS.items():
        points=[r for r in grid if r['代码']==t]
        check(len(points)==12 and {r['永久ID'] for r in points}=={'SHARADAR:'+num},t)
        ratios=[F(r['原复权收盘'])/F(r['同码参考收盘']) for r in points]
        j=max(range(1,len(points)),key=lambda i:abs(ratios[i-1]/ratios[i]-1))
        check(points[j]['日期'][:7]==month,t)
        detail[t]=dict(note=note,month=month,before=float(ratios[j-1]),after=float(ratios[j]),sid='SHARADAR:'+num,
          since=points[j-1]['日期'],through=points[j]['日期'],delta=float(ratios[j-1]/ratios[j]))
    with connect() as db:meta,_,pool,quotes,_,reports=data('long',db,pins)
    orig=[rows(LATEST.parent/(k+'.csv')) for k in LONG]
    sets=[{r['代码'] for r in g if r['名次']} for g in orig]
    check(len(pool)==2647 and 'LILAK' not in pool,'pool')
    scores={}
    for t,r in pool.items():
        d=meta['signal_days']
        price=F(quotes[t][d[-1]][0])/F(quotes[t][d[0]][0])-1 if t in sets[0] and t not in EVENTS else None
        gp=F(reports[t][1])/F(reports[t][2]) if t in sets[1] else None
        scores[r['security_id']]=dict(price=price,gp=gp)
    stats={}
    for i,k in enumerate(LONG):
        order,pct,parts=rank(scores,i)
        fixed={s:p for p,s in enumerate(order,1)}
        prior=[x['永久ID'] for x in orig[i] if x['名次']]
        check(len(order)==[1911,746,664][i],'count')
        table=[list(orig[i][0])+['隔离前名次','隔离前得分','动量隔离']]
        for r in sorted(orig[i],key=lambda r:(fixed.get(r['永久ID'],999999),r['永久ID'])):
            s,t=r['永久ID'],r['代码']
            orig_rank,orig_pct=r['名次'],r['百分位得分']
            hold=EVENTS[t][1] if t in EVENTS else ''
            if hold:
                r['动量%']=''
                if i!=1:r['入榜依据或未评分原因']='动量跨公司行动待核。'+hold+' '+('' if orig_rank else r['入榜依据或未评分原因'])
            r['名次']=fixed.get(s,'')
            r['百分位得分']=float(pct[s]) if s in pct else ''
            for h,field in enumerate(['第一项百分位','第二项百分位']):
                r[field]=float(parts[h][s]) if h<len(parts) and s in pct else ''
            r['状态']='C 级事后隔离试验，非当期观察'
            table.append([*r.values(),orig_rank,orig_pct,hold])
        csvfile(td/(k+'.csv'),table)
        stats[k]=dict(n=len(order),prior=len(prior),members=len(set(prior[:20])&set(order[:20])),
          seats=sum(a!=b for a,b in zip(prior[:20],order[:20])),moved=sum(s in fixed and fixed[s]!=n for n,s in enumerate(prior,1)))
    return dict(grade='C',formal=False,returns_read=False,snapshot='2026-11-30',pool=len(pool),pins=pins,code=sha(CODE),
        files={p.name:sha(p) for p in td.iterdir()},proof=proof,events=detail,stats=stats,
        scope='复核月间倍率差异最大的四只。原件为事后获取，未验证调整公式或核定更正。保留全部初筛键，仅暂停这四只动量与依赖项，不签发新正式榜单。')
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=SRC) as tmp:
        td=Path(tmp)
        doc=run(td)
        write(td/REPORT.name,doc)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==doc and all(sha(OUT/n)==h for n,h in doc['files'].items()),'output')
        record('03',REPORT)
        print(REPORT,sha(REPORT),doc['stats'])
