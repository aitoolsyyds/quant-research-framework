"""Recalculate all participation partitions from frozen members and raw opens, without the SQL trade table."""
import csv,math,itertools
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha,METHODS
from participation_v40 import OUT as B,S,C,A,J,X
from stress_all_v40 import prepare
CODE=Path(__file__).resolve()
OUT=X/('换仓独立核验-'+sha(CODE)[:12])
NOTE='开发段诊断，逐期逐证券复算交易量分组，已知价格贡献和现金情景相加，缺失沿用原分母。'
def calc(before,after):
    mass=math.fsum(x for x in before.values() if x is not None)
    missing=sum(x is None for x in before.values())
    cap=2*missing
    total=mass+cap
    out={}
    for s in before.keys()|after.keys():
        target=1/len(after) if s in after else 0.
        if s not in before:
            low=high=0.
        elif before[s] is None:
            low,high=0.,cap/total
        else:
            low,high=before[s]/total,before[s]/mass
        x,y=abs(target-low),abs(target-high)
        out[s]=(0. if low<=target<=high else min(x,y),max(x,y))
    return out

def run(db,td):
    pins=prepare(db)
    def load(folder,digest,name):
        meta=folder/'复验.json'
        check(sha(meta)==digest,meta)
        pins[str(meta)]=digest
        p=folder/name
        h=read(meta)['files'][name]
        check(sha(p)==h,p)
        pins[str(p)]=h
        with p.open() as f:return list(csv.DictReader(f))
    prior=load(B,'ad28894ac78a34804d3bf2d8c3471bf506def93e0695510d30576d84344f90c5','逐期影响.csv')
    ref={(r['method'],r['scope'],r['d']):r for r in prior}
    q=db.execute
    q("""create temp table raw as select s.lane,s.d,s.sid,s.cm,s.cg,s.eq,s.up_r,s.down_r,
       case when s.ret is not null then (y.open::double-x.open::double)/x.open::double end rr,s.extra,
       x.open::double,x.volume::double,y.open::double endop,y.volume::double endvol
       from src s join panel p using(lane,d,sid)
       left join stocks x on p.ticker=x.ticker and p.en=x.date::date
       left join stocks y on p.ticker=y.ticker and p.ex=y.date::date""")
    check(q("select count(*) from raw").fetchall()==[(2490063,)],'prices')
    cur=q('select * from raw order by lane,d,sid')
    def records():
        while batch:=cur.fetchmany(32768):yield from batch
    def books(group):
        rows=list(group)
        wealth={r[2]:1+r[8]+r[9] if r[8] is not None and r[9] is not None else None for r in rows}
        strategies={('pool','all'):wealth}
        for col,method in enumerate(METHODS,3):
            if rows[0][col] is None:continue
            ranked=sorted(rows,key=lambda r:r[col])
            for scope,k in [('top20',20),('fifth',math.ceil(len(rows)/5))]:
                strategies[method,scope]={r[2]:wealth[r[2]] for r in ranked[:k]}
        return rows,strategies
    peak=0.
    checks=0
    failures={}
    seen=0
    for lane,stream in itertools.groupby(records(),lambda r:r[0]):
        periods=(books(g) for _,g in itertools.groupby(stream,lambda r:r[1]))
        entries={}
        rows,current=next(periods)
        while rows:
            following,nxt=next(periods,([],{}))
            exits={k:calc(v,nxt.get(k,{})) for k,v in current.items()}
            if not entries:entries={k:calc({},v) for k,v in current.items()}
            bk=('pool','all')
            for key,portfolio in current.items():
                if key==bk:continue
                pieces=[[],[],[],[]]
                for row in rows:
                    sid=row[2]
                    weight=(1./len(portfolio) if sid in portfolio else 0.)-1./len(rows)
                    amount=weight*math.fsum(x for x in row[8:10] if x is not None)
                    pieces[0].append(amount)
                    large=False
                    impossible=False
                    clean=True
                    for store,op,vol in [(entries,row[10],row[11]),(exits,row[12],row[13])]:
                        if not op or not vol or min(op,vol)<0:
                            clean=False
                            continue
                        lim=op*vol/100000
                        for pair in ([store[bk][sid],store[key][sid]] if sid in portfolio else [store[bk][sid]]):
                            impossible |= pair[0]>lim
                            large |= pair[0]>.1*lim
                            clean &= pair[1]<=.1*lim
                    if impossible:pieces[1].append(amount)
                    if large:pieces[2].append(amount)
                    if clean:pieces[3].append(amount)
                actual=ref.pop((*key,str(rows[0][1])))
                for group,col in zip(pieces,['known','impossible','large_demand','smaller']):
                    diff=abs(math.fsum(group)-float(actual[col]))
                    peak=max(peak,diff)
                    if diff>1e-10:failures[key+tuple([actual['d'],col])]=diff
                checks+=1
            seen+=len(rows)
            entries=exits
            rows,current=following,nxt
    check(not ref and checks==6452 and seen==2490063,(checks,seen))
    check(not failures,list(failures.items())[:5])
    return pins,dict(keys=seen,periods=checks,sums=checks*4,max_abs_error=peak)
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

