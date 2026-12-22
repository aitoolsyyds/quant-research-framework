"""Read only the diagnostic keys, two lagged signal inputs, and ART share units. No outcome windows."""
import csv
from decimal import Decimal as D
from zipfile import ZipFile
from coverage_layers_v321 import (M,O,Path,read,write,sha,bind,guard,check,connect,external_output_lock,
    task_check,record,TemporaryDirectory,BASE,H,RAW,csvfile,REPORT as SOURCE)
CODE=Path(__file__).resolve()
OUT=SOURCE.parent/('零市值核对-'+sha(CODE)[:12])
REPORT=OUT/'核对.json'
def layers(db,pins):
    task_check()
    bind(SOURCE,'7d94dc2ca4b96cf054bcda6b13e89ce512b1fb40d8b59f47169f8cbc2793b717',pins)
    doc=read(SOURCE)
    for p,h in doc['pins'].items():bind(Path(p),h,pins)
    frames=[]
    history=[]
    for y,h in doc['parts'].items():
        p=SOURCE.parent/y/'证据.json'
        bind(p,h,pins)
        row=read(p)
        check(not row['returns_read'] and row['year']==y,'part')
        frames.append(bind(p.parent/'分层.parquet',row['digest'],pins))
        for src,h in row['pins'].items():bind(Path(src),h,pins)
        history.append(str(BASE/y/'每日诊断.parquet'))
        check(history[-1] in pins,'historical key')
    db.read_parquet(frames).create_view('layers')
    db.read_parquet(history).create_view('history0')

def original(keys,pins):
    f=O/'01_原始数据源/Sharadar/05_每日基本面/daily/20261213-r1/daily.zip'
    meta=read(O/'02_标准化数据/daily/20261213-r1/manifest.json')
    bind(f,meta['sha256'],pins)
    marked={}
    target={t.encode() for t,d in keys}
    with ZipFile(f) as z,z.open(meta['member']) as stream:
        head=next(csv.reader([next(stream).decode('utf-8-sig')]))
        check(head[:2]==['ticker','date'],'columns')
        pos=head.index('marketcap')
        for i,line in enumerate(stream,2):
            if line.partition(b',')[0].strip(b'"') not in target:continue
            v=next(csv.reader([line.decode()]))
            k=tuple(v[:2])
            if k in keys:
                check(k not in marked and D(v[pos])==0,'original daily')
                marked[k]=(i,v[pos])
    check(marked.keys()==keys,'zip coverage')
    return marked

def run(db,td):
    pins={}
    layers(db,pins)
    q=db.execute
    q("""create temp table test as select l.ticker,l.sid,l.d,l.up_r,l.down_r,l.cap_updated,
      s.lag_day,s.x,s.y,s.roc_raw,s.asof_day from layers l join history0 s using(sid,d)
      where lane='short' and not outlier and up_r is not null and cap_m=0""")
    keys=set(q('select ticker,d from test').fetchall())
    check(len(keys)==53,'keys')
    for name,h in [('stocks','f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f'),
        ('fundamentals','c224e0d0465d9043c92a4d50a85ec922296b37838259e9a911a47ae208e1639c')]:
        p=O/'02_标准化数据'/name/'20261213-r1/manifest.json'
        bind(p,h,pins)
        files=[bind(Path(k),v,pins) for k,v in read(p)['files'].items() if '/year=2026/' not in k and
            (name=='fundamentals' or any('/year='+d[:4]+'/' in k for t,d in keys) or '/year=2015/' in k)]
        db.read_parquet(files).create_view(name)
    q("""create temp table art as select ticker,date filed,reportperiod,sharesbas,sharefactor,lastupdated
        from fundamentals where dimension='ART' and ticker in (select ticker from test)""")
    check(not q("select 1 from art group by ticker,filed having count(*)>1 limit 1").fetchall(),'ART duplicate')
    q("""create temp table inputs as select stocks.ticker,date,close,closeunadj,volume,lastupdated from stocks
        semi join (select ticker,d from test union select ticker,lag_day from test) a on stocks.ticker=a.ticker and stocks.date=a.d""")
    data=q("""select t.*,a.close,b.close,a.volume,b.volume,b.closeunadj,b.lastupdated,
         r.filed,r.reportperiod,r.sharesbas,r.sharefactor,r.lastupdated
         from test t join inputs a on a.ticker=t.ticker and a.date=t.lag_day
         join inputs b on b.ticker=t.ticker and b.date=t.d
         asof left join art r on t.ticker=r.ticker and t.d>=r.filed order by t.d,t.ticker""").fetchall()
    check(len(data)==53 and {(r[0],r[2]) for r in data}==keys,'signal prices')
    proof=original(keys,pins)
    log=['代码 永久ID 信号日 追涨名次 反转名次 市值更新 十日前 起价 末价 ROC10 截止交易日 原包起价 原包末价 起日量 末日量 未调整末价 报价更新 ART日期 报告期 基本股数 股份系数 ART更新 原包行号 原包市值百万美元 市值假设美元 逻辑核对 报价复算'.split()]
    results={}
    for line in data:
        t,s,d,up,down,updated,lag,x,y,roc,cut,px,py,v1,v2,raw,stamp,filed,period,sh,factor,rev=line
        check(lag<d<str(cut) and (not filed or period<=filed<=d),'chronology')
        ratio=100*(D(py)/D(px)-1)
        same=abs(D(str(roc))-ratio)<D('1e-7') and D(px)==D(str(x)) and D(py)==D(str(y))
        positive=min(map(D,[px,py,v1,v2,raw]))>0
        status='同源两端相符且量价为正' if same and positive else '行情差异待核'
        est=D(py)*D(sh)*D(factor) if sh and factor and min(D(sh),D(factor))>0 else None
        result='股数依据缺失' if est is None else '按一位小数可显示为零' if est<D(50000) else '舍入边界' if est==D(50000) else '按该口径无法解释零值'
        tag=(result,status)
        agg=results.setdefault(tag,[0,0])
        agg[0]+=1
        agg[1]+=int(down<=20)
        log.append([*line,*proof[t,d],est,result,status])
    csvfile(td/'零市值逐日.csv',log)
    return dict(grade='C',formal=False,returns_read=False,pins=pins,code=sha(CODE),files={p.name:sha(p) for p in td.iterdir()},
        keys=len(keys),tickers=len({t for t,d in keys}),checks=[[a,b,*v] for (a,b),v in sorted(results.items())],
        scope='原包市值单位为百万美元。收盘价乘最近可定位 ART 基本股数与系数仅为事后诊断，不能据此改写市值或证明当时股数。ROC 使用信号时两端价格，不用市值，不核交易成本或未来表现。')
if __name__=='__main__':
    guard(OUT,6<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=SOURCE.parent) as tmp:
        td=Path(tmp)
        doc=run(db,td)
        write(td/REPORT.name,doc)
        if not OUT.exists():td.rename(OUT)
        check(doc==read(REPORT) and all(sha(OUT/n)==h for n,h in doc['files'].items()),'readback')
        record('05',REPORT)
        print(REPORT,sha(REPORT),doc['checks'])
