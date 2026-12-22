"""Reconcile zero-volume dates across three representations of one additional source."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
from tempfile import TemporaryDirectory
import csv,hashlib
from center import M,read,check,sha,guard,write,external_output_lock
from normalize import connect
from trial_v32 import record,task_check,csvfile
from verify_comparison_scope_v321 import a,REPORT as VERIFIED

HERE=Path(__file__).resolve()
OUT=VERIFIED.parent/('零量原件-'+sha(HERE)[:12])
REPORT=OUT/'同码成交量.json'
TYPES=('raw','split','full')


def source(symbol,kind,dates,registry,files):
    ref=registry[kind].get(symbol)
    if not ref:return {key:('无同码文件',None,None) for key in dates}
    file=a.RAW.parent/kind/(symbol+'.csv')
    check(file.resolve().is_relative_to(a.ROOT),'volume root')
    data=file.read_bytes()
    check(hashlib.sha256(data).hexdigest()==ref['sha256'] and len(data)==ref['bytes'],'vendor hash')
    files[str(file)]=ref['sha256']
    lines=data.splitlines()
    check(len(lines)==ref['rows'],'rows')
    matches={}
    for i,b in enumerate(lines,1):
        token=b.partition(b',')[0]
        if token not in dates:continue
        row=next(csv.reader([b.decode()]))
        value=Decimal(row[5])
        check(token not in matches and value.is_finite() and value>=0,'duplicate or invalid volume')
        matches[token]=('正成交' if value else '零成交',i,row[5])
    for token,day in dates.items():
        if token not in matches:
            matches[token]=('文件内无当日' if ref['first_date']<=day<=ref['last_date'] else '在文件时段外',None,None)
    return matches


def run():
    task_check()
    guard(OUT,4<<30)
    pins={}
    a.pin(pins,VERIFIED,'cf4e3ba5f82aff20f65d4ce24b259591411a4718fe181dbb9e46f4011a3891ab')
    a.pin(pins,a.K/'核对索引.json','7e402f1fe03de2d477cbd451b3e9c8c147964997a64a9256c83fb5c38368d1b7')
    a.pin(pins,a.K/'规则与范围.json',read(a.K/'核对索引.json')['binding'])
    registry=read(a.K/'规则与范围.json')['sources']
    key='零量端点引用.parquet'
    check(not read(VERIFIED)['returns_read'],'sealed')
    with connect() as db:
        pins.update(a.configure(db))
        db.read_parquet(a.pin(pins,VERIFIED.parent/key,read(VERIFIED)['files'][key])).create_view('all_zeros')
        q=db.execute
        q("""create temp table requested as select sid,d, min(cmp) lo,max(cmp) hi,count(*) refs0,
             count(*) filter(where least(p1,p2,p3)<=20) leaders from all_zeros
             where horizon=1 and reason='IN_PERIOD' group by sid,d""")
        items=q("""select ticker,sid,d,lo,hi,refs0,leaders,volume from requested
              join ids using(sid) join quotes using(ticker) where date=d::varchar order by ticker,d""").fetchall()
        check(len(items)==len({(x[1],x[2]) for x in items})==26525 and
              sum(x[6]>0 for x in items)==338 and sum(x[5] for x in items)==39361,'denominator')
    from itertools import groupby
    detail=[]
    files={}
    counts,priority=Counter(),Counter()
    for t,series in groupby(items,key=lambda x:x[0]):
        batch=list(series)
        dates={r[2].strftime('%m/%d/%Y').encode():str(r[2]) for r in batch}
        raw,split,full=[source(t,k,dates,registry,files) for k in TYPES]
        for _,sid,d,lo,hi,refs,heads,v in batch:
            check(lo==hi and Decimal(v)==0,'primary zero')
            token=d.strftime('%m/%d/%Y').encode()
            rows=[r[token] for r in [raw,split,full]]
            check((rows[1][1] is None)==(lo==4),'split coverage')
            tags={r[0] for r in rows}
            if len(tags)>1:group='参照版本间有差异'
            else:group=rows[0][0]
            counts[group]+=1
            if heads:priority[group]+=1
            detail.append([sid,t,d,refs,heads,group,v,*[v for row in rows for v in row]])
    with TemporaryDirectory(dir=VERIFIED.parent) as td:
        tmp=Path(td)/'volumes'
        tmp.mkdir()
        header='永久编号 主档代码线索 端点日 引用次数 涉及前20次数 同码核对 主源量'.split()
        header.extend(k+s for k in TYPES for s in ('结果','原件行','参照量'))
        detail.sort(key=lambda r:(-r[4],-r[3],r[2],r[0]))
        name='零量与同码参照.csv'
        csvfile(tmp/name,[header]+detail)
        proof=dict(script=sha(HERE),inputs=pins,files={name:sha(tmp/name)},kibot=files,total=dict(counts),
            priority=dict(priority),returns_read=False,formal=False,grade='C',
            scope='仅主期限完整同段的原榜同池端点。三种版本均来自 Kibot，按主档同码同日检索。同码不证明历史身份。缺参照不视为零，正量不证明开盘可成交。不覆盖或剔除。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and sha(OUT/name)==proof['files'][name],'receipt')
        record('04',REPORT)
        print(REPORT,sha(REPORT),len(files),counts,priority)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
