"""Recheck Q06 split matches from both original vendors, including threshold boundaries."""
import csv
import datetime
import hashlib
import io
import os
import tempfile
import zipfile
from collections import Counter
from decimal import Decimal, getcontext
from pathlib import Path

from center import M, V, B, guard, check, sha, read, external_output_lock
from governance import RULE, WORK, PLAN, QUEUE, SNAP
from evidence import acquisition, save_new, commit
from normalize import connect

BASE=WORK/'行情参照'
CROSS=BASE/'逐键交叉-d9b45daf290b45fb/行情交叉范围.json'
REF=BASE/'Kibot-19fd7479ec3c7f02/规则与范围.json'
SOURCE=B.parent/'纳斯达克免费数据获取_2026-11-30/raw/kibot/split'


def cache(spec):
    book = {}
    for i,(sym,row) in enumerate(spec.items()):
        if i%250==0:
            guard(BASE,2<<30)
        data = (SOURCE/(sym+'.csv')).read_bytes()
        check(hashlib.sha256(data).hexdigest()==row['sha256'],'Kibot original')
        bydate = {}
        for raw in csv.reader(io.StringIO(data.decode('utf-8-sig')),strict=True):
            date,o,h,l,c,v = raw
            m,d,y = map(int,date.split('/'))
            day = datetime.date(y,m,d).isoformat()
            o,h,l,c,v = map(Decimal,(o,h,l,c,v))
            valid = 0<l<=o<=h and l<=c<=h and v>=0 and int(v)==v
            bydate[day]=(c,valid,v==0)
        check(len(bydate)==row['rows'],'Kibot key drift')
        book[sym]=bydate
    return book


def score(a,b,valid):
    gap = abs(a-b)
    boundary = abs(b)/Decimal(100)
    if not valid:
        label='BAD_REFERENCE'
    elif gap==0:
        label='EXACT'
    elif gap>boundary:
        label='OVER_ONE_PERCENT'
    else:
        label='OTHER_DIFFERENCE'
    return label,gap>boundary,gap==boundary


def replay(t,book,proof,classified,dirpath):
    path=Path(read(SNAP)[t]['path'])
    check(sha(path)==proof['sha256'],'quote source')
    delta = []
    csvpath=dirpath/(t+'.tsv')
    count = Counter()
    with zipfile.ZipFile(path) as archive,archive.open(archive.namelist()[0]) as raw,csvpath.open('x',buffering=2**20) as sink:
        stream = csv.reader(io.TextIOWrapper(raw,encoding='utf-8-sig',newline=''),strict=True)
        check(next(stream)==['ticker','date','open','high','low','close','volume','closeadj','closeunadj','lastupdated'],'columns')
        for n,r in enumerate(stream,1):
            if n%10000000==0:
                guard(csvpath,2<<30)
                print(t,n,flush=True)
            sym,day=r[:2]
            ref = book.get(sym)
            if ref is None or day not in ref:
                continue
            cl,valid,zero=ref[day]
            price = Decimal(r[5])
            vol = Decimal(r[6])
            label,exact_screen,boundary=score(price,cl,valid)
            original = abs(float(r[5])-float(cl))>abs(float(cl))*0.01
            if not valid:
                relation='BAD_REFERENCE'
            elif vol==0:
                relation='BOTH_ZERO' if zero else 'PRIMARY_ZERO_ONLY'
            else:
                relation='REFERENCE_ZERO_ONLY' if zero else 'BOTH_POSITIVE'
            if boundary:
                count['on_boundary']+=1
            if original!=exact_screen:
                check(boundary and original and not exact_screen,'unexpected discrepancy')
                delta.append([sym,day,r[5],str(cl)])
            count[label]+=1
            count['total']+=1
            sink.write(f'{sym}\t{day}\t{label}\t{relation}\t{int(original)}\t{int(exact_screen)}\n')
    check(n==proof['rows'] and sha(path)==proof['sha256'],'ZIP coverage')
    with connect() as db:
        db.read_parquet(classified,hive_partitioning=False).create_view('main')
        db.execute(f"""create temp table replayed as select * from read_csv('{csvpath}',
            header=false,auto_detect=false,delim='\t',columns={{'ticker':'varchar','date':'varchar',
            'split_state':'varchar','volume_state':'varchar','old_flag':'integer','new_flag':'integer'}})""")
        db.execute("""create temp view matched as select ticker,date,split_state,volume_state,
                      legacy_screen::integer, decimal_screen::integer from main where split_state<>'ABSENT'""")
        for a,b in [('replayed','matched'),('matched','replayed')]:
            check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'replay mismatch')
        check(db.sql('select count(*) from main').fetchall()==[(n,)],'primary rows')
    return dict(rows=n,matched=dict(count),absent=n-count['total'],difference=0,boundary_delta=sorted(delta))


def run():
    getcontext().prec=60
    proof=acquisition()['tables']
    check(sha(CROSS)=='c4e60d36623940a5ab0f266552c1254fdc6163a02f5824497bf1ecba072cd190','review drift')
    cross=read(CROSS)
    cfg=read(CROSS.parent/'规则与范围.json')
    check(cross['binding']==sha(CROSS.parent/'规则与范围.json') and cfg['inputs'][str(REF)]==sha(REF)
          and cfg['plan']==sha(PLAN),'scope changed')
    spec=read(REF)['sources']['split']
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'task drift')
    with QUEUE.open(encoding='utf-8-sig') as stream:
        units=[r for r in csv.DictReader(stream) if r['parent']=='Q22' and r['dataset'] in ('stocks','funds')]
    output=BASE/('原件交叉复核-'+sha(Path(__file__))[:16])
    guard(output,4<<30)
    output.mkdir(exist_ok=True)
    rule=dict(cfg['rule'],范围='Q22 仅复核 Q06 的拆股调整口径及对应成交量方向。两份原始归档全部逐行解析。',
            独立验收='原始 CSV 分开读取，按代码和日历键用 Python Decimal 查表，双向核对每个价格区间、成交量关系与新旧条件，不借用主程序分类。',
            完成条件='每个可比键的状态及数量均须一致，原始 1% 边界例外逐键留证。仅本项核完不表示全部 Q22 完成。')
    binding=save_new(output/'规则与范围.json',dict(version=RULE,plan=sha(PLAN),snapshot=V,rule=rule,program=sha(Path(__file__)),
            tasks=units,originals={t:proof[t] for t in ('stocks','funds')},reference=sha(REF),cross=sha(CROSS)))
    for a,b,valid,label in [('0.303','0.3',True,'OTHER_DIFFERENCE'),('1.01001','1',True,'OVER_ONE_PERCENT'),
                           ('1','1',True,'EXACT'),('1','0',False,'BAD_REFERENCE')]:
        check(score(Decimal(a),Decimal(b),valid)[0]==label,'boundary regression')
    results={}
    book=None
    for t in ('funds','stocks'):
        files=[]
        for name,digest in cross['partitions'].items():
            if not name.startswith(t+'-'):
                continue
            p=CROSS.parent/name
            part=read(p)
            check(sha(p)==digest and sha(Path(part['file']))==part['sha256'],'comparison hash')
            files.append(part['file'])
        check(len(files)==len([x for x in units if x['dataset']==t]),'subtasks')
        dest=output/(t+'.json')
        if not dest.exists():
            if book is None:
                book=cache(spec)
            with tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as staging:
                result=replay(t,book,proof[t],files,Path(staging))
                save_new(dest,dict(binding=binding,**result))
        result=read(dest)
        check(result['binding']==binding and result['absent']==cross['groups'][t]['split_state']['ABSENT']
              and len(result['boundary_delta'])==cross['totals'][t]['legacy_only'],'replay scope')
        results[t]=dict(sha256=sha(dest),rows=result['rows'],matched=result['matched'],absent=result['absent'],
                        false_positive=len(result['boundary_delta']))
        print(t,results[t],flush=True)
    states={r['id']:'PARTIAL' for r in units}
    receipt=output/'独立交叉复核.json'
    save_new(receipt,dict(plan=sha(PLAN),snapshot=V,version=RULE,states=states,binding=binding,results=results,
              limits='复核价格筛查程序，未证明报价真实、身份相同或方法有效。未放行任何证券。'))
    commit({key:(state,receipt) for key,state in states.items()})
    print(receipt,sha(receipt))


if __name__=='__main__':
    guard()
    with external_output_lock(M/'行情双原件.lock'):
        run()
