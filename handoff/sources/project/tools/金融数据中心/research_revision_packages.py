"""Check amendment sources from the original SEC packages. No second-source claim."""
from collections import defaultdict
from datetime import date
import io,csv,zipfile,hashlib
from decimal import Decimal
from fiscal_numeric import RAW
from research_revision_links import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as PARENT,REG,DEST as L,NUM)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'修订原包直读'
REPORT=DEST/'逐包确认.json'
POLICY=dict(BASE,目标='不用季度标签索引生成预期值。复验申报人、档号、季度、单位、版本、金额及日期差异。按季断点复用。',
 输入='冻结的33份SEC季度包。每个完整成员读取到CRC末尾，直读SUB和NUM后核对NUM定位及修订文件。原件回查按数据行主键，同标签同值近月末只作日期线索。',
 判断规则='同申报号、主体、登记日、表单和字段，非分段、非联报、USD、标准标签。期末、季度数及十进制值精确比对。不同期末即使相差不超过7天也不能改写。',
 输出='每个申报内符合上下文的同标签行，行号、金额和日期；缺额按无对应标签与近日期线索分开。',
 独立验收='重新读取原始包。非空且精确命中的每个位置与既有提取核对。缺失、空格、分部均不自动补齐。',
 完成条件='档号和字段完整，所有金额保留时间与来源边界。原件不能对齐单列，不能当作另一个独立来源。')
def needed(db):
    check(sha(PARENT)=='a3be174138ac144a07ec85b63f47fd5f4e2857e33438e6f1445940b56ec26f9b','原验收')
    pins={str(PARENT):sha(PARENT)}
    for n,k,_ in REG:
        p=L/(n+'.parquet');h=read(PARENT)['files'][p.name]
        check(sha(p)==h,'来源变化');pins[str(p)]=h
        db.read_parquet(str(p)).create_view(k)
    return pins
def extract(name,wanted,pins):
    p=RAW/'fsds'/(name+'.zip');probe=NUM/name/'回读.json'
    check(sha(probe)==read(NUM/'金额原件.json')['parts'][p.name],'原定位')
    h=read(probe)['source'];check(sha(p)==h,'原始包变动')
    pins[str(p)]=h;pins[str(probe)]=sha(probe)
    output=OUT/(name+'.json')
    digest=hashlib.sha256(repr(sorted(wanted.items())).encode()).hexdigest()
    if output.exists():
        old=read(output)
        check(old['data']==h and old['wanted']==digest and old['program']==sha(SCRIPT) and old['snapshot']==V and
          old['rows_sha']==hashlib.sha256(repr(old['rows']).encode()).hexdigest(),'断点')
        pins[str(output)]=sha(output)
        return old['rows']
    keys={k.encode() for k in wanted};found={};rows=[]
    with zipfile.ZipFile(p) as z:
        with z.open('sub.txt') as raw:
            for i,row in enumerate(csv.DictReader(io.TextIOWrapper(raw,encoding='utf-8-sig',newline=''),delimiter='\t'),2):
                acc=row['adsh']
                if acc not in wanted:continue
                check(acc not in found and (int(row['cik']),row['form'],row['filed'],i)==wanted[acc],'SUB')
                found[acc]=i
        check(set(found)==set(wanted),'申报缺失')
        with z.open('num.txt') as raw:
            header=raw.readline().decode('utf-8-sig').strip().split('\t')
            check(header[:9]==['adsh','tag','version','ddate','qtrs','uom','segments','coreg','value'],'NUM 字段')
            for i,line in enumerate(raw,2):
                if line[:20] not in keys:continue
                x=next(csv.reader([line.decode('utf-8')],delimiter='\t'))
                if x[1] not in ('GrossProfit','Assets') or x[5:8]!=['USD','',''] or not x[2].startswith('us-gaap/'):continue
                rows.append([x[0],x[1],x[2],x[3],x[4],x[8],i])
        check(i-1==read(probe)['counts']['examined'],'NUM记录数')
    save_new(output,dict(snapshot=V,program=sha(SCRIPT),data=h,wanted=digest,rows=rows,
       rows_sha=hashlib.sha256(repr(rows).encode()).hexdigest()))
    check(read(output)['rows']==rows,'回读')
    pins[str(output)]=sha(output)
    return rows
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=needed(db);q=db.execute
        by_package=defaultdict(dict);relevant=defaultdict(list)
        for p,acc,cik,form,day,line in q('select package_file,acc,cik,form,filed,sub_line from groupings').fetchall():
            by_package[Path(p).parent.name][acc]=(int(cik),form,day.replace('-',''),line)
        for i,(name,wanted) in enumerate(sorted(by_package.items()),1):
            for rec in extract(name,wanted,pins):
                relevant[rec[0],rec[1],rec[4]].append(rec)
            if i%5==0:print(i,len(by_package),flush=True)
        path=Path(tmp)/'amounts.csv'
        with path.open('w',newline='') as out:
            emit=csv.writer(out).writerow
            emit('acc idx field target revised ddate candidates amount_lines status'.split())
            for acc,idx,field,end,v,qtrs,flag in q('select acc,idx,field,reportperiod,revised,expected_qtrs,flag from amounts').fetchall():
                options=relevant[acc,field,qtrs]
                equals=[r for r in options if r[5] and Decimal(r[5])==Decimal(v)]
                nearby=[r for r in equals if abs((date.fromisoformat(end)-date.fromisoformat(r[3])).days)<=7]
                exact=[r for r in nearby if r[3]==end.replace('-','')]
                check((len(exact)==1)==(flag=='MATCH'),'金额不符')
                if exact:status='EXACT'
                elif nearby:status='NEAR_DATE_REVIEW'
                elif options:status='AMOUNT_REVIEW'
                else:status='TAG_CONTEXT_MISSING'
                selected=exact or nearby
                emit([acc,idx,field,end,v,selected[0][3] if len(selected)==1 else None,len(options),
                    ','.join(str(r[-1]) for r in selected),status])
        q('create temp table checked as select * from read_csv(?,header=true,all_varchar=true)',[str(path)])
        path.unlink()
        check(not q("""select * from checked c anti join locators l on l.acc=c.acc and l.field=c.field and l.idx=c.idx::bigint
             and c.amount_lines=l.num_line::varchar and l.compatible and l.aligned where c.status='EXACT'""").fetchall(),'NUM定位')
        stats=[list(x) for x in q('select status,count(*),count(distinct acc) from checked group by 1 order by 1').fetchall()]
        check(sum(x[1] for x in stats)==198,'范围')
        files=persist(db,Path(tmp),[('跨包金额','checked','acc,field,idx')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,policy=POLICY,
          files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
