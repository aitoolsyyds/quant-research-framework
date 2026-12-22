"""Direct ZIP check for the first, last and representative quarterly statements plus numeric line replay."""
import csv,zipfile,sys
from io import TextIOWrapper
from center import M,V,guard,check,read,sha,external_output_lock,Path
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from research_gp_presentation import INDEX,OUT as P,PRE,NUMBER,VERSION,BATCH,archive,audit,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='Python独立复核首尾及含OLED的季度。只对回读的原件报告结果，不向其他分区推断。')
def verify(k):
    cfg=read(INDEX);r=audit(k,cfg);raw=archive(k)
    check(sha(raw)==r['archive'],'原件变化')
    with connect() as db,zipfile.ZipFile(raw) as z:
        loc=BATCH/'申报定位.parquet'
        check(sha(loc)==cfg['source'][str(loc)],'范围')
        targets=dict(db.execute("""select distinct adsh,period from read_parquet(?) where package=? and
            used_count>0 and via='SEC_ID'""",[str(loc),k]).fetchall())
        check(len(targets)==r['counts'][0],'原件数量')
        concepts=set();stats={}
        for file,table,fields in [('pre','列报',PRE),('num','原数',NUMBER)]:
            expected=iter(db.execute('select * from read_parquet(?) order by ordinality',[str(P/k/(table+'.parquet'))]).fetchall())
            n=0
            with z.open(file+'.txt') as f,TextIOWrapper(f,encoding='utf-8-sig',newline='') as src:
                rows=csv.reader(src,dialect='excel-tab',strict=True)
                check(next(rows)==fields,'表头')
                for i,row in enumerate(rows,1):
                    if len(row)!=10:raise ValueError('数据行')
                    a=row[0]
                    if a not in targets:continue
                    if file=='pre':
                        if row[3] not in ('IS','CI'):continue
                        concepts.add((a,row[6],row[7]))
                        observed=tuple(row)+(i,targets[a])
                    else:
                        if row[4] not in ('1','4') or row[6] or row[7] or row[3]!=targets[a] or (a,row[1],row[2]) not in concepts:continue
                        observed=tuple(row)+(i,)
                    check(observed==next(expected,None),'原件行')
                    n+=1
            check(next(expected,None) is None and i==r[file][1],'未读完')
            stats[file]=[i,n]
    return dict(program=sha(SCRIPT),policy=POLICY,source=sha(P/k/'回读.json'),binding=sha(INDEX),snapshot=V,
        manual=VERSION,version=RULE,plan=sha(PLAN),key=k,stats=stats,eligible=False,applied=0)
if __name__=='__main__':
    with external_output_lock(M/'财报列报抽验.lock'):
        guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
        for k in sys.argv[1:] or ['2013q3','2025q3','2025q4']:
            check(k in read(INDEX)['targets'],'分区')
            d=verify(k);p=OUT/(k+'.json')
            print(k,save_new(p,d),d['stats'],flush=True);check(read(p)==d,'复核读回')
