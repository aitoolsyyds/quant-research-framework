"""Independent column scan of Forms 3/4/5 TSVs, without the SQL importer's date parser."""
from insider_term_dates import REPORT,OUT,INDEX,Z,TYPES,sha,read,check,guard,PLAN,RULE,V,M,Path,external_output_lock,save_new,Counter
import zipfile,io,csv,datetime
from functools import lru_cache
SCRIPT=Path(__file__)
CHECK=OUT/('独立逐季复算-'+sha(SCRIPT)[:16]+'.json')
@lru_cache(None)
def day(s):
    return datetime.datetime.strptime(s,'%d-%b-%Y').date()
def scan(f):
    reader=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),delimiter='\t',strict=True)
    h=next(reader);a=h.index('TRANS_DATE');b=h.index('DEEMED_EXECUTION_DATE')
    rows=explicit=missing=different=0
    for row in reader:
        if not row:continue
        if len(row)!=len(h):raise ValueError(('wrong width',reader.line_num))
        rows+=1
        if row[b]:
            explicit+=1
            effective=day(row[b])
            if row[a]:different+=day(row[a])!=effective
            else:missing+=1
    return rows,dict(deemed=explicit,no_trade_date=missing,distinct=different,unparsed=0)
def run():
    guard(OUT,4<<30)
    check(sha(REPORT)=='ed0acef87da09c46e2b1f509cedebd3eac3d3d1ffa5cf45e88dc4292ee3ee3e4','冻结回执')
    report=read(REPORT);summary=Counter();by_type={};verified={}
    check(report['plan']==sha(PLAN) and report['version']==RULE and report['snapshot']==V,'版本')
    for q,h in sorted(report['archives'].items()):
        guard(OUT,4<<30);src=Z/(q+'.zip')
        check(sha(src)==h,'季度原包')
        with zipfile.ZipFile(src) as z:
            for t in TYPES:
                key=q+'/'+t;p=OUT/key/'核对.json';r=read(p)
                check(sha(p)==report['files'][key] and sha(p.with_name('补充列.parquet'))==r['sha256'],'分区摘要')
                name,=[n for n in z.namelist() if Path(n).stem.upper()==t and n.lower().endswith(('.tsv','.txt'))]
                with z.open(name) as stream:rows,stats=scan(stream)
                check(r['rows']==rows and r['dates']==stats and r['binding']['member']==name,'复算 '+key)
                summary.update(stats);by_type.setdefault(t,Counter()).update(dict(rows=rows,**stats))
                verified[key]=dict(rows=rows,**stats)
        if len(verified)%40==0:print(q,len(verified),flush=True)
    check(len(verified)==166 and all(v==report['stats'][k] for k,v in summary.items()) and
        {t:d['rows'] for t,d in by_type.items()}==report['counts'],'合计')
    data=dict(program=sha(SCRIPT),plan=sha(PLAN),source=sha(REPORT),details=verified,
        totals={t:dict(v) for t,v in by_type.items()},eligible=False,applied=0)
    print(save_new(CHECK,data),data['totals'])
if __name__=='__main__':
    with external_output_lock(M/'交易原表独立复核.lock'):run()
