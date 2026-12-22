"""Independent SQL replay of SEC transaction ambiguity, including note references."""
from pathlib import Path
from collections import Counter
import tempfile,zipfile,shutil
from center import M,V,check,sha,read,guard,external_output_lock
from governance import PLAN,RULE
from normalize import connect,quote
from evidence import save_new
from insider_all_columns import INDEX,OUT,PREV,RESULT,TYPES,Z,REPORT,LEDGER
SCRIPT=Path(__file__)
DEST=OUT/('逐列独立复验-'+sha(SCRIPT)[:16])
PROOF=DEST/'独立复核.json'
def load(db,z,name,table,stage):
    p=stage/'raw.tsv'
    with z.open(name) as f,p.open('xb') as g:shutil.copyfileobj(f,g,4<<20)
    with p.open(encoding='utf-8-sig') as f:cols=f.readline().rstrip('\n\r').split('\t')
    check(len(set(cols))==len(cols) and all(n.replace('_','').isalnum() and n.isupper() for n in cols),'列')
    schema=','.join("'"+c+"':'VARCHAR'" for c in cols)
    db.execute(f"""create or replace temp table {table} as select * from read_csv(?,columns={{{schema}}},auto_detect=false,
        strict_mode=true,delim='\t',header=true,quote='"',escape='"',nullstr='__FC_MISSING_NONE_52__')""",[str(p)])
    p.unlink()
    return cols
def verify(db,z,q,t,a,r,stage):
    prior=PREV/q/t/'核对.json';base=INDEX/q/(t+'.parquet');extra=prior.with_name('补充列.parquet')
    check(sha(base)==a['sha256'] and sha(extra)==read(prior)['sha256'] and sha(prior)==read(REPORT)['files'][q+'/'+t],'索引')
    cols=load(db,z,a['member'],'raw_input',stage)
    check(cols==r['columns'] and a['member']==r['member'],'原表')
    sk=t+'_SK';keys='ACCESSION_NUMBER,'+sk
    db.read_parquet(str(base)).create_view('first_index',replace=True)
    db.read_parquet(str(extra)).create_view('second_index',replace=True)
    db.execute(f'create or replace temp view known as select * from first_index join second_index using({keys})')
    group=[n for n in db.sql('select * from known limit 0').columns if n!=sk]
    more=[n for n in cols if n not in group and n!=sk]
    check(len(more)==(6 if t=='DERIV_TRANS' else 4),'未预期列')
    p=stage/(t+'.parquet');select=keys+','+','.join(more)
    db.execute(f'copy (select {select} from raw_input order by {keys}) to ? (format parquet,compression zstd)',[str(p)])
    db.read_parquet(str(p)).create_view('third_index',replace=True)
    db.execute(f'create or replace temp view assembled as select * from known join third_index using({keys})')
    order=','.join(cols)
    count,unique=db.sql(f'select count(*),count(distinct ({keys})) from raw_input').fetchall()[0]
    check(count==unique==a['rows']==r['rows'],'原键')
    for left,right in [('raw_input','assembled'),('assembled','raw_input')]:
        check(not db.sql(f'select {order} from {left} except all select {order} from {right} limit 1').fetchall(),'全列差集 '+q+t)
    refs=','.join(c for c in cols if c.endswith('_FN'))
    db.execute(f"""create or replace temp table cites as
       select accession_number,skid,trim(unnest(string_split(ids,','))) fid from
        (select accession_number,{sk} skid,unnest([{refs}]) ids from raw_input) where ids<>''""")
    total,covered,missing=db.sql("""select count(*),count(distinct(c.accession_number,skid)),countif(n.footnote_id is null)
        from cites c left join note_source n on c.accession_number=n.accession_number and c.fid=n.footnote_id""").fetchall()[0]
    check(missing==0 and not r['issues'] and total==r['notes'].get('ref_OK',0) and covered==r['notes'].get('with_note',0),'脚注 '+q+t)
    fields=','.join(group)
    db.execute(f"""create or replace temp table multi as
       select min({sk}) old_first,count(*) old_n,list({sk}) ids,accession_number from known
       group by {fields} having count(*)>1""")
    db.execute(f"""create or replace temp table repeats as
       select old_first,old_n,accession_number,{sk},{','.join(more)} from third_index join
       (select old_first,old_n,accession_number,unnest(ids) as {sk} from multi) using({keys})""")
    # SQL source key is string typed. Group identifiers are the least raw row key, never an economic order.
    changes=','.join(f"if(count(distinct {col}) over g>1,'{col}',null)" for col in more)
    rows=db.sql(f"""select accession_number,{sk},old_first,old_n,min({sk}) over h,count(*) over h,
        concat_ws(',',{changes}) from repeats window g as (partition by accession_number,old_first),
        h as (partition by accession_number,old_first,{','.join(more)}) order by 1,2""").fetchall()
    check([[*x[:6],sorted(x[6].split(','))] for x in rows]==[[*x[:6],sorted(x[6].split(','))] for x in r['events']],'行号和原因 '+q+t)
    return dict(sha256=sha(p),fields=more,rows=count,refs=total,linked=covered,restored=len(rows),unresolved=sum(x[5]>1 for x in rows))
def quarter(db,q,h,idx,report):
    src=Z/(q+'.zip');m=INDEX/q/'manifest.json';p=OUT/(q+'.json')
    guard(DEST,4<<30)
    check(sha(src)==report['archives'][q] and sha(m)==idx['quarters'][q] and sha(p)==h,'绑定')
    manifest=read(m);a=read(p);folder=DEST/q
    binding=dict(program=sha(SCRIPT),archive=sha(src),index=sha(m),prior=h)
    if not folder.exists():
        with tempfile.TemporaryDirectory(dir=DEST) as tmp,zipfile.ZipFile(src) as z:
            stage=Path(tmp);name,=[n for n in z.namelist() if Path(n).name.upper()=='FOOTNOTES.TSV']
            cols=load(db,z,name,'note_source',stage)
            n,u,empty=db.sql("""select count(*),count(distinct(accession_number,footnote_id)),
                countif(trim(footnote_txt)='' or footnote_id='' or accession_number='') from note_source""").fetchall()[0]
            check(not empty and n==u==a['note_table']['OK']==a['note_table']['rows'],'脚注键')
            result={t:verify(db,z,q,t,manifest['tables'][t],a['results'][t],stage) for t in TYPES}
            save_new(stage/'核对.json',dict(binding=binding,details=result,footnotes=n,eligible=False))
            guard(DEST,4<<30);stage.rename(folder)
    f=folder/'核对.json';x=read(f)
    check(x['binding']==binding and not x['eligible'] and all(sha(folder/(t+'.parquet'))==x['details'][t]['sha256'] for t in TYPES),'复用')
    return x,sha(f)
def run():
    guard(DEST,4<<30);DEST.mkdir(exist_ok=True,parents=True)
    check(sha(RESULT)=='7f46eb60716dffcefbdce0ca329e1742fd1184ad416293e13f06a610cb2dc6d2','冻结原表')
    orig=read(RESULT);idx=read(LEDGER);prior=read(REPORT)
    check(orig['source']==sha(REPORT) and sha(OUT/'规则与范围.json')==orig['binding'] and
          sha(LEDGER)==read(OUT/'规则与范围.json')['ledger'] and sha(PLAN)==orig['plan'],'版本')
    parts={};totals=Counter()
    with connect() as db:
        for q,h in sorted(orig['partitions'].items()):
            item,parts[q]=quarter(db,q,h,idx,prior)
            totals['notes']+=item['footnotes']
            for x in item['details'].values():
                totals.update({n:x[n] for n in ('rows','refs','linked','restored','unresolved')})
            if len(parts)%10==0:print(q,len(parts),totals['rows'],flush=True)
    check(len(parts)==83 and totals==Counter(notes=9493188,rows=10111543,refs=14161600,linked=7370972,restored=64150,unresolved=39208),'分母')
    print(save_new(PROOF,dict(plan=sha(PLAN),version=RULE,snapshot=V,source=sha(RESULT),script=sha(SCRIPT),totals=dict(totals),
        parts=parts,eligible=False,applied=0)),totals,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'内部人全列复验.lock'):run()
