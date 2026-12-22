"""Count every Q4 master-index row, then match missing-coverage event days by issuer, filing date and form."""
from collections import Counter
from datetime import date
from pathlib import Path
import re
import tempfile
import zipfile

from center import M,V,guard,external_output_lock,check,read,sha
from evidence import save_new
from event_quarter import source
from event_sources import candidate
from event_impact import OUT as IMPACT
from event_reconcile import OUT as PAIRS
from event_verify import OUT as CHECKED
from governance import WORK,RULE,PLAN
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'公司事件季度线索'/sha(SCRIPT)[:16]
def load():
    package=source('2026-QTR4',False)
    with zipfile.ZipFile(package) as z:
        raw=z.read('master.idx').splitlines()
    check(raw[9]==b'CIK|Company Name|Form Type|Date Filed|Filename' and raw[10].startswith(b'---'),'index schema')
    records=[]
    for line,payload in enumerate(raw[11:],12):
        cik,name,form,day,path=payload.decode('latin-1').split('|')
        check(cik.isdigit() and len(cik)<=10 and name and form and
            date(2026,10,1)<=date.fromisoformat(day)<=date(2026,12,31) and
            re.fullmatch(r'edgar/data/'+cik+r'/\d{10}-\d{2}-\d{6}\.txt',path),'index line')
        records.append((line,cik.zfill(10),name,form,day,path.split('/')[-1][:-4],path,candidate(form)))
    return package,records

def run():
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    package,records=load()
    proof=CHECKED/'公司事件核验.json'
    prev=read(proof)
    dest=IMPACT/'全年份/事件影响.parquet'
    strict=IMPACT/'更正影响.json'
    check(prev['plan']==sha(PLAN) and prev['impact']==sha(strict) and read(strict)['detail']==sha(dest.parent/'回读.json')
        and sha(dest)==read(dest.parent/'回读.json')['file'],'impact reference')
    rule=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),prior=sha(proof),
        policy=read(PAIRS/'范围.json')['policy'],source=sha(package),source_ref=sha(package.parent/'原始来源.json'),
        form_rule=sha(SCRIPT.with_name('event_sources.py')),
        scope='覆盖整个季度总索引。对归档覆盖外的证券日单列同日所有表单，不据主索引推断项目或接收时刻。',
        official='https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data'))
    folder=OUT/'索引'
    with connect() as db:
        if not folder.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as t:
                paths=Path(t)
                with zipfile.ZipFile(package) as z:
                    (paths/'master.idx').write_bytes(z.read('master.idx'))
                db.execute("""create temp table idx as select row_number() over()::bigint+11 as ordinal,
                    lpad(column0,10,'0') as cik,column1 as name,column2 as form,column3 as filed,
                    right(left(column4,length(column4)-4),20) as accession,column4 as path from read_csv(?,delim='|',
                    header=false,skip=11,auto_detect=false,columns={'column0':'VARCHAR','column1':'VARCHAR','column2':'VARCHAR',
                    'column3':'VARCHAR','column4':'VARCHAR'},encoding='latin-1',quote='',parallel=false)""",[str(paths/'master.idx')])
                db.execute("create temp table relevant(form varchar primary key)")
                db.executemany("insert into relevant values (?)",[(f,) for f in sorted({r[3] for r in records if r[-1]})])
                db.execute("""copy (select *,form in (select form from relevant) as tracked from idx)
                    to ? (format parquet,compression zstd)""",[str(paths/'quarter.parquet')])
                db.read_parquet(str(dest)).create_view('impact')
                db.execute("""copy (select i.ticker,i.cik,i.date,i.eventcodes,i.security_id,i.link_state,i.window_state,
                    count(q.ordinal) matched_rows,count(distinct q.accession) accession_count,
                    count(distinct q.accession) filter(where q.form in (select form from relevant)) as related,
                    count(distinct q.accession) filter(where q.form in ('8-K','8-K/A')) as form8k,
                    cast(null as timestamptz) vendor_available_at,false eligible
                    from (select * from impact where archive_gap) i left join idx q on i.cik=q.cik and i.date=q.filed
                    group by all) to ? (format parquet,compression zstd)""",[str(paths/'gap.parquet')])
                (paths/'master.idx').unlink()
                save_new(paths/'回读.json',dict(rule=rule,files={f.name:sha(f) for f in paths.glob('*.parquet')}))
                paths.rename(folder)
        info=read(folder/'回读.json')
        check(info['rule']==rule and all(sha(folder/k)==h for k,h in info['files'].items()),'quarter hash')
        for p in folder.glob('*.parquet'):
            db.read_parquet(str(p)).create_view(p.stem)
        check(db.sql('select * from quarter order by ordinal').fetchall()==records,'complete master index')
        totals=db.sql("""select count(*),countif(accession_count>0),countif(related>0),countif(form8k>0),
             countif(related=0),countif(eligible or vendor_available_at is not null) from gap""").fetchall()[0]
        check(totals[0]==prev['coverage']['outside_keys'] and totals[-1]==0,'missing date coverage')
        result=dict(rows=len(records),selected=sum(r[-1] for r in records),first=min(r[4] for r in records),
                    last=max(r[4] for r in records),rows_outside=totals[0],any_form=totals[1],relevant=totals[2],with_8k=totals[3],
                    unlinked=totals[4])
        print(save_new(OUT/'季度核对.json',dict(rule=rule,source=sha(folder/'回读.json'),counts=result,eligible=False)),result)

if __name__=='__main__':
    with external_output_lock(M/'季度索引核对.lock'):
        run()
