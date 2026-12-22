"""Validate EDGAR chronology discrepancies against literal SEC headers and a separate SQL timeline."""
from pathlib import Path
from datetime import datetime
import re
import sys
import tempfile
import json
from zoneinfo import ZoneInfo
import zipfile
from center import M,V,read,guard,check,sha,external_output_lock
from event_coverage import OUT as HISTORY
from event_revision import settings
from event_revision_check import OUT as LINKED
from evidence import save_new
from filing_history import fetch
from form13_direct import OUT as HR,RAW
from governance import WORK,PLAN,RULE
from normalize import connect
from sec_clock import OUT as CLOCK,SCRIPT as COMPARATOR
from sec_snapshot import PACKAGE

SCRIPT=Path(__file__)
OUT=WORK/'SEC接收时间独立核验'/sha(SCRIPT)[:16]
TESTS=[["0001898416","0001171843-23-007118"],["0001836242","0001213900-25-093086"],["0000733590","0001010549-19-000162"],["0000763563","0001171843-19-001153"],["0001018724","0001193125-04-122852"],["0000796343","0001104659-04-017178"]]
def direct(z,cik,acc):
    k='CIK'+cik+'.json'
    first=json.loads(z.read(k))['filings']
    result=[]
    for m in [k]+[f['name'] for f in first['files']]:
        cols=first['recent'] if m==k else json.loads(z.read(m))
        for idx,id_ in enumerate(cols['accessionNumber']):
            if id_==acc:
                result.append([cols[c][idx] for c in ['form','filingDate','acceptanceDateTime']])
    check(len(result)==1,'nonunique control')
    return result[0]

def samples(cfg,online):
    out=[]
    with zipfile.ZipFile(cfg['reference']['path']) as old,zipfile.ZipFile(PACKAGE) as new:
        for c,a in TESTS:
            l=direct(old,c,a)
            r=direct(new,c,a)
            rel=str(int(c))+'/'+a.replace('-','')+'/'+a+'.txt'
            p=RAW/rel
            if not p.exists():
                check(online,'missing sample')
                fetch(rel)
            meta=read(p.with_suffix('.txt.json'))
            check(sha(p)==meta['sha256'] and meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and
                p.stat().st_size==meta['bytes'],'original')
            content=p.read_bytes()
            head,tail=content.split(b'</SEC-HEADER>',1)
            check(b'<DOCUMENT>' in tail and b'</SEC-DOCUMENT>' in tail,'complete SEC response')
            def one(field):
                result,=re.findall(field,head,re.M)
                return result.decode('ascii').strip()
            check(one(br'^ACCESSION NUMBER:\s+([\d-]+)')==a and one(br'^\s*CENTRAL INDEX KEY:\s+(\d{10})')==c,'issuer')
            raw=one(br'^<ACCEPTANCE-DATETIME>(\d{14})')
            check(l[:2]==r[:2]==[one(br'^CONFORMED SUBMISSION TYPE:\s+([^\n]+)'),
                 datetime.strptime(one(br'^FILED AS OF DATE:\s+(\d{8})'),'%Y%m%d').date().isoformat()],'filing')
            def matches(stamp):
                return datetime.fromisoformat(stamp).astimezone(ZoneInfo('America/New_York')).strftime('%Y%m%d%H%M%S')==raw
            out.append(dict(cik=c,accession=a,form=l[0],day=l[1],header=raw,previous=l[2],current=r[2],
              previous_matches_NY=matches(l[2]),current_matches_NY=matches(r[2]),path=str(p),digest=sha(p),
              proof=sha(p.with_suffix('.txt.json')),url=meta['url']))
    check(sum(s['previous']==s['current'] for s in out)==2 and len(out)==6,'date regression')
    return out

def run(online):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=settings(True)[1]
    p=CLOCK/'时点变化.json'
    src=read(p)
    check(src['rule']==sha(CLOCK/'规则.json') and read(CLOCK/'规则.json')['program']==sha(COMPARATOR) and
          read(CLOCK/'规则.json')['prior']==sha(LINKED/'补证回查.json'),'version binding')
    files=[]
    for k,h in src['parts'].items():
        ref=CLOCK/k/'回读.json'
        fp=ref.parent/'differences.parquet'
        check(sha(ref)==h and read(ref)['rule']==src['rule'] and sha(fp)==read(ref)['file'],'time partition')
        files.append(str(fp))
    cases=samples(cfg,online)
    before=HISTORY/'两版差异/回读.json'
    check(sha(before)==read(LINKED/'范围.json')['bindings'][str(before)],'event changes')
    rule=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,clock=sha(p),prior=sha(before),
            jobs=sha(HR/'申报目标.json'),policy=read(CLOCK/'规则.json')['policy'],samples=cases,
            sample_rule='冬夏两季的 8-K 与 6-K 各取一份小型原件，再取两份未变化的旧报作为原始时间对照。仅交叉核时区假设，不外推。'))
    with connect() as db:
        db.execute("set timezone='UTC'")
        db.read_parquet(files,hive_partitioning=False).create_view('diff')
        for key in ('changes','refreshed'):
            file=before.parent/(key+'.parquet')
            check(sha(file)==read(before)['files'][file.name],'upstream file')
            db.read_parquet(str(file)).create_view(key)
        q=lambda sql:db.sql(sql).fetchall()
        counts=src['counts']
        check(sum(v for k,v in counts.items() if k.isupper() and k!='SAME')==q('select count(*) from diff')[0][0],'delta count')
        check(not q("select 1 from diff group by cik,accession having count(*)>1 limit 1"),'delta duplicates')
        db.execute("""create temp table restricted as select *,cast(stamp_old as timestamptz) prior_at,
            cast(stamp_new as timestamptz) current_at, 'E' as quality, false eligible, null::timestamptz vendor_available
            from diff where state='SHIFT'""")
        check(not q("""select 1 from restricted where seconds::bigint<>date_diff('second',prior_at,current_at)
          or ny_wall::boolean is distinct from ((prior_at at time zone 'America/New_York')=(current_at at time zone 'UTC'))
          or day_change::boolean is distinct from (prior_at::date<>current_at::date) limit 1"""),'UTC independent check')
        check(not q("""select 1 from changes c left join restricted r on c.cik=r.cik and c.accessionNumber=r.accession
            where c.previous_accepted<>c.new_accepted and (c.previous_accepted is distinct from r.stamp_old or
            c.new_accepted is distinct from r.stamp_new) limit 1"""),'event exceptions')
        db.execute('create temp table targets(cik varchar,accession varchar)')
        db.executemany('insert into targets values (?,?)',[(j['cik'],j['accession']) for j in read(HR/'申报目标.json')['tasks']])
        header=[list(v) for v in q("""select form_old,count(*),count(distinct cik),countif(ny_wall::boolean),countif(day_change::boolean)
              from restricted group by 1 order by 1""")]
        n,entities,ids,wall,days=q("""select count(*),count(distinct cik),count(distinct accession),
              countif(ny_wall::boolean),countif(day_change::boolean) from restricted""")[0]
        check(n==counts['SHIFT']==sum(g[1] for g in header),'groups')
        impacted=q("""select count(*) from refreshed r semi join changes c on c.cik=r.cik and c.old_filed=r.date
              and c.new_accepted<>c.previous_accepted""")[0][0]
        positions=q('select count(*) from targets semi join restricted using(cik,accession)')[0][0]
        gaps=q("select count(*) from changes where previous_accepted<>new_accepted")[0][0]
        forms=q("""select countif(form_old like '13F%'), countif(form_old in ('10-K','10-K/A','10-Q','10-Q/A')),
                  countif(form_old in ('3','3/A','4','4/A','5','5/A')) from restricted""")[0]
        shift={str(k):v for k,v in q("select seconds,count(*) from restricted group by 1")}
        summary=dict(rows=n,ciks=entities,accessions=ids,ny_wall=wall,day_changes=days,events=gaps,linked_events=impacted,
              hr_keys=positions,all13f=forms[0],annual_quarterly=forms[1],insider_forms=forms[2],seconds=shift)
        d=OUT/'隔离'
        if not d.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as t:
                path=Path(t)/'接收时点冲突.parquet'
                db.execute('copy restricted to ? (format parquet,compression zstd)',[str(path)])
                save_new(path.parent/'回读.json',dict(rule=rule,table=sha(path)))
                path.parent.rename(d)
        file=d/'接收时点冲突.parquet'
        check(read(d/'回读.json')==dict(rule=rule,table=sha(file)),'conflict file')
        db.read_parquet(str(file)).create_view('saved')
        for a,b in [('restricted','saved'),('saved','restricted')]:
            check(not q(f'select * from {a} except all select * from {b} limit 1'),'conflict preservation')
        print(save_new(OUT/'时点核验.json',dict(rule=rule,table=sha(d/'回读.json'),summary=summary,forms=header,eligible=False,
            original_matches=[sum(r[n] for r in cases) for n in ('previous_matches_NY','current_matches_NY')],
            limits='两个版本均留存，冲突键全部隔离。样本仅验证头中数值与纽约时区假设，不证明首次公开、供应商实际可见时间或全量修正。')),summary)

if __name__=='__main__':
    with external_output_lock(M/'SEC申报时钟.lock'):
        check(sys.argv[1:] in ([],['--fetch']),'mode')
        run('--fetch' in sys.argv)
