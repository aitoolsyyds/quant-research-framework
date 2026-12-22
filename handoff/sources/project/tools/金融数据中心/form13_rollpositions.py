"""Recheck every filing of each affected manager, retaining old and new SEC index timestamps."""
import csv,tempfile
from collections import defaultdict,Counter
from datetime import date,datetime,timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from center import M,V,read,check,guard,sha,external_output_lock
from evidence import acquisition,save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from quote_check import checked_manifest
from form13_direct import DAY,raw_path
from form13_positions import POLICY as BASE,source,verify_file,extract,OUT as POS
from form13_versions import OUT as VERS
from form13_match import OUT as PRIOR,verify_master,prepare,compare
from form13_rollforward import JOBS,TAG
from form13_increment import OUT as INC,receipt,scope,SOURCE2,SCAN
SCRIPT=Path(__file__)
OUT=WORK/'季度异动原件逐键'/sha(SCRIPT)[:16]/INC.parent.name
OLD=POS/('原件回查-'+TAG+'.json')
HISTORY=VERS/TAG/'申报.json'
POLICY=dict(BASE,范围='2026 年三季度新版 SEC 索引涉及的全部管理人和全部修订，原包引用不替换。',
 判断规则='每家管理人全量回放。以原件头部纽约时间生成 UTC 核对列；保留两版索引，任何差异限制整组，不授予时点资格。',
 输出='全部版本逐键诊断、候选时点与证据差异。保留修订前后记录，不能直接累加。')
def resources():
    jobs=scope()
    extra=read(INC/'原件.json')
    check(sha(INC/'原件.json')=='2a16c0206d9d1dd0f34bffa5e865ba9d5d20686a159746a90267a7d03987ab4c'
       and extra['manifest']==sha(INC/'范围.json') and read(INC/'范围.json')['tasks']==jobs,'增量')
    check(sha(OLD)=='74b36399f55326e1bd75212e4c26cc7406961f5416e5b55917ece929120f1378'
      and sha(HISTORY)=='9da4e71ba53d8595373753c92539b4831cc313246c6c30b10e9a5f7aad80730a','旧版本')
    touched=read(SOURCE2)['touched']
    changed=[r for r in read(SCAN/'本期.json') if r['cik'] in touched]
    known={r['accession']:r for r in read(JOBS)['tasks'] if r['cik'] in touched}
    check(len(changed)==len(known)+len(jobs)==53,'受影响申报')
    rows=[];payloads={};times={};refs={}
    index_hash=sha(JOBS)
    for r in changed:
        a=r['accession']
        if a in known:
            j=known[a]
            f=source(j)
            info=verify_file(j,index_hash)
        else:
            j=r
            f=receipt(r)
            doc=read(f)
            check(doc['job']==j and sha(f)==extra['refs'][f.name] and doc['manifest']==extra['manifest'],'原件')
            info=doc['result']
        raw=raw_path(j)
        check(info['raw']==sha(raw) and info['metadata']==sha(raw.with_suffix('.txt.json'))
              and r['bytes']==raw.stat().st_size and all(r[key]==j[key] for key in ['cik','form','filed','accession']),'版本变更')
        utc=datetime.strptime(info['facts']['accepted_raw'],'%Y%m%d%H%M%S').replace(tzinfo=ZoneInfo('America/New_York')).astimezone(timezone.utc)
        offset=(utc-datetime.fromisoformat(r['stamp'])).total_seconds()
        times[a]=dict(cik=r['cik'],original=known[a]['stamp'] if a in known else None,
                     current=r['stamp'],header=utc.isoformat(),difference=offset,eligible=False)
        rows.append(dict(r,stamp=utc.isoformat()))
        payloads[a]=info
        refs[a]=dict(file=str(f),sha256=sha(f),raw=info['raw'],meta=info['metadata'])
    check(len(refs)==len(rows) and {r['cik'] for r in rows}==set(touched),'范围')
    proof=acquisition()['tables']
    ref=read(PRIOR/'规则与范围.json')
    check(proof['holdings']==ref['source'] and ref['program']==sha(SCRIPT.with_name('form13_match.py')),'输入')
    selected=[k for k in checked_manifest('holdings',proof) if 'year='+DAY[:4]+'/' in k]
    cfg=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),policy=POLICY,
        original=sha(OLD),archive=sha(SOURCE2),increment=sha(INC/'原件.json'),identity=ref['identity'],files=selected,
        refs=refs,times=times,people=touched,eligible=False)
    return rows,payloads,cfg
def build(folder,rows,payloads,inputs):
    linefile=folder/'source.csv'
    names='accession_number ordinal cusip titleofclass value sshprnamt sshprnamttype putcall othermanager discretion'.split()
    columns='accession_number cik submissiontype report_day cover_day filed accepted_utc usd_factor sum_check reporttype isconfidentialomitted isamendment amendmenttype positions raw_value raw_units'.split()
    headers=[]
    with linefile.open('x',encoding='utf-8',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(names)
        for row in rows:
            info=payloads[row['accession']]
            headers.append(extract(row,info,writer))
    with connect() as db:
        check(verify_master(db)==inputs['identity'],'identity changed')
        schema=','.join("'"+c+"':'VARCHAR'" for c in names)
        db.execute("""copy (select * from read_csv(?,header=true,delim=',',quote='"',escape='"',
                nullstr='__NO_NULL_712__',strict_mode=true,auto_detect=false,columns={"""+schema+
                """})) to ? (format parquet,compression zstd)""",[str(linefile),str(folder/'INFOTABLE.parquet')])
        types=dict(report_day='date',cover_day='date',filed='date',usd_factor='int',positions='bigint',raw_value='decimal(38,0)',raw_units='decimal(38,0)')
        db.execute('create temp table heading ('+','.join(c+' '+types.get(c,'varchar') for c in columns)+')')
        db.executemany('insert into heading values ('+','.join('?' for _ in columns)+')',headers)
        db.execute('copy heading to ? (format parquet,compression zstd)',[str(folder/'报告.parquet')])
        db.read_parquet(inputs['files'],hive_partitioning=False).create_view('detail')
        db.execute("""create temp view holdings as select h.* from detail h semi join
             (select distinct m.investorid from managers m join heading using(cik)) using(investorid)""")
        prepare(db,folder,date.fromisoformat(DAY))
        evidence=compare(db,folder)
        check(evidence['source']==sum(h[-3] for h in headers),'XML population')
        check(not db.execute("""with rec as (select accession_number,count(*) n,count(distinct ordinal) ids,
               min(ordinal::int) lo,max(ordinal::int) hi,sum(value::decimal(38,0)) cash,sum(sshprnamt::decimal(38,0)) qty
               from info group by 1) select 1 from reports full join rec using(accession_number)
               where n is distinct from positions or n<>ids or n<>hi or lo<>1 or cash<>raw_value or qty<>raw_units limit 1""").fetchall(),'position conservation')
        check(not db.execute("""select 1 from output where securitytype is not null and accession_number is not null and
            (vendor_groups<>1 or source_groups<>1 or cash_delta is distinct from sec_cash-vendor_cash
             or unit_delta is distinct from sec_units-vendor_units) limit 1""").fetchall(),'delta')
    linefile.unlink()
    return evidence

def run():
    guard(OUT,5<<30)
    rows,data,cfg=resources()
    OUT.mkdir(parents=True,exist_ok=True)
    binding=save_new(OUT/'范围.json',cfg)
    target=OUT/'全版本'
    if not target.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as temp:
            path=Path(temp)
            stats=build(path,rows,data,cfg)
            files={p.name:sha(p) for p in path.glob('*.parquet')}
            check(stats['vendor']==sum(x['count'] for x in cfg['people'].values())==17709 and
                files['逐键.parquet']==stats['sha256'],'管理人分母')
            save_new(path/'原件核对.json',dict(stats=stats,files=files,binding=binding,eligible=False))
            path.rename(target)
    doc=read(target/'原件核对.json')
    check(doc['binding']==binding and all(sha(target/n)==h for n,h in doc['files'].items()),'复用')
    print(sha(target/'原件核对.json'),{k:v for k,v in doc['stats'].items() if k!='status'},
          {k:t['difference'] for k,t in cfg['times'].items() if t['difference']})
if __name__=='__main__':
    with external_output_lock(M/'增量逐键.lock'):run()
