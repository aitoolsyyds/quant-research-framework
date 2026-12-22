"""Resolve only the SEC receipt clock of a disputed accession. This cannot grant research use."""
from collections import Counter
from datetime import datetime
from pathlib import Path
import sys
import time
from urllib.error import URLError

from center import M,V,guard,read,sha,check,external_output_lock,now
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from asof_evidence import load_events
from filing_time import OUT as EVENTS,POLICY as BASE
from fiscal_period_coverage import OUT as PRIOR,scope,full_check
from fiscal_headers import location,validate,fetch,NY
from fiscal_header_check import judge,tests
from sec_clock_replay import OUT as DISPUTES

SCRIPT=Path(__file__)
OUT=WORK/'双时间冲突原件'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='对时序中每个跨包冲突键重新查原件。仅确定原始申报接收的秒值，不能代填可用时间。',
 范围='定期财报及管理人时序与全部跨包时点争议的交集，逐项保留冲突原文和两种申报类型。',
 输入='申报时序、两版差异、定期核对、原始 SEC 或 IMS 申报头与必要完整原文。',
 输出='按 CIK 及申报号定位的原件、时区、时钟判别、待核原因及候选接收时间。',
 判断规则='先复查两边表单、登记日、报告期、申报号和主体。原件唯一秒值与来源之一精确相符且夏令时无歧义才提出接收时刻。',
 核验依据='复查下载凭证、原始字段和申报头原件。SEC 资料同源。',
 独立验收='逐项比较 XML 式标签提取与行读取，原件反推的 UTC 对照索引中哪一版吻合。原始完整文本另核。',
 修复边界='仅保存候选。禁止自动覆盖已登记的 SEC 时间，缺原时刻不填。公开及供应商到达仍缺。' )

def manifest(db):
    load_events(db)
    source=DISPUTES/'隔离/接收时点冲突.parquet'
    check(sha(source)==read(source.parent/'回读.json')['table'],'clock digest')
    db.read_parquet(str(source)).create_view('conflicts')
    rows=db.sql("""select e.family,e.cik,e.accession,d.form_old,d.form_new,d.filed_old,d.filed_new,
         e.disputed_old,e.disputed_new,e.report_raw,e.raw_time from filing_events e
         join conflicts d using(cik,accession) where e.clock_conflict
         order by e.family,e.cik,e.accession""").fetchall()
    baseline=read(PRIOR/'范围.json')
    check(baseline==scope(),'fiscal scope')
    doc,=[p for p in PRIOR.glob('定期核对-*.json') if not read(p)['waiting']]
    done=read(doc)
    check(sha(PRIOR/'范围.json')==done['binding'] and set(done['records'])==set(baseline['items']),'header coverage')
    jobs={}
    for family,*row in rows:
        j=dict(zip('cik acc form_old form_new filed_old filed_new old new'.split(),row[:8],strict=True))
        k=j['cik']+'-'+j['acc']
        check(k not in jobs and row[8] and row[9] in (j['old'],j['new']),'unique identity')
        if family=='FISCAL':
            check(baseline['items'][k]['job']==j and baseline['items'][k]['period']==row[8],'prior origin')
        jobs[k]=dict(job=j,period=row[8],stamp=row[9],family=family,receipt=done['records'].get(k))
    check({k for k,v in jobs.items() if v['family']=='FISCAL'}==set(done['records']) and
          len(jobs)==db.sql('select count(*) from filing_events where clock_conflict').fetchall()[0][0],'complete')
    return dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,prior=sha(doc),policy=POLICY,
                events=sha(EVENTS/'全量时序.json'),jobs=jobs)

def confirm(k,row):
    job=row['job']
    prior=None
    if row['receipt']:
        file=PRIOR/'逐件'/(k+'.json')
        prior=read(file)['evidence']
        check(sha(file)==row['receipt'] and read(file)['key']==k,'prior')
    if prior and prior['kind']=='full':
        info=full_check(Path(prior['path']),job,row['period'])
        check(info==prior,'full replay')
        clocks=[info['clock']] if info['clock'] else []
    else:
        path,_,_=location(job)
        raw=validate(job)
        label,fields=judge(job,path.read_bytes())
        check(label==raw['status'] and fields[b'PERIOD']==raw['periods']==[row['period'].replace('-','')],'readback')
        clocks=raw['acceptance']
        info=dict(kind='header',path=str(path),file=raw['file'],meta=raw['metadata'],clock=clocks,status=label)
        check(not prior or info==prior,'header interpretation')
    proposed=None
    if info['status'] in ('OLD_NY','NEW_NY'):
        local,=clocks
        wall=datetime.strptime(local,'%Y%m%d%H%M%S')
        candidate=wall.replace(tzinfo=NY)
        check(candidate.utcoffset()==wall.replace(tzinfo=NY,fold=1).utcoffset(),'ambiguous')
        source=job[info['status'][:3].lower()]
        check(candidate==datetime.fromisoformat(source),'instant check')
        proposed=source
    return dict(**info,proposed_sec=proposed,changed=bool(proposed and proposed!=row['stamp']),
                known_from=None,public_at=None,vendor_at=None,eligible=False)

def run(online):
    guard(OUT)
    tests()
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db:
        cfg=manifest(db)
    binding=save_new(OUT/'范围.json',cfg)
    records={}
    for k,row in cfg['jobs'].items():
        if not row['receipt'] and not location(row['job'])[0].exists():
            check(online and row['family']=='MANAGER','missing header '+k)
            try:
                fetch(row['job'])
            except (URLError,TimeoutError,ConnectionError,ValueError) as e:
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),rule=binding,
                       error=type(e).__name__,http=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After')))
                raise
        records[k]=confirm(k,row)
    totals={}
    for family in ('FISCAL','MANAGER'):
        docs=[v for k,v in records.items() if cfg['jobs'][k]['family']==family]
        totals[family]=dict(states=dict(Counter(d['status'] for d in docs)),changed=sum(d['changed'] for d in docs))
    check(sha(SCRIPT)==cfg['program'] and sha(EVENTS/'全量时序.json')==cfg['events'],'binding drift')
    path=OUT/'原件复读.json'
    print(path,save_new(path,dict(binding=binding,records=records,totals=totals,eligible=False)),totals)

if __name__=='__main__':
    check(sys.argv[1:] in ([],['--fetch']),'command')
    with external_output_lock(M/'历史定期报表.lock'),external_output_lock(M/'早期申报原件.lock'):
        run('--fetch' in sys.argv)
