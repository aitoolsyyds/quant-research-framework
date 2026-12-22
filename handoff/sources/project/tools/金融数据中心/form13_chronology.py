"""Reconcile 13F filing dates and actual NY acceptance dates without discarding date exceptions."""
from collections import Counter
import csv
from datetime import date,datetime
import hashlib
import io
import json
from pathlib import Path
import re
import tempfile
from xml.etree import ElementTree as ET
from zoneinfo import ZoneInfo

from center import M,V,guard,read,sha,external_output_lock,check
from evidence import save_new
from form13_availability import filings,OUT as TIMES
from form13_direct import OUT as DIRECT,raw_path,DAY,RAW
from form13_original import field
from form13_positions import extract,POLICY
from governance import WORK,PLAN,RULE
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'机构登记与接收日'/sha(SCRIPT)[:16]
NY=ZoneInfo('America/New_York')
GUIDE=dict(POLICY)
GUIDE.update({
'目标':'从冻结的全部机构申报索引复核 SEC 表单登记日与纽约当地接收日的相对顺序。',
'范围':'索引中所有历史表单及通知，另对未有批量包季度的接收日晚于登记日的原件逐一复核。',
'判断规则':'原登记日保留为日期。接收瞬间按 SEC 索引 UTC 转纽约当地日并用原件秒值检查。不得以登记日推断此前可以看到该文件。',
'输出':'每份表单的原时刻、登记日、时区、日期差、原始索引位置。反向例外单列，已具备原件时重验数字和原始时间，保持隔离。',
'异常分类':'同日、先接收后登记、登记日在先、时点缺失分开。修订、零金额、零份额及内容差异不自动修复。',
'核验依据':'逐项对照 SEC submissions、原件头和申报附件。两者同源，均不证明供应商到达。',
'独立验收':'SQL 和 Python ZoneInfo 按原 UTC 独立转时区，验证日界、夏令时、修订和无法解析反例，文书头与两种 XML 解析逐项核对。',
'修复方法':'按申报号核实修订、变更日与原始版本。保留可读明细，按时点隔离。原始记录不改。',
'失败恢复':'只读已完整保存的原件，无网络操作。按索引和输入哈希保存独立增量，不替换既有分片。'})

def offset(stamp,day):
    issued=date.fromisoformat(day)
    instant=datetime.fromisoformat(stamp)
    check(instant.tzinfo is not None,'timezone missing')
    return (instant.astimezone(NY).date()-issued).days

def index(db):
    scope=filings(db)
    policy=TIMES/'规则与范围.json'
    tasks=DIRECT/'申报目标.json'
    check(read(policy)['scope']==scope and read(tasks)['timing']==sha(policy)
       and read(tasks)['plan']==sha(PLAN) and read(tasks)['quarter']==DAY,'source')
    for stamp,day,expected in [('2026-11-23T13:42:00Z','2026-11-19',4),('2026-07-01T04:30:00Z','2026-07-01',0),
        ('2026-01-01T04:30:00Z','2026-01-01',-1),('2026-03-08T07:01:00Z','2026-03-08',0)]:
        check(offset(stamp,day)==expected,'time conversion regression')
    try:
        offset('2026-01-01T04:30:00','2026-01-01')
    except ValueError:
        pass
    else:
        raise ValueError('timezone-free data accepted')
    db.execute("""create temp view ordering as select *,
        cast(accepted_utc at time zone 'America/New_York' as date) ny_day,
        cast(accepted_utc at time zone 'America/New_York' as date)-day_filed delta_days,
        cast(null as timestamptz) vendor_available_at,false eligible from sec""")
    rule=save_new(OUT/'规则.json',dict(version=RULE,snapshot=V,program=sha(SCRIPT),plan=sha(PLAN),policy=GUIDE,
          source=sha(policy),jobs=sha(tasks),positions=sha(SCRIPT.with_name('form13_positions.py')),
          parser=sha(SCRIPT.with_name('form13_original.py')),reader=sha(SCRIPT.with_name('form13_availability.py'))))
    folder=OUT/'全索引'
    if not folder.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp:
            file=Path(tmp)/'登记时序.parquet'
            db.execute('copy ordering to ? (format parquet,compression zstd)',[str(file)])
            save_new(file.parent/'回读.json',dict(rule=rule,file=sha(file)))
            file.parent.rename(folder)
    file=folder/'登记时序.parquet'
    check(read(folder/'回读.json')==dict(rule=rule,file=sha(file)),'index digest')
    db.read_parquet(str(file)).create_view('saved')
    for lhs,rhs in [('ordering','saved'),('saved','ordering')]:
        check(not db.sql(f'select * from {lhs} except all select * from {rhs} limit 1').fetchall(),'ordering replay')
    counts=Counter()
    for stamp,day,delta in db.sql('select acceptanceDateTime,filingDate,delta_days from saved').fetchall():
        check(offset(stamp,day)==delta,'NY date mismatch')
        counts['later' if delta>0 else 'earlier' if delta<0 else 'same']+=1
    cases=[t for t in read(tasks)['tasks'] if offset(t['stamp'],t['filed'])>0]
    check(sorted((t['cik'],t['accession'],t['stamp'],t['filed']) for t in cases)==db.execute("""select cik,accessionNumber,
        acceptanceDateTime,filingDate from saved where reportDate=? and form in ('13F-HR','13F-HR/A')
        and delta_days>0 order by 1,2,3,4""",[DAY]).fetchall(),'exception scope')
    return rule,cases,dict(counts)

def document(row):
    p=raw_path(row)
    meta=p.with_suffix('.txt.json')
    receipt=read(meta)
    b=p.read_bytes()
    check(sha(p)==receipt['sha256'] and len(b)==receipt['bytes'] and
       receipt['url']=='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(RAW)),'filing checksum')
    check(not re.search(br'<!ENTITY|<!DOCTYPE',b,re.I),'document type')
    header=b.split(b'</SEC-HEADER>',1)[0]
    def lookup(pattern):
        value,=re.findall(pattern,header,re.M)
        return value.decode('ascii')
    accepted=lookup(br'^<ACCEPTANCE-DATETIME>([0-9]{14})')
    dt=datetime.fromisoformat(row['stamp']).astimezone(NY)
    filed=lookup(br'^FILED AS OF DATE:\s+([0-9]{8})')
    changed=lookup(br'^DATE AS OF CHANGE:\s+([0-9]{8})')
    report=lookup(br'^CONFORMED PERIOD OF REPORT:\s+([0-9]{8})')
    check(accepted==dt.strftime('%Y%m%d%H%M%S') and filed==row['filed'].replace('-','') and
        report==DAY.replace('-','') and lookup(br'^ACCESSION NUMBER:\s+([\d-]+)')==row['accession']
        and lookup(br'^\s*CENTRAL INDEX KEY:\s+(\d{10})')==row['cik'],'time or identity mismatch')
    head,info=[ET.fromstring(x.strip()) for x in re.findall(br'<XML>(.*?)</XML>',b,re.S)]
    check(field(head,'submissionType')==row['form'] and head.tag.endswith('edgarSubmission') and
        info.tag.endswith('informationTable') and len(info) and all(datetime.strptime(field(head,key),'%m-%d-%Y').strftime('%Y%m%d')==report
          for key in ('periodOfReport','reportCalendarOrQuarter')),'13F identity')
    amounts=[int(field(x,'value')) for x in info]
    quantities=[int(field(x,'sshPrnamt')) for x in info]
    data=dict(accession=row['accession'],cik=row['cik'],form=row['form'],accepted_raw=accepted,filed=filed,period=report,
        usd_factor=1,amendment=field(head,'amendmentType',False),stated_rows=int(field(head,'tableEntryTotal')),
        stated_value=int(field(head,'tableValueTotal')),actual_rows=len(info),actual_value=sum(amounts),actual_qty=sum(quantities))
    result=dict(raw=receipt['sha256'],metadata=sha(meta),status='DATE_REVIEW',facts=data)
    buf=io.StringIO()
    extract(row,result,csv.writer(buf))
    check(len(list(csv.reader(io.StringIO(buf.getvalue()))))==len(info),'replayed rows')
    return dict(result=result,changed=changed,delta_days=offset(row['stamp'],row['filed']),lines=hashlib.sha256(buf.getvalue().encode()).hexdigest(),
         header_totals_match=(data['actual_rows'],data['actual_value'])==(data['stated_rows'],data['stated_value']),
         vendor_available_at=None,eligible=False)

def run():
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db:
        rule,cases,counts=index(db)
    refs={}
    missing=[]
    for t in cases:
        k=t['cik']+'-'+t['accession']
        p=raw_path(t)
        if not p.exists():
            missing.append(k)
            continue
        item=document(t)
        check(item['delta_days']>0,'nonexception')
        refs[k]=save_new(OUT/(k+'.json'),dict(rule=rule,job=t,record=item))
    control=next(x for x in read(DIRECT/'申报目标.json')['tasks'] if offset(x['stamp'],x['filed'])==0 and
        (DIRECT/'逐件'/(x['cik']+'-'+x['accession']+'.json')).exists())
    ref=DIRECT/'逐件'/(control['cik']+'-'+control['accession']+'.json')
    actual=document(control)
    check(actual['delta_days']==0 and actual['result']['facts']==read(ref)['result']['facts'],'same-day regression')
    tag=hashlib.sha256(json.dumps(refs,sort_keys=True).encode()).hexdigest()[:16]
    path=OUT/('时序回读-'+tag+'.json')
    print(path,save_new(path,dict(rule=rule,complete_index=sha(OUT/'全索引/回读.json'),counts=counts,
        targeted=len(cases),available=refs,pending=missing,reference=sha(ref),eligible=False)),counts,len(refs),len(missing))
if __name__=='__main__':
    with external_output_lock(M/'机构时序复核.lock'):
        run()
