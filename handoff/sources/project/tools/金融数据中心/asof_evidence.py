"""Audit-only queries. Archive capture, indexed acceptance and certified availability are distinct."""
from datetime import date,datetime,timezone
from pathlib import Path
import re

from center import O,V,guard,read,sha,check
from governance import RULE,PLAN,SNAP
from normalize import connect,quote
from evidence import acquisition
from quote_check import checked_manifest
from filing_time import OUT as CLOCK
from vintage_restore import OUT as HISTORY,DELTA,utc

def instant(value):
    if isinstance(value,str):
        value=datetime.fromisoformat(value)
    if not isinstance(value,datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError('explicit cutoff timezone required')
    return value.astimezone(timezone.utc)

def calendar_day(value):
    if isinstance(value,str):
        value=date.fromisoformat(value)
    if type(value) is not date:
        raise ValueError('date only')
    return value

def archives(table):
    guard()
    proof=acquisition()['tables']
    check(table in proof,'unknown table')
    rule=HISTORY/'范围.json'
    cfg=read(rule)
    check(cfg['program']==sha(Path(__file__).with_name('vintage_restore.py')) and cfg['plan']==sha(PLAN) and
          cfg['sources']==proof and cfg['version']==RULE and cfg['snapshot']==V,'restore rule')
    full=read(HISTORY/'全表还原.json')
    idx=HISTORY/table/'清单.json'
    item=read(idx)
    check(full['rule']==item['rule']==sha(rule) and set(full['tables'])==set(proof) and
          full['tables'][table]==sha(idx) and item['current']==proof[table]['sha256'] and
          item['source']==sha(DELTA/table/'历史对账.json'),'archived versions')
    versions={}
    for key,h in item['archives'].items():
        path=idx.parent/key
        meta=read(path/'版本.json')
        check(sha(path/'还原.json')==h and meta['rule']==item['rule'] and
              sha(path/'版本.json')==read(path/'还原.json')['binding'] and
              meta['ref']['sha256']==key and meta['current']==item['current'],'archive digest')
        if key!=item['current']:
            versions[key]=meta['received']['completed']
    versions[item['current']]=item['received']
    return versions

def archive_choice(table,cutoff):
    """Choose the most recent *documented capture*, never an inferred vendor arrival."""
    when=instant(cutoff)
    clocks=archives(table)
    dated=[(instant(t),k) for k,t in clocks.items() if t and instant(t)<=when]
    check(dated,'no dated capture at cutoff')
    last=max(t for t,k in dated)
    matches=[k for t,k in dated if t==last]
    check(len(matches)==1,'capture time ambiguous')
    return dict(version=matches[0],captured=last.isoformat(),undated=[k for k,t in clocks.items() if not t],
                eligible=False,axis='DOCUMENTED_CAPTURE_ONLY')

def open_archive(db,table,version):
    """Expose the exact requested table inside an in-memory audit session only."""
    check(version in archives(table),'version unavailable')
    item=read(HISTORY/table/'清单.json')
    files=checked_manifest(table,acquisition()['tables'])
    db.read_parquet(list(files),hive_partitioning=False).create_view('base_archive',replace=True)
    if version==item['current']:
        db.execute('create or replace view archive_rows as select * from base_archive')
        return
    index=HISTORY/table/version
    source=DELTA/table/version
    manifest=read(index/'还原.json')
    values=[]
    keys=[]
    check(sha(source/'版本差异.json')==read(index/'版本.json')['pair'] and
          set(manifest['parts'])==set(read(source/'版本差异.json')['parts']),'partition coverage')
    for name,h in manifest['parts'].items():
        check(name=='all' or re.fullmatch('year=[0-9]{4}',name),'partition')
        p=index/name/'回读.json'
        doc=read(p)
        delta=source/name/'回读.json'
        pk=source/name/'键.parquet'
        check(sha(p)==h and doc['binding']==manifest['binding'] and doc['part']==name and
              sha(delta)==doc['change'] and sha(pk)==read(delta)['digest'],'change keys')
        keys.append(str(pk))
        if doc['stored']:
            file=p.parent/'旧行.parquet'
            check(sha(file)==doc['payload'],'old rows')
            values.append(str(file))
    db.read_parquet(keys,hive_partitioning=False).create_view('archive_keys',replace=True)
    pk=','.join(map(quote,read(SNAP)[table]['pk']))
    q=f'select a.* from base_archive a anti join archive_keys k using({pk})'
    if values:
        db.read_parquet(values,hive_partitioning=False).create_view('old_values',replace=True)
        q+=' union all by name select * from old_values'
    db.execute('create or replace view archive_rows as '+q)

def load_events(db):
    guard()
    policy=CLOCK/'范围.json'
    cfg=read(policy)
    listing=read(CLOCK/'全量时序.json')
    check(cfg['program']==sha(Path(__file__).with_name('filing_time.py')) and cfg['plan']==sha(PLAN)
          and cfg['snapshot']==V and cfg['version']==RULE and listing['binding']==sha(policy)
          and set(listing['parts'])==set(cfg['expected'])=={'FISCAL','MANAGER'},'event sources')
    files=[]
    for kind,h in listing['parts'].items():
        ref=CLOCK/kind/'回读.json'
        path=ref.parent/'时序.parquet'
        check(sha(ref)==h and read(ref)['binding']==listing['binding'] and sha(path)==read(ref)['digest'],'clock digest')
        files.append(str(path))
    db.execute("set timezone='UTC'")
    db.read_parquet(files,hive_partitioning=False).create_view('filing_events',replace=True)
    return cfg

def window(day,cutoff,axis='known'):
    check(axis in ('received','known'),'time axis')
    return (f'valid_from<=? and ?<valid_to and {axis}_from<=? and ({axis}_to is null or ?<{axis}_to)',
            [calendar_day(day)]*2+[instant(cutoff)]*2)

# Missing evidence is never replaced with a download timestamp, filing date or the SEC receipt.
CERTIFIED="""eligible is true and availability_quality in ('A','B') and source_version is not null
  and not clock_conflict and not period_after_filed and not late_archive
  and public_at<=known_from and vendor_at<=known_from and received_from<=known_from
  and (not amended or revised_at<=known_from)"""

def inspect_events(db,family,cik,base_form,period,*,mode,cutoff=None):
    check(family in ('FISCAL','MANAGER') and re.fullmatch('[0-9]{10}',cik),'issuer index')
    check(mode in ('INDEX_RECEIPT','AS_KNOWN','LATEST_VERIFIED'),'mode')
    test='family=? and cik=? and base_form=?'
    params=[family,cik,base_form]
    if mode=='LATEST_VERIFIED':
        check(cutoff is None,'latest does not accept a historical cutoff')
        pred='valid_from<=? and ?<valid_to and known_from is not null and known_to is null'
        times=[calendar_day(period)]*2
    else:
        pred,times=window(period,cutoff,'received' if mode=='INDEX_RECEIPT' else 'known')
    params+=times
    # Never project the next filing time, amendment count or future versions into earlier answers.
    cols='accession,form,valid_from,received_from,source_version,clock_conflict'
    if mode!='INDEX_RECEIPT':
        pred+=' and '+CERTIFIED
        cols+=',known_from'
    rows=db.execute(f'select {cols} from filing_events where {test} and {pred} order by accession,member,ordinal',params).fetchall()
    if mode!='INDEX_RECEIPT':
        check(len(rows)==1,'no unique verified version')
    return dict(axis=mode,evidence=rows,eligible=False,diagnostic=True)

def audit_events(family,cik,base_form,period,*,mode,cutoff=None):
    with connect() as db:
        load_events(db)
        return inspect_events(db,family,cik,base_form,period,mode=mode,cutoff=cutoff)

def original_receipt(cik,accession,period,cutoff):
    """Read just the submitted header for one of the investigated conflicts."""
    from filing_clock_bridge import OUT as BRIDGE
    guard()
    stop=instant(cutoff)
    spec=BRIDGE/'范围.json'
    cfg=read(spec)
    proof=read(BRIDGE/'原件复读.json')
    check(cfg['events']==sha(CLOCK/'全量时序.json') and cfg['program']==sha(Path(__file__).with_name('filing_clock_bridge.py'))
          and cfg['plan']==sha(PLAN) and proof['binding']==sha(spec),'receipt source')
    key=cik+'-'+accession
    check(key in cfg['jobs'] and calendar_day(period)==calendar_day(cfg['jobs'][key]['period']),'outside evidence')
    doc=proof['records'][key]
    path=Path(doc['path'])
    check(path.resolve().is_relative_to(O) and sha(path)==doc['file'] and sha(Path(str(path)+'.json'))==doc['meta'],'header changed')
    if not doc['proposed_sec']:
        raise ValueError('unconfirmed original clock')
    value=instant(doc['proposed_sec'])
    return dict(axis='ORIGINAL_RECEIPT',evidence=[(accession,value,doc['file'])] if value<=stop else [],
                eligible=False,diagnostic=True)
