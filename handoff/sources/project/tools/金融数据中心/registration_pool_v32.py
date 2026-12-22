"""Check the observed pool against SEC title disclosures. All new material is retrospective evidence only."""
from collections import defaultdict,Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime
from zoneinfo import ZoneInfo
from zipfile import ZipFile
import re,json,sys

from center import M,sha,read,write,check,guard,external_output_lock
from registration_v32 import OUT as BASE,REPORT as COVERS,master,kind
from trial_v32 import TARGET,LABELS,task_check,bind,csvfile,record,clock
from verify_trial_v32 import rows
from watch_actions_dec16 import records
from sec_notes_link import result
from sec_notes_partition import report
from sec_notes_source import ROOT as NOTES
from sec_snapshot import RECEIPT,PACKAGE,verify
from settlement_index_check import filings
from terminal_docs_v32 import RAW,verify_doc,fetch
from review_amounts import clean
from normalize import connect

SCRIPT=Path(__file__).resolve()
OUT=BASE/('全池核对-'+sha(SCRIPT)[:12])
REPORT=OUT/'登记核对.json'
PINS={'2026_08':'48f0f13913f53525c73e8602279425dad9ea83ff0e6cb6b37b3b16a15526329d',
 '2026_09':'a3a7d705d772cfca9e8e9841a53872e2d9dafe28a98402ec727856af55a379ee',
 '2026_10':'5de4243e838685d3093dac267bbaea2bbedf8318d55855d9d26f24c7986abb5b',
 '2026_11':'476fee52b4ba885ce945b1092fd81ef29ae88cb240522c75b5bc92f54b72cf2f'}
SWITCH='0001829126-26-010028'
CI='0002000756'

def nxat(z,pins,download):
    selected=[a for a in filings(z,CI,('6-K','424B5')) if '2026-08-19'<=a[3]<='2026-11-30']
    check(len(selected)==9,'notice window')
    key,=[a for a in selected if a[0]==SWITCH]
    docs={}
    for a in selected:
        rel=str(int(CI))+'/'+a[0].replace('-','')+'/'+a[6]
        p=RAW/rel
        if not p.exists():
            check(download and not p.with_suffix('.part').exists() and not p.with_suffix('.htm.json').exists(),'missing '+rel)
            guard(p,1<<30)
            fetch(rel)
        item=verify_doc(rel)
        pins[str(p)]=item['sha256']
        pins[str(p.with_suffix('.htm.json'))]=item['receipt']
        docs[a[0]]=dict(path=rel,accepted=a[5],at=item['at'])
    text=clean((RAW/docs[SWITCH]['path']).read_text())
    check(key[1]=='6-K' and key[5]=='2026-09-11T16:55:08.000Z' and all(x in text for x in (
      'ordinary shares will begin trading on The Nasdaq Stock Market under the new ticker symbol “NXAT”',
      'effective at market open on September 9, 2026','previous ticker symbol was “KWM.”',
      'do not affect the rights of the Company’s shareholders')),'issuer notice')
    for p in [Path(k) for k in pins if k.endswith('/actions.zip')]:
        hit=[r for r in records(p) if r['ticker']=='NXAT' and r['action']=='tickerchangefrom'
             and r['contraticker']=='KWM' and r['date']=='2026-09-09']
        check(len(hit)==1,'vendor change')
    return docs

def tables(pins,needed):
    mapping=defaultdict(list)
    with connect() as db:
        for month,h in PINS.items():
            f=result(month)
            bind(f,h,pins)
            doc=report(month)
            bind(doc,read(f)['source'][str(doc)],pins)
            obj=read(doc)
            check(obj['partition']==month and not obj['eligible'],'partition')
            for k,v in obj['source'].items():bind(Path(k),v,pins)
            at=read(NOTES/month/'来源.json')['at']
            for file,key in [('申报','si'),('证券上下文','sc')]:
                p=doc.parent/(file+'.parquet')
                bind(p,obj['files'][p.name],pins)
                db.read_parquet(str(p)).create_view(key,replace=True)
            q=db.execute("""select company,sym0,adsh,form,filed,accepted,cik_status,status0,title0,venue0,context,refs
                from sc join si using(adsh) where sym0 is not null order by adsh,context,refs""")
            for ci,t,a,form,filed,local,cstat,stat,title,venue,ctx,refs in q.fetchall():
                if (ci,t) not in needed:continue
                mapping[ci,t].append(dict(month=month,acc=a,form=form,filed=filed,minute=local,identity=cstat,
                    status=stat,title=title or '',venue=venue or '',ctx=ctx,refs=refs,received=at))
    return mapping

def fill_times(z,events):
    wanted=defaultdict(set)
    for (ci,t),entries in events.items():wanted[ci].update(r['acc'] for r in entries)
    stamps={}
    for ci in sorted(wanted):
        key='CIK'+ci+'.json'
        if key not in z.NameToInfo:continue
        sub=json.loads(z.read(key))['filings']
        todo=set(wanted[ci])
        for part in [None]+[v['name'] for v in sub['files']]:
            if not todo:break
            d=sub['recent'] if part is None else json.loads(z.read(part))
            for i,a in enumerate(d['accessionNumber']):
                if a in todo:
                    stamps[ci,a]=(d['acceptanceDateTime'][i],d['form'][i],d['filingDate'][i],d['primaryDocument'][i])
                    todo.remove(a)
    tz=ZoneInfo('America/New_York')
    for (ci,t),entries in events.items():
        for r in entries:
            stamp,form,day,file=stamps.get((ci,r['acc']),('','','',''))
            delta=(clock(stamp)-datetime.fromisoformat(r['minute']).replace(tzinfo=tz)).total_seconds() if stamp else None
            r['stamp']=stamp
            r['ok']=bool(stamp and -30<=delta<30 and form==r['form'] and day.replace('-','')==r['filed'])
            r['path']=str(int(ci))+'/'+r['acc'].replace('-','')+'/'+file if file else ''

def category(title):
    low=' '.join(title.lower().split())
    if 'preferred' in low or 'rights' in low or re.search(r'\b(notes?|debentures?)\b',low):return '优先股、债或权利'
    if 'units' in low and 'included' in low:return '含单位组合说明'
    return kind(title)

def describe(entries,ci,cut):
    if not ci:return '缺主体编号',None
    if not entries:return '本期附注无同码记录',None
    valid=[r for r in entries if r['ok'] and clock(r['stamp'])<=cut and r['identity']=='AGREE'
           and r['status']=='TRIPLE' and r['venue']=='NASDAQ']
    if not valid:return '无可核对的完整登记行',None
    latest=max(valid,key=lambda r:r['stamp'])
    group={category(r['title']) for r in valid}
    if len(group)>1:return '存在多种证券描述',latest
    if any(not r['ok'] or (clock(r['stamp'])<=cut and
           (r['identity']!='AGREE' or r['status']!='TRIPLE' or r['venue']!='NASDAQ')) for r in entries):
        return '有登记行并有待核记录',latest
    return next(iter(group)),latest

def run(download):
    task_check()
    guard(OUT,3<<30)
    pins={}
    bind(COVERS,'1121c0c9fef7ff4d59d03f37c2ba2ead11aeae0970041459828c3555a2aa6c85',pins)
    direct=read(COVERS)
    for k,v in direct['files'].items():bind(BASE/k,v,pins)
    cover={r['永久ID']:r for r in rows(BASE/'逐股登记与疑点.csv')}
    people={line:master(line,pins) for line in ('long','short')}
    portfolios={line:next(p.parent for p in TARGET.glob('2026-*/manifest.json') if str(p) in pins and read(p)['line']==line)
                for line in people}
    wanted={(t[1],t[0]) for _,pool in people.values() for t in pool.values() if t[1]}
    events=tables(pins,wanted)
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','index')
    pins[str(RECEIPT)]=sha(RECEIPT)
    with ZipFile(PACKAGE) as z:
        check(sum(k.endswith('/actions.zip') for k in pins)==2,'both actions')
        notices=nxat(z,pins,download)
        fill_times(z,events)
    details=[['CIK','代码','月份','申报号','表单','SEC受理UTC','时间匹配','主体','上下文','组合','证券标题','交易所','txt行','本次月包收件UTC']]
    for (ci,t),entries in sorted(events.items()):
        for r in entries:
            details.append([ci,t,r['month'],r['acc'],r['form'],r['stamp'],int(r['ok']),r['identity'],r['ctx'],
                r['status'],r['title'],r['venue'],','.join(map(str,r['refs'])),r['received']])
    body=[['信号日','代码','永久ID','CIK','交易所名称','目录记录','四个月登记复核','可核对登记中的最近标题','对应申报号',
           'SEC受理UTC','补充证据收件UTC','申报链接','此前46只封面另核','状态限制']]
    tops=[['榜单','名次']+body[0]]
    stats={}
    for line,(doc,pool) in people.items():
        cut=clock(doc['cutoff'])
        seats=defaultdict(list)
        for key in doc['boards']:
            for r in rows(portfolios[line]/(key+'-Top20.csv')):
                seats[r['永久ID']].append([LABELS[key],r['名次']])
        ledger=Counter()
        subset=Counter()
        for sid,(t,ci,name,_) in sorted(pool.items()):
            status,r=describe(events.get((ci,t),[]),ci,cut)
            title,acc,stamp,received,path=[r[k] if r else '' for k in ['title','acc','stamp','received','path']]
            if t=='NXAT':
                check(ci==CI and sid=='SHARADAR:639056' and 'Ordinary Shares' in name and not r,'symbol')
                title='Ordinary shares / KWM → NXAT 2026-09-09'
                acc=SWITCH
                stamp,received,path=[notices[acc][k] for k in ['accepted','at','path']]
                check(clock(stamp)<=cut,'notice date')
                status='另据换码公告核对'
            ledger[status]+=1
            row=[doc['signal'],t,sid,ci,name,doc['directory'],status,title,acc,stamp,received,
                'https://www.sec.gov/Archives/edgar/data/'+path if path else '',cover.get(sid,{}).get('封面登记类别',''),
                'C级复核，不外推连续上市、实际到达、完整资格或交易可行性']
            body.append(row)
            for rank in seats.get(sid,[]):
                tops.append(rank+row)
                subset[status]+=1
        stats[line]=dict(pool=len(pool),summary=dict(ledger),top=dict(subset),top_ids=len(seats),cutoff=doc['cutoff'])
    check(len(body)==5284 and len(tops)==101,'all rows')
    with TemporaryDirectory(dir=BASE) as td:
        tmp=Path(td)/'scope'
        tmp.mkdir()
        for p,table in [('全池登记线索',body),('前20登记依据',tops),('逐申报明细',details)]:csvfile(tmp/(p+'.csv'),table)
        proof=dict(grade='C',formal=False,returns_read=False,code=sha(SCRIPT),inputs=pins,counts=stats,
           records=len(details)-1,nxat=notices,files={p.name:sha(p) for p in tmp.iterdir()},
           scope='仅在 2026 年 8 至 11 月 SEC 附注和指定换码公告中按申报受理核对主体与代码。补充原件不作为原信号。缺记录不判退市，未确认连续上市及 12 月增量。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==v for k,v in proof['files'].items()),'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT),len(details)-1,stats)

if __name__=='__main__':
    check(sys.argv[1:] in ([],['--fetch']),'mode')
    with external_output_lock(M/'V3.2.lock'),external_output_lock(M/'SEC新增历史包.lock'):
        run(len(sys.argv)>1)
