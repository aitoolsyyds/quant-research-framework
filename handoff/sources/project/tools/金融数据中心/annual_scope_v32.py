"""07T annual candidates only. Reconcile SEC presentation rows, never promote a derived gross profit."""
from collections import Counter,defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import re
from center import M,read,write,check,sha,guard,external_output_lock
from trial_v32 import task_check,record,csvfile,clock,FISCAL
from verify_long_trial_v32 import ANNUAL,validate
from verify_trial_v32 import rows
from security_sources import RAW
from settlement_index_check import PACKAGE,filings
from sec_snapshot import RECEIPT,verify
from normalize import connect

VIEW=ANNUAL/'推导口径对照-dc5e24b1d1c9'
SCRIPT=Path(__file__).resolve()
OUT=VIEW/('原报范围-'+sha(SCRIPT)[:12])
CUTOFF=clock('2026-11-30T21:00:01+00:00')
QUARTERS=('2025q3','2025q4','2026q1','2026q2','2026q3')

def candidates(pins):
    for folder,name,h in [(VIEW,'口径影响.json','1cc03a81b636c4291fe6969ee5cbaf124a521a8cff1c548079815e76b29f4fcf'),
        (ANNUAL,'年报补证.json','b51de568d1d2fc04d7cd09d67ea7bd01418be654f7e6bb8e324073d7f3058e73')]:
        validate(folder,name,h)
        pins[str(folder/name)]=h
    people=[x for x in rows(ANNUAL/'逐股年报核对.csv') if x['核对用推导毛利']]
    cases={x['申报编号']:x for x in people}
    check(len(cases)==len(people)==len({x['永久ID'] for x in people})==169,'candidate coverage')
    seats={}
    for name in ['毛利资产比','同池等权']:
        board=rows(VIEW/(name+'.csv'))
        for r in board[:20]:
            if r['毛利口径']=='收入减成本':
                a=r['原始申报']
                check(a not in seats and cases[a]['永久ID']==r['永久ID'],'seat identity')
                seats[a]=name+' #'+r['对照名次']
    check(len(seats)==10,'top')
    return cases,seats

def index_dates(cases,pins):
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','sec package')
    pins[str(RECEIPT)]=sha(RECEIPT)
    source=FISCAL.parent/'十一月末SEC金额对照.parquet'
    check(sha(source)=='b79b2700dba37a0442fa555168fd7dbc3ac788f3ffec09302d5bcd8e37ada26d','snapshot')
    pins[str(source)]=sha(source)
    with connect() as db:
        current=db.execute("""select sid,accession,accepted,facts_received from read_parquet(?)
            where dimension='ARY' and slot=1 and id_state='CIK_MATCH' and expected='10-K'
            and accession in (select unnest(?))""",[str(source),list(cases)]).fetchall()
    known={(s,a):(ts,dt) for s,a,ts,dt in current}
    check(len(known)==len(current),'clock uniqueness')
    dates={}
    with ZipFile(PACKAGE) as z:
        for a,r in cases.items():
            items=list(filings(z,r['CIK'].zfill(10),'10-K'))
            entry,=[v for v in items if v[0]==a]
            ts,dt=known[r['永久ID'],a]
            check(entry[1]=='10-K' and entry[3]==r['申报日'] and entry[4]==r['截止期间']
                  and clock(entry[5])==clock(ts)<=dt<=CUTOFF,'fixed clock '+a)
            later=[v for v in items if clock(ts)<clock(v[5])<=CUTOFF]
            dates[a]=(ts,dt.isoformat(),entry[6],';'.join(x[0]+' '+x[1]+' '+x[4] for x in later))
    return dates

def subset(z,name,keys):
    with z.open(name+'.txt') as stream:
        fields=stream.readline().decode().strip().split('\t')
        for i,line in enumerate(stream,2):
            if line[:20] in keys and line[20:21]==b'\t':
                data=line.decode('utf8').rstrip('\r\n').split('\t')
                check(len(data)==len(fields),'field count '+name)
                yield i,dict(zip(fields,data))

def material(cases,pins):
    keys={a.encode() for a in cases}
    subjects={}
    amounts=defaultdict(list)
    lines=defaultdict(list)
    quality=RAW.parent/'derived/fsds_quality.json'
    pins[str(quality)]=sha(quality)
    registry={Path(r['path']).name:r['sha256'] for r in read(quality)['packages']}
    for quarter in QUARTERS:
        p=RAW/'fsds'/(quarter+'.zip')
        meta=Path(str(p)+'.meta.json')
        rc=read(meta)
        check(sha(p)==rc['sha256']==registry[p.name] and rc['bytes']==p.stat().st_size and
              rc['url']=='https://www.sec.gov/files/dera/data/financial-statement-data-sets/'+p.name
              and rc['http_status']==200 and clock(rc['downloaded_at_utc'])<=CUTOFF,'package '+quarter)
        pins[str(p.resolve())]=rc['sha256']
        pins[str(meta.resolve())]=sha(meta)
        with ZipFile(p) as z:
            for i,v in subset(z,'sub',keys):
                a=v['adsh']
                r=cases[a]
                check(a not in subjects and int(r['CIK'])==int(v['cik']) and v['form']=='10-K'
                     and v['filed']==r['申报日'].replace('-','') and v['fp']=='FY','filing '+a)
                subjects[a]=(quarter,i,v,rc['downloaded_at_utc'])
            for i,v in subset(z,'pre',keys):
                if v['stmt']=='IS' and v['inpth']=='0':
                    lines[v['adsh']].append((i,v))
            for i,v in subset(z,'num',keys):
                a=v['adsh']
                if v['segments'] or v['coreg'] or v['uom']!='USD' or v['qtrs']!='4' or not v['value']:
                    continue
                if v['ddate']==subjects[a][2]['period']:
                    amounts[a,v['tag'],v['version']].append((i,Decimal(v['value'])))
    check(set(subjects)==set(cases),'missing filing')
    return subjects,lines,amounts

def run():
    task_check()
    pins={}
    cases,seats=candidates(pins)
    dates=index_dates(cases,pins)
    subjects,lines,amounts=material(cases,pins)
    guard(OUT,1<<30)
    output=[['永久ID','代码','新增席位','CIK','申报编号','截止期间','申报日','SEC接收UTC','原报数据收到','季包收到UTC','季包','sub行','后续年报或修订','收入行','成本行','金额复核','范围线索','原件路径']]
    detail=[['申报编号','代码','pre行','报表','行次','字段','版本','报表原文','num行','美元金额']]
    for a,r in sorted(cases.items()):
        quarter,i,sub,received=subjects[a]
        ts,dt,doc,later=dates[a]
        sales,cost=[],[]
        for k,v in lines[a]:
            tag=v['tag']
            points=amounts[a,tag,v['version']]
            detail.append([a,r['代码'],k,v['report'],v['line'],tag,v['version'],v['plabel'],
                    ';'.join(str(n) for n,_ in points),';'.join(str(x) for _,x in points)])
            for kind,dest in [('收入',sales),('成本',cost)]:
                concepts={x.split('|')[0] for x in r['SEC'+kind+'候选'].split(';')}
                if tag in concepts and v['version'].startswith('us-gaap/') and len(points)==1 and points[0][1]==Decimal(r['供应商'+kind]):
                    dest.append((v['report'],v['plabel']))
        unique=len(sales)==len(cost)==1 and sales[0][0]==cost[0][0] and sub['nciks']=='1'
        status='同表唯一金额匹配' if unique else '缺单一对应或存在共同申报'
        caption=' / '.join(v for _,v in cost)
        kind=('分项或例外提示' if re.search(r'product|merchandise|exclu|service|deprecia|oncology',caption,re.I)
              else '普通标题仍需核实') if unique else '先核报表对应'
        output.append([r['永久ID'],r['代码'],seats.get(a,''),r['CIK'],a,r['截止期间'],r['申报日'],ts,dt,received,quarter,i,later,
                       ' / '.join(v for _,v in sales),caption,status,kind,r['CIK']+'/'+a.replace('-','')+'/'+doc])
    with TemporaryDirectory(dir=VIEW) as td:
        tmp=Path(td)/'report'
        tmp.mkdir()
        csvfile(tmp/'年报列示核对.csv',output)
        csvfile(tmp/'利润表原行.csv',detail)
        result=dict(code=sha(SCRIPT),inputs=pins,grade='C',formal=False,returns_read=False,cutoff=CUTOFF.isoformat(),
           counts=[dict(Counter(r[j] for r in output[1:])) for j in [10,15,16]],later=sum(bool(r[12]) for r in output[1:]),
           candidates=len(cases),seats=len(seats),details=len(detail)-1,files={f.name:sha(f) for f in tmp.iterdir()},
           scope='季包期末按 SEC 主档规范化，与申报原期间分存。标题仅用于排查。后取索引仅作复核，后续年报须另验锚点，不替代原报。未证明直接毛利、独立来源或交易资格。')
        write(tmp/'列示回读.json',result)
        if not OUT.exists():tmp.rename(OUT)
        check(read(OUT/'列示回读.json')==result and all(sha(OUT/k)==v for k,v in result['files'].items()),'readback')
        record('03',OUT/'列示回读.json')
        print(OUT,sha(OUT/'列示回读.json'),result['counts'],result['later'],result['details'])

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
