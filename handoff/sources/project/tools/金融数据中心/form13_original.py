"""Compare SEC extract to the actual submitted header and attached XML, preserving duplicates."""
from collections import Counter
from datetime import datetime
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET

from center import M,O,V,guard,sha,check,read,external_output_lock
from evidence import save_new
from filing_history import fetch
from form13_index import OUT as INDEX,ROOT,verify,binding,receipt
from governance import WORK,RULE,PLAN
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓原件'/sha(SCRIPT)[:16]
RAW=O/'01_原始数据源/SEC/原始申报文件'
RECENT='01jun2026-31aug2026'
CASES={RECENT:{
   '0000021175-26-000047':'MATCH',
   '0000049196-26-000070':'VALUE_ONLY',
   '0001193125-26-348168':'BOTH',
   '0001432539-26-000005':'BOTH',
   '0000905148-26-003956':'NEW HOLDINGS',
   '0000869772-26-000010':'RESTATEMENT'},
   '2013q2':{'0000885118-13-000009':'OLD_SCALE'}}
KEYS=['cusip','value','sshPrnamt','sshPrnamtType','putCall']

def field(root,tag,required=True):
    hits=root.findall('.//{*}'+tag)
    if not hits and not required:
        return ''
    check(len(hits)==1 and hits[0].text is not None,'missing/duplicate XML '+tag)
    return hits[0].text.strip()

def parse(data):
    def header(pattern):
        match,=re.findall(pattern,data,re.M)
        return match.decode('ascii')
    bodies=re.findall(br'<XML>(.*?)</XML>',data,re.S)
    check(len(bodies)==2 and not re.search(br'<!ENTITY|<!DOCTYPE',data,re.I),'unexpected filing structure')
    main,entries=[ET.fromstring(b.strip()) for b in bodies]
    check(main.tag.endswith('edgarSubmission') and entries.tag.endswith('informationTable'),'wrong form')
    stamp=header(br'^<ACCEPTANCE-DATETIME>(\d{14})')
    filed=header(br'^FILED AS OF DATE:\s+(\d{8})')
    day=header(br'^CONFORMED PERIOD OF REPORT:\s+(\d{8})')
    for name in ['periodOfReport','reportCalendarOrQuarter']:
        check(datetime.strptime(field(main,name),'%m-%d-%Y').strftime('%Y%m%d')==day,'period')
    check(datetime.strptime(stamp,'%Y%m%d%H%M%S').strftime('%Y%m%d')<=filed,'SEC acceptance')
    rows=Counter(tuple(field(line,k,k!='putCall') for k in KEYS) for line in entries.findall('{*}infoTable'))
    check(rows and sum(rows.values())==len(entries),'missing XML rows')
    return dict(accession=header(br'^ACCESSION NUMBER:\s+([\d-]+)'),
       cik=header(br'^\s*CENTRAL INDEX KEY:\s+(\d{10})'),form=field(main,'submissionType'),
       period=day,filed=filed,accepted_raw=stamp,amendment=field(main,'amendmentType',False),
       stated_rows=int(field(main,'tableEntryTotal')),stated_value=int(field(main,'tableValueTotal')),
       actual_rows=sum(rows.values()),actual_value=sum(int(k[1])*n for k,n in rows.items()),
       actual_qty=sum(int(k[2])*n for k,n in rows.items()),usd_factor=1000 if filed<'20230103' else 1),rows

def case(db,acc,expect,online):
    cik,kind,day,filed,amend,entries,cash,n,amount,qty,factor=db.execute("""select cik,submissiontype,
         strftime(report_day,'%Y%m%d'),strftime(filed,'%Y%m%d'),amendmenttype,declared_count,declared_value,
         positions,raw_value,raw_units,usd_factor from reports where accession_number=?""",[acc]).fetchall()[0]
    rel=str(int(cik))+'/'+acc.replace('-','')+'/'+acc+'.txt'
    path=RAW/rel
    if online and not path.exists():
        fetch(rel)
    meta=read(path.with_suffix('.txt.json'))
    check(sha(path)==meta['sha256'] and path.stat().st_size==meta['bytes'] and
        meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel,'original binding')
    facts,rows=parse(path.read_bytes())
    derived=dict(accession=acc,cik=cik,form=kind,period=day,filed=filed,amendment=amend,
        stated_rows=entries,stated_value=cash,actual_rows=n,actual_value=amount,actual_qty=qty,usd_factor=factor)
    check(all(facts[k]==v for k,v in derived.items()),'header or total mismatch '+acc)
    extract=Counter(db.execute("""select cusip,value,sshprnamt,sshprnamttype,putcall from info
        where accession_number=?""",[acc]).fetchall())
    check(rows==extract,'line mismatch '+acc)
    counts=entries!=n
    values=cash!=amount
    observed=('BOTH' if counts and values else 'COUNT_ONLY' if counts else 'VALUE_ONLY' if values else
              amend or ('OLD_SCALE' if factor==1000 else 'MATCH'))
    check(observed==expect,'unexpected sample result')
    return dict(original=meta['sha256'],path=rel,fields=facts,test=observed,
                count_delta=n-entries,value_delta=int(amount-cash),same_extract=True)

def run(online=False):
    guard(OUT)
    cfg=binding()
    policy=INDEX/'规则与范围.json'
    check(read(policy)==cfg,'SEC index drift')
    result={}
    packages={}
    with connect() as db:
        for q,samples in CASES.items():
            source=receipt(ROOT/(q+'.zip'),cfg['packages'][q])
            verify(q,sha(policy),source['sha256'])
            packages[q]=sha(INDEX/q/'原表回读.json')
            for label,file in [('reports','报告'),('info','INFOTABLE')]:
                db.read_parquet(str(INDEX/q/(file+'.parquet')),hive_partitioning=False).create_view(label,replace=True)
            for acc,expect in samples.items():
                result[acc]=case(db,acc,expect,online)
    OUT.mkdir(parents=True,exist_ok=True)
    path=OUT/'原始申报核对.json'
    digest=save_new(path,dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),packages=packages,
       cases=CASES,results=result,fields=KEYS,policy=sha(policy),
       limit='按异常类型选取的原件。记录 SEC 接收原始时间，不能由此推断供应商可用时点。原件与 SEC 提取同源，差异不据此更正。'))
    print(path,digest,len(result),sum(x['fields']['actual_rows'] for x in result.values()))

if __name__=='__main__':
    with external_output_lock(M/'机构持仓取证.lock'):
        check(sys.argv[1:] in ([],['--fetch']),'command')
        run('--fetch' in sys.argv)
