"""Read opposite-direction Form 4 cases, retaining issuer and owner separately and withholding availability."""
from datetime import datetime,timezone
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo
from center import M,V,read,sha,check,guard,external_output_lock
from evidence import save_new
from filing_history import fetch
from form13_direct import RAW
from governance import WORK,RULE,PLAN
from normalize import connect
from sec_clock_replay import OUT as BASE,SCRIPT as COMPARE
from sec_clock import OUT as CLOCK

SCRIPT=Path(__file__)
OUT=WORK/'SEC原件时钟反例'/sha(SCRIPT)[:16]
def raw_case(row,online):
    cik,acc,form,day,old,new=row
    rel=str(int(cik))+'/'+acc.replace('-','')+'/'+acc+'.txt'
    p=RAW/rel
    check(online or p.exists(),'missing original')
    meta,_=fetch(rel)
    doc=p.read_bytes()
    head,rest=doc.split(b'</SEC-HEADER>',1)
    check(form=='4' and meta['bytes']==len(doc) and meta['sha256']==sha(p)
        and not re.search(br'<!ENTITY|<!DOCTYPE',doc,re.I),'form or length')
    def get(expr):
        val,=re.findall(expr,head,re.M)
        return val.decode('ascii').strip()
    check(get(br'^ACCESSION NUMBER:\s+([\d-]+)')==acc and get(br'^FILED AS OF DATE:\s+(\d{8})')==day.replace('-','')
       and get(br'CONFORMED SUBMISSION TYPE:\s+([^\n]+)')==form,'headers')
    stamp=get(br'^<ACCEPTANCE-DATETIME>([0-9]{14})')
    primary=rest.split(b'<XML>',1)[1].split(b'</XML>',1)[0].strip()
    root=ET.fromstring(primary)
    owner=root.findtext('.//{*}rptOwnerCik').strip().zfill(10)
    issuer=root.findtext('.//{*}issuerCik').strip().zfill(10)
    ciks=[x.decode('ascii') for x in re.findall(br'CENTRAL INDEX KEY:\s+(\d{10})',head)]
    check(issuer==cik and issuer!=owner and ciks==[owner,issuer] and head.index(b"REPORTING-OWNER:")<head.index(owner.encode())<head.index(b"ISSUER:")<head.index(issuer.encode(),head.index(b"ISSUER:")) and
          root.findtext('.//{*}documentType').strip()==form,'roles')
    calculated=datetime.strptime(stamp,'%Y%m%d%H%M%S').replace(tzinfo=ZoneInfo('America/New_York')).astimezone(timezone.utc)
    check(old!=new and calculated in (datetime.fromisoformat(old),datetime.fromisoformat(new)),'unable to match header')
    return dict(issuer=issuer,owner=owner,accession=acc,form=form,filed=day,previous=old,current=new,header=stamp,
        supported='previous' if calculated==datetime.fromisoformat(old) else 'current',candidate_utc=calculated.isoformat(),
        locator=str(p),meta=meta,eligible=False,vendor_available_at=None)

def run(online):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    p=BASE/'时点核验.json'
    prev=read(p)
    src=read(BASE/'范围.json')
    check(prev['rule']==sha(BASE/'范围.json') and src['program']==sha(COMPARE)
        and src['plan']==sha(PLAN) and prev['table']==sha(BASE/'隔离/回读.json'),'clock proof')
    f=BASE/'隔离/接收时点冲突.parquet'
    check(sha(f)==read(BASE/'隔离/回读.json')['table'],'restricted')
    with connect() as db:
        db.read_parquet(str(f)).create_view('restricted')
        cases=db.sql("""select cik,accession,form_old,filed_old,stamp_old,stamp_new from restricted
            where seconds::bigint>0 order by 1,2""").fetchall()
        results=[raw_case(case,online) for case in cases]
        check(cases and all(r['supported']=='current' for r in results),'positive clock controls')
        negative=[]
        controls=[]
        for item in src['samples']:
            raw=Path(item['path'])
            check(sha(raw)==item['digest'] and sha(raw.with_suffix('.txt.json'))==item['proof'],'original clock control')
            clock=datetime.strptime(item['header'],'%Y%m%d%H%M%S').replace(tzinfo=ZoneInfo('America/New_York')).astimezone(timezone.utc)
            check(clock==datetime.fromisoformat(item['previous']),'old sample')
            if item['previous']==item['current']:
                controls.append(item['accession'])
            else:
                check(clock>datetime.fromisoformat(item['current']),'negative selection')
                negative.append(item['accession'])
        check(len(negative)==4 and len(controls)==2,'opposite evidence')
        n=db.sql('select count(*) from restricted where eligible or vendor_available is not null').fetchall()[0][0]
        check(n==0,'unqualified release')
    policy=dict(read(CLOCK/'规则.json')['policy'])
    policy.update({'范围':'所有正向时差例外与原有两组夏冬负向样本、无差异对照。',
        '判断规则':'表单头按纽约当地时间假设转 UTC，分别校对两版。Form 4 原件区分发行人和申报人。正负样本禁止互推。',
        '持续维护':'两版记录仍隔离。下一版本重读相同申报号并查证公开传播、供应商到达和修订有效时间。'})
    print(save_new(OUT/'时区反例.json',dict(rule=policy,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,
        proof=sha(p),positive=results,negative=negative,controls=controls,full_scope=prev['summary'],eligible=False,applied=0,
        effect='统一选择旧版或新版均产生反例。仅保存逐件头部对照，不作为历史可用时间。')),
        len(results),len(negative),len(controls))
if __name__=='__main__':
    with external_output_lock(M/'SEC申报时钟.lock'):
        check(sys.argv[1:] in ([],['--fetch']),'mode')
        run('--fetch' in sys.argv)
