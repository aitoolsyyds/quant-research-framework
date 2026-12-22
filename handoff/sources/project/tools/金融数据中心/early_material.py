"""Verify frozen local SEC files and isolate primary registration sections. No issuer-to-security promotion."""
import hashlib,sys
from zoneinfo import ZoneInfo
from early_sources import (DOC,WORK,V,M,MANUAL,RULE,PLAN,Path,RAW,read,sha,check,connect,pin,guard,external_output_lock,
     save_new,finish,POLICY as BASE,datetime,re)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2早期市场依据'/sha(SCRIPT)[:16]
REPORT=OUT/'申报原文回读.json'
SRC='ee00f6fbdb378723222a14a3973e9a6ea52ebe3de1caf67135595a947fd7cf5c'
NY=ZoneInfo('America/New_York')
POLICY=dict(BASE,输入='早期观察与来源、全部原文、各自来源凭据。对完整文本验证头部与原始提交正文，对单页验证包索引指定主件。',
 判断规则='原件逐字节校验摘要，SEC头按纽约时区解释，对照结构化受理和主体、申报、表单、登记日、主文档路径。无完整头单列。双份主文按去边界空白后摘要比较。',
 输出='全文件原件回读与年报主文索引、受理时间差和主件版本状态。网页为来源线索，不能转为上市资格。',
 完成条件='所有文件可找回，冲突和无关附件可区分，无法验证或缺日期不回填。')
def load(db,pins,p,h,parts,refs=True):
    pin(pins,p,h);doc=read(p)
    check(doc['snapshot']==V and doc['manual']==sha(MANUAL) and doc['plan']==sha(PLAN) and doc['version']==RULE
        and not doc['eligible'] and not doc['applied'],'来源版本')
    if refs:
        for k,v in doc['source'].items():pin(pins,Path(k),v)
    for name,t in parts:
        f=p.parent/(name+'.parquet')
        db.read_parquet(pin(pins,f,doc['files'][f.name])).create_view(t)
def single(raw,pat):
    m=re.findall(pat,raw,re.M|re.I)
    return m[0].strip().decode('ascii','replace') if len(m)==1 else None
def extract(data,r):
    if r['role0']=='PRIMARY':return data,None,None,None
    if r['role0']!='PACKAGE':return None,None,None,None
    header,_,rest=data.partition(b'<DOCUMENT>')
    stamp=single(header,rb'^<ACCEPTANCE-DATETIME>(\d{14})')
    filed=single(header,rb'^FILED AS OF DATE:\s*(\d{8})')
    ciks=re.findall(rb'CENTRAL INDEX KEY:\s*(\d+)',header)
    same=(single(header,rb'^ACCESSION NUMBER:\s*([0-9-]+)')==r['adsh'] and r['cik'].encode() in ciks
        and single(header,rb'^CONFORMED SUBMISSION TYPE:\s*([^\r\n]+)')==r['form']
        and filed==(r['filed'] or '').replace('-',''))
    candidates=[]
    for part in rest.split(b'<DOCUMENT>'):
        label,sep,body=part.partition(b'<TEXT>')
        if sep and single(label,rb'^<FILENAME>([^\r\n]+)')==r['main0'] and single(label,rb'^<TYPE>([^\r\n]+)')==r['form']:
            main,tail,_=body.partition(b'</TEXT>')
            if tail:candidates.append(main)
    return (candidates[0] if len(candidates)==1 else None),same,stamp,filed
def scan(db,pins):
    q=db.execute
    data=[]
    c=q("select * from docs order by rel")
    cols=[x[0] for x in c.description]
    for j,row in enumerate(c.fetchall(),1):
        r=dict(zip(cols,row));p=RAW/r['rel']
        u=Path(str(p)+'.json')
        check(sha(u)==pins[str(u)] and read(u)['sha256']==r['digest'],'原件回执')
        raw=p.read_bytes()
        check(len(raw)==r['bytes0'] and hashlib.sha256(raw).hexdigest()==r['digest'],'原件变化 '+r['rel'])
        body,same,stamp,filed=extract(raw,r)
        sig=hashlib.sha256(body.strip()).hexdigest() if body else None
        dt=datetime.strptime(stamp,'%Y%m%d%H%M%S').replace(tzinfo=NY) if stamp else None
        sec=int((datetime.fromisoformat(r['accepted'])-dt).total_seconds()) if dt and r['accepted'] else None
        state='NO_BODY' if not sig else 'PRIMARY_ONLY' if r['role0']=='PRIMARY' else 'HEADER_CONFLICT' if not same else (
           'MATCH' if sec==0 else 'CLOCK_REVIEW')
        data.append((r['rel'],same,stamp,filed,sig,sec,state,False))
        if j%500==0:print('原件',j,flush=True)
    q('create temp table verified as select '+','.join('unnest(?) '+x for x in
       'rel header_ok accepted_ny header_filed main_hash delta_seconds state0 eligible'.split()),[list(x) for x in zip(*data)])
    q("""create temp table local0 as select d.cik,d.adsh,d.form,d.filed,d.accepted,d.annual,d.inside0,
         count(*) n,count(v.main_hash) sources,count(distinct v.main_hash) versions,
         countif(v.state0='MATCH') hits,countif(v.state0 in ('CLOCK_REVIEW','HEADER_CONFLICT')) issues,
         first(d.rel order by v.state0='MATCH' desc,d.rel) filter(v.main_hash is not null) rel,false eligible
         from docs d join verified v using(rel) group by all""")
    return dict(groups=[list(r) for r in q("""select scope0,annual,state0,count(*),sum(bytes0) from
        (select inside0 is not null scope0,annual,state0,bytes0 from docs join verified using(rel)) group by all order by 1,2,3""").fetchall()],
        annual=[list(r) for r in q("""select inside0,count(*),countif(hits>0),countif(issues>0),countif(sources=0),
            countif(versions>1),countif(sources>1) from local0 where annual group by 1 order by 1""").fetchall()],
        times=[list(r) for r in q("""select delta_seconds,count(*) from verified group by 1 order by 1""").fetchall()])
def run():
    guard(OUT,5<<30)
    with connect() as db:
        pins={str(SCRIPT):sha(SCRIPT)}
        load(db,pins,DOC,SRC,[('文件对照','docs')])
        stats=scan(db,pins)
        finish(db,OUT,REPORT,[('原件回读','verified','rel'),('申报对应','local0','cik,adsh')],pins,stats,POLICY)
if __name__=='__main__':
    with external_output_lock(M/'早期上市资料.lock'):run()
