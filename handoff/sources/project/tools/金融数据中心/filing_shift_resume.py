"""Continue the frozen accession list with strict handling of SEC legacy envelope endings."""
import argparse,hashlib,os,re,time
from pathlib import Path
from urllib.request import Request,urlopen
from center import M,V,now,guard,read,sha,check,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from filing_shift_sources import SCRIPT as ORIG,OUT as ORIGINAL,SCOPE,FILES,scope,path,accepted,RAW,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'财务期间例外原件续取'/sha(SCRIPT)[:16]
BOUND=OUT/'依据.json'
COMPLETE=OUT/'复验.json'
OPEN=b'-----BEGIN PRIVACY-ENHANCED MESSAGE-----'
CLOSE=b'-----END PRIVACY-ENHANCED MESSAGE-----'
SEC=b'</SEC-DOCUMENT>'
POLICY=dict(BASE,判断规则='保持既定176件和索引字节数不变。裸件仅允许标准闭合。旧信封必须首尾配对、内层唯一闭合且无多余内容。封装结构检查不验证数字签名。',
    失败恢复='首次误判件保留失败记录，以另一次同址完整响应比对中断件。拒绝替换不同内容。继续仅取缺件，真实异常单列，拒绝或限流即停。')
def structure(raw,k):
    body=raw.rstrip(b'\r\n')
    lines=body.split(b'\n',1)
    wrapped=lines[0].rstrip(b'\r')==OPEN
    if wrapped:
        last=body.rsplit(b'\n',1)
        if len(last)!=2 or last[1]!=CLOSE:return None
        body=last[0].rstrip(b'\r\n')
    if (not body.endswith(SEC) or raw.count(CLOSE)!=int(wrapped) or raw.count(OPEN)!=int(wrapped)
        or raw.count(SEC)!=1 or raw.count(b'<SEC-DOCUMENT>')!=1 or (not wrapped and not raw.startswith(b'<SEC-DOCUMENT>'))
        or b'<DOCUMENT>' not in body or k.encode() not in body.partition(b'<DOCUMENT>')[0]):return None
    return 'WRAPPED' if wrapped else 'STANDARD'
def tests():
    k='0000950123-10-070183'
    row=read(SCOPE)['tasks'][k]
    f=path(row);piece=f.with_suffix('.part')
    raw=(f if f.exists() else piece).read_bytes()
    check(len(raw)==row['size'] and hashlib.sha256(raw).hexdigest()=='9b2ac8c68b8b8157167447bca6af65bd6ca30ec97c24c243f2ecf2253da4d068','中断件')
    plain=raw[raw.index(b'<SEC-DOCUMENT>'):raw.index(SEC)+len(SEC)]
    cases=[(raw,'WRAPPED'),(plain,'STANDARD'),(raw.rstrip()[:-1],None),(raw.replace(SEC,b''),None),
        (plain[:-1],None),(plain+b'\n'+CLOSE,None),(raw+b'junk',None),(raw.replace(OPEN,b''),None),
        (raw.replace(CLOSE,b''),None),(raw.replace(SEC,SEC+SEC),None),(plain+b'\n<SEC-DOCUMENT>',None)]
    check(all(structure(d,k)==expected for d,expected in cases) and structure(raw,'invalid-id') is None,'反例')
    return len(cases)+1

def retrieve(row,key):
    f=path(row)
    guard(f,4<<30)
    f.parent.mkdir(exist_ok=True,parents=True)
    piece=f.with_suffix('.part')
    meta=f.with_suffix('.txt.json')
    k=row['accessionNumber'];n=row['size']
    check(not f.exists() and not meta.exists(),'禁止覆盖')
    relative=str(f.relative_to(RAW))
    check(re.fullmatch(r'\d+/\d{18}/\d{10}-\d\d-\d{6}\.txt',relative),'路径')
    url='https://www.sec.gov/Archives/edgar/data/'+relative
    time.sleep(1.1)
    with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=65) as r:
        length=r.headers.get('Content-Length')
        check(r.status==200 and r.geturl()==url and (not length or int(length)==n),'响应')
        raw=r.read(n+1)
    form=structure(raw,k)
    check(form and len(raw)==n,'结构或长度')
    guard(f,3<<30)
    repeat=piece.exists()
    if repeat:check(piece.read_bytes()==raw,'已有中断件内容有差异')
    else:
        with piece.open('xb') as w:
            w.write(raw);w.flush();os.fsync(w.fileno())
    digest=hashlib.sha256(raw).hexdigest()
    check(sha(piece)==digest and not f.exists(),'摘要')
    save_new(meta,dict(at=now(),sha256=digest,bytes=n,url=url,length=length,binding=sha(SCOPE),program=sha(SCRIPT),
        resume=key,envelope=form,duplicate_read=repeat))
    piece.rename(f)
def run(limit):
    guard(OUT,4<<30)
    c=read(SCOPE)
    check(sha(SCOPE)=='76a4575ce51a80578f25d7451bf60afdb3a3cfa2f7b97872c0ab237571248859' and c==scope(),'上游')
    errors={str(p):sha(p) for p in ORIGINAL.glob('*failed*.json')}
    check(len(errors)==1 and read(Path(next(iter(errors))))['key']=='0000950123-10-070183','故障范围')
    case_count=tests()
    OUT.mkdir(exist_ok=True,parents=True)
    key=save_new(BOUND,dict(scope=sha(SCOPE),policy=POLICY,original=sha(ORIG),program=sha(SCRIPT),plan=sha(PLAN),
        version=RULE,snapshot=V,errors=errors,tests=case_count,eligible=False))
    count=0;docs={};formats={}
    for k in c['order']:
        row=c['tasks'][k]
        f=path(row)
        if not f.exists():
            if count>=limit or list(OUT.glob(k+'-failed-*.json')):continue
            count+=1
            try:retrieve(row,key)
            except Exception as exc:
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),binding=key,key=k,code=getattr(exc,'code',None),
                    kind=type(exc).__name__,retry_after=getattr(exc,'headers',{}).get('Retry-After')))
                raise
        docs[k]=accepted(row)
        formats[k]=structure(f.read_bytes(),k)
        check(docs[k]['same_length'] and formats[k],'完整性 '+k)
        if count and count%10==1:print(len(docs),k,formats[k],flush=True)
    if len(docs)==len(c['tasks']):
        check(c==scope(),'版本变化')
        digest=save_new(FILES,dict(binding=sha(SCOPE),files=docs,eligible=False))
        print(save_new(COMPLETE,dict(binding=key,files=digest,formats=formats,eligible=False)))
    print('checked',len(docs),'wrapped',list(formats.values()).count('WRAPPED'),'missing',len(c['tasks'])-len(docs))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit
    check(0<=n<=176,'请求数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
