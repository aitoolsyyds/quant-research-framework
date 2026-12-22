"""Bind the official ZIP without impersonating the unavailable direct SEC text response."""
import re,io,os,json,hashlib,zipfile
from pathlib import Path
from xml.etree import ElementTree as ET
from center import V,M,guard,sha,read,check,external_output_lock
from evidence import save_new
from governance import PLAN,WORK,RULE
from filing_family_zip import OUT as OLD,NOTE,BOUND,K,RAW,SCRIPT as PREV,POLICY as BASE
from filing_amendment_family import SCOPE,FS,path,structure
from filing_amendment_forms_check import inspect
from filing_amendment_coverage import facts
SCRIPT=Path(__file__)
OUT=WORK/'申报压缩包逐件复验'/sha(SCRIPT)[:16]
REPORT=OUT/'全件.json'
TXT=OUT/'标准换行'/ (K+'.txt')
FAIL=OLD/'失败.json'
POLICY=dict(BASE,目标='重查文件数量差异并验证 SEC 官方压缩包中全部成员，保留原件与转换关系。',判断规则='目录数量为原始提交件数。附加件按内嵌索引、说明与报表清单验证。只为解析将 CRLF 替换为 LF，保留原包与转换前后摘要。',业务边界='直接 TXT 地址仍返回 502。ZIP 内完整文件及其正文、实例、财报金额证据单列，禁止虚构直接下载成功或独立来源。')
def digest(b):return hashlib.sha256(b).hexdigest()
def lf(b):return b.replace(b'\r\n',b'\n')
def run():
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    note=read(NOTE);p=Path(note['index']);task=read(BOUND)['pending'][K]['task'];f=p.with_name(K+'.zip');temp=f.with_suffix('.zip.part')
    check(sha(FAIL)=='69519fc786c8152f22d4c771c2391857f7b7d8d4a901f2fa99df9ef1d81843d3'
         and sha(PREV)=='2fcb14fe1a35bdbfa757178e9970bb51c456484fa6c7f5041180e6d8babb171e'
         and sha(NOTE)=='cc7b7a867f2d372ef9d2fb3cd55b1b6dd1609ba18b9dff2bb42c6038624d8c41'
         and sha(p)==note['digest']==read(FAIL)['index'] and sha(BOUND)==note['binding']
         and task==read(SCOPE)['tasks'][K] and sha(FS)==read(SCOPE)['facts'],'输入')
    source=temp if temp.exists() else f
    check(not source.is_symlink() and f.exists()!=temp.exists() and sha(source)=='873eb9b4868dac38fa42399724131a4459d387d03aa7dcb6176aeaabb214e869','压缩包')
    url='/Archives/edgar/data/'+str(f.relative_to(RAW))
    index=p.read_text()
    check('href="'+url+'"' in index and source.stat().st_size==1085369 and '1085369' in index,'官方目录')
    from symbol_documents import clean
    members={n:(kind,int(size)) for n,kind,size in re.findall(r' (mcy-[\w.-]+) (10-Q|EX-[\w.]+) (\d+)',clean(index))}
    with zipfile.ZipFile(source) as z:
        check(z.testzip() is None and len(set(z.namelist()))==len(z.infolist())==65 and len(members)==13,'成员')
        hashes={i.filename:[i.file_size,i.CRC,digest(z.read(i))] for i in z.infolist()}
        full=z.read(K+'.txt');raw=lf(full)
        check(len(raw)==task['size'] and raw.replace(b'\n',b'\r\n')==full and structure(raw,K),'可逆')
        internal=json.loads(z.read(K+'-index.json'));h=internal['filing-info'];docs=internal['filing-docs']['document']
        check(h['accession-number']==K and h['type']==task['form'] and h['filer']['company-data']['cik']==task['cik']
              and h['period']==task['reportDate'].replace('-','') and int(h['public-document-count'])==len(members),'索引匹配')
        blocks=raw.split(b'<DOCUMENT>')[1:]
        check(len(blocks)==len(docs)==62 and set(hashes)=={d['filename'] for d in docs}|{K+'.txt',K+'-index.json',K+'-index.htm'},'目录清单')
        check({d['filename'] for d in docs[:13]}==set(members),'声明范围')
        for i,(d,b) in enumerate(zip(docs,blocks,strict=True),1):
            name=d['filename'];head=b.partition(b'<TEXT>')[0].decode()
            check(d['sequence']==str(i) and all('\n<'+tag+'>'+v+'\n' in head for tag,v in
               [('SEQUENCE',str(i)),('TYPE',d['type']),('FILENAME',name)]),'序号、类型或文件名')
            if i>13:
                check(d['description']=='IDEA: XBRL DOCUMENT' and 'IDEA: XBRL DOCUMENT' in head,'附加文件')
                continue
            item=lf(z.read(name));kind,length=members[name]
            check(len(item)==length and d['type']==kind and item in b'<DOCUMENT>'+b,'申报单件')
        summary=ET.fromstring(z.read('FilingSummary.xml'))
        check({e.text for e in summary.findall('.//HtmlFileName')}=={n for n in hashes if re.fullmatch(r'R\d+\.htm',n)},'报告清单')
        check({e.text for e in summary.findall('./InputFiles/File')}=={n for n,(kind,_) in members.items() if kind.startswith('EX-101.')},'实例清单')
        differences={}
        for origin,ref in note['files'].items():
            standalone=Path(origin);b=standalone.read_bytes();archived=lf(z.read(standalone.name))
            check(digest(b)==ref['digest'] and sha(Path(origin+'.json'))==ref['source'],'分件')
            if standalone.name==task['primaryDocument']:
                tag,=re.findall(rb'<script type="text/javascript"  src="/[a-zA-Z0-9_/-]+"></script>(?=</body>)',b)
                check(archived.replace(b'</body>',tag+b'</body>')==b and b.count(tag)==1 and len(tag)==110,'正文逐字核对')
                differences[standalone.name]=dict(extra=len(tag),digest=digest(tag),location=b.index(tag),archive=digest(archived))
            else:
                check(standalone.suffix=='.xml' and archived==b,'分件实例')
                differences[standalone.name]=dict(extra=0,archive=digest(archived))
    meta=f.with_suffix('.zip.json')
    proof=dict(url='https://www.sec.gov'+url,index=sha(p),sha256=sha(source),bytes=source.stat().st_size,
            recovery=sha(SCRIPT),initial_attempt=sha(PREV),failure=sha(FAIL),download_time=None)
    save_new(meta,proof)
    if source==temp:
        check(not f.exists() and sha(temp)==proof['sha256'],'提交前')
        temp.rename(f)
    TXT.parent.mkdir(exist_ok=True)
    if not TXT.exists():
        part=TXT.with_suffix('.part')
        if not part.exists():
            with part.open('xb') as w:w.write(raw);w.flush();os.fsync(w.fileno())
        check(sha(part)==digest(raw) and not TXT.exists(),'转换')
        part.rename(TXT)
    check(sha(TXT)==digest(raw),'解析副本')
    receipt=save_new(TXT.with_suffix('.txt.json'),dict(source=str(f),original=sha(f),member=K+'.txt',before=digest(full),
         after=digest(raw),lines=full.count(b'\r\n'),method='CRLF_TO_LF',downloaded_directly=False,eligible=False))
    ref=dict(path=str(TXT),source=receipt,digest=sha(TXT),bytes=len(raw),same_length=True)
    targets=[r for r in read(FS)['rows'] if r['acc']==K]
    parsed=inspect(task,ref,targets);other=facts(task,ref,targets)
    check(parsed['state']==other['state']=='READ' and all(ok for k,ok in parsed['header']['checks'].items() if k!='documents')
         and len(targets)==len(parsed['results'])==1 and parsed['results'][0]['status']=='MATCH'
         and other['values'][str(targets[0]['rid'])]['amount']==targets[0]['raw_value'],'金额语境')
    doc=dict(policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),scope=sha(SCOPE),source=sha(NOTE),failed=sha(FAIL),
          archive=str(f),digest=sha(f),receipt=sha(meta),ref=ref,members=hashes,extra=differences,parsed=parsed,independent=other,eligible=False)
    print(save_new(REPORT,doc),len(hashes),len(members),parsed['results'][0]['status']);check(read(REPORT)==doc,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
