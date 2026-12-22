"""Reconcile the single 20-F attachment count exception with the SEC's alternative representations."""
import hashlib,json,zipfile,re
from pathlib import Path
from collections import Counter
from center import M,V,read,check,guard,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from symbol_filings import RAW
from filing_directory_match import compare
from filing_directory_check import inspect
from filing_family_envelope import PROOF as SOURCE,SOURCE as FILES,SCOPE,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'申报附件清单交叉比对'/sha(SCRIPT)[:16]
PROOF=OUT/'目录复验.json'
K='0001493152-25-020325'
ROOT=RAW/'1976695/000149315225020325'
ASSETS={K+'-index.htm':'eac5e9efef10086b6c938cb60f4fac3b93a7e669300e9b5ab871c8e43d884b83',
 'index.json':'09b400651d91978230e0218aa8f6ad4870b24d7bed24f066cd2e6e99932245fa',
 K+'-index.json':'779290dd8f4704f1d16057e2937b8c260e7647b601e3028a5892d0fe11dc2905',
 K+'.zip':'58d336a9919502d56544a97013697766e41b0680878f8768e08ef6be72d2dc47'}
POLICY=dict(BASE,目标='对照完整 TXT、SEC 两个在线索引、目录清单和全件压缩包。核查每个已列名附件及疑似缺项。',判断规则='按编号、名称、类型、字节和原件摘要双向核对。按申报封装解码二进制，不改变原始件。仅在内嵌链接确实指向 XML 时分开展示名。',业务边界='申报头数与压缩包外部长度矛盾保持未解。不同封装共享来源，不能视为相互独立的历史证据。')
def binary(b,name):
    lines=b.splitlines()
    check(lines[1]==b'begin 644 '+name.encode() and lines[-1]==b'end','二进制头')
    result=bytearray()
    for s in lines[2:-1]:
        if not s:continue
        size=(s[0]-32)&63
        check(size<=45 and len(s)<=1+4*((size+2)//3) and all(32<=n<=96 for n in s),'编码行')
        # SEC trims trailing zero sextets (ASCII spaces). Require byte equality to the ZIP afterwards.
        s=s.ljust(1+4*((size+2)//3),b' ')
        buf=bytearray()
        for i in range(1,len(s),4):
            a,c,d,e=((u-32)&63 for u in s[i:i+4])
            buf.extend(((a<<2)+(c>>4),((c&15)<<4)+(d>>2),((d&3)<<6)+e))
        result.extend(buf[:size])
    return bytes(result)
def digest(b):return hashlib.sha256(b).hexdigest()
def lf(b):return b.replace(b'\r\n',b'\n')
def run():
    guard(OUT,3<<30);src=read(SOURCE);t=read(SCOPE)['tasks'][K];p=FILES/(K+'.json');d=read(p)
    check(sha(SOURCE)=='669f2a1ec50660f8bb625e3fcb0c856d76cee5ad7938ea85d3d35ed9eac3fed2'
          and src['plan']==sha(PLAN) and src['review']==[K] and sha(p)==src['documents'][K]['source'],'范围')
    refs={}
    for fn,h in ASSETS.items():
        f=ROOT/fn;m=ROOT/(fn+'.json');receipt=read(m)
        check(sha(f)==h==receipt['sha256'] and receipt['bytes']==f.stat().st_size
            and receipt['url']=='https://www.sec.gov/Archives/edgar/data/'+str(f.relative_to(RAW)),'回执')
        refs[str(f)]=h;refs[str(m)]=sha(m)
    index=ROOT/(K+'-index.htm');summary=compare(K,index,d['header'])
    check(inspect(K,index,summary)=='COUNT_REVIEW' and summary['header_agrees'] and summary['json_clock_agrees'],'目录')
    info=read(ROOT/(K+'-index.json'));web=info['filingInfo'];online=info['filingDocs']
    check(web['accno']==K and web['type']==t['form'] and web['period']==t['reportDate'] and web['withdrawn-flag']=='N'
          and web['acceptance-datetime']==summary['stamp'] and web['filing-date']==t['filingDate'],'对象')
    listing=read(ROOT/'index.json')['directory'];items={a['name']:a for a in listing['item']}
    docs=d['header']['docs'];names={a['name'] for a in docs.values()}
    other={K+suffix for suffix in ['-index.html','-index.json','-index-headers.html','.zip','.txt']}
    check(len(items)==len(listing['item']) and len(names)==len(docs)==113 and set(items)==names|other,'全目录')
    rows=online['format-files']['files']+[x['file'] for x in online['data-files']['files']]
    check(len(rows)==len(summary['listed'])+2==27 and {str(x['seq']):[x['doc'],x['type']] for x in rows if 'seq' in x}==summary['listed'],'在线清单')
    sizes={x['doc']:x['size'] for x in rows}
    raw=(ROOT/(K+'.txt')).read_bytes();blocks=raw.split(b'<DOCUMENT>');archive=ROOT/(K+'.zip')
    check(len(raw)==t['size']==sizes[K+'.txt'] and digest(raw)==d['receipt']['digest'] and len(blocks)==114,'完整文本')
    with zipfile.ZipFile(archive) as z:
        check(len(z.infolist())==116 and set(z.namelist())==names|{K+'.txt',K+'-index.htm',K+'-index.json'}
              and sum(v.file_size for v in z.infolist())<64000000 and z.testzip() is None,'包成员和 CRC')
        whole=z.read(K+'.txt');check(lf(whole)==raw,'换行以外差异')
        entry=json.loads(z.read(K+'-index.json'));filing=entry['filing-info'];desc=entry['filing-docs']['document']
        check(filing['accession-number']==K and filing['filer']['company-data']['cik']==t['cik']
          and filing['acceptance-datetime']==d['header']['received_new_york'] and len(desc)==len(docs)
          and int(filing['public-document-count'])==web['public-document-count']==summary['declared']==114,'包内清单')
        evidence={};aliases={};modes=Counter()
        for item in desc:
            seq=item['sequence'];a=docs[seq];name=a['name'];block=blocks[a['position']]
            check(a['kind']==item['type'] and seq not in evidence,'类型')
            if item['filename']!=name:
                check(name in ('FilingSummary.xml','form20-f_htm.xml') and item['filename']==name[:-4]+'.html'
                      and "href='xsl/"+name+"'" in item['file-href'],'别名')
                aliases[seq]=item['filename']
            b=block.partition(b'<TEXT>')[2].partition(b'</TEXT>')[0]
            check(digest(b)==a['body_sha256'],'原块')
            original=z.read(name)
            if name.endswith(('.jpg','.zip')):
                mode='binary';x=original;y=binary(b,name)
            else:
                x=lf(original)
                if x.startswith(b'<DOCUMENT>'):mode='wrapped';y=b'<DOCUMENT>'+block
                else:
                    mode='text';y=b.removeprefix(b'\n').removeprefix(b'<XBRL>\n').removesuffix(b'</XBRL>\n').removeprefix(b'<XML>\n').removesuffix(b'</XML>\n')
            check(x==y and len(x)==int(items[name]['size'])==sizes.get(name,len(x)),'内容 '+name)
            evidence[seq]=dict(name=name,mode=mode,archive=digest(original),compared=digest(x),size=len(x))
            modes[mode]+=1
        check(evidence.keys()==docs.keys(),'回查')
    risks=dict(header=web['public-document-count'],present=len(evidence),zip_listed=sizes[archive.name],zip_received=archive.stat().st_size)
    result=dict(policy=POLICY,program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,source=sha(SOURCE),assets=refs,
        listed=summary,files=evidence,modes=dict(modes),aliases=aliases,unresolved=risks,raw_zip_txt=digest(whole),
        raw_txt=digest(raw),differences=len(whole)-len(raw),references=[x['rid'] for x in d['results']],eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),risks,modes);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
