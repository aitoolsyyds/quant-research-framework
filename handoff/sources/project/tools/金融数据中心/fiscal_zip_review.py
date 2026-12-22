"""Independently match embedded EDGAR XBRL ZIPs to the full submissions. Never extract to disk."""
import binascii
from collections import Counter
from decimal import Decimal
from pathlib import Path
import hashlib
import io
import re
from zipfile import ZipFile
from center import M,V,guard,read,check,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from fiscal_submissions import OUT as SUB,scope,RAW,DOC
from fiscal_attachments import OUT as AT,POLICY as PRIOR,instance,envelope,plain
from fiscal_xml_recheck import inspect
from fiscal_scale import strip

SCRIPT=Path(__file__)
OUT=WORK/'申报附件包复核'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='从申报的独立附件 ZIP 重新取得实例或行内文件，核实附件清单、主体和资产金额。',
 范围='全部补取的申报原件和所有内嵌 ZIP 成员，逐个保留附件差异。禁止将 SEC 同源载体算成多个独立来源。',
 输入='SEC 完整 SGML、已验原件、附件定位、实例与行内核对、季度包字段和旧试算键。',
 输出='逐件文档数、缺口、附件序号及哈希、ZIP CRC、差异类型、期末总资产和单位。保留原文及两路提取结果。',
 判断规则='无网络且不解压至文件系统。原始成员分别核字节、空白差异、不同内容和金额，不将附件存在当作整份申报完整。',
 独立验收='按行和完整文件的原始索引分别校验 SGML 文档数与定位。按独立 ZIP 目录重读资产，不根据数值选择表单或主体。',
 完成条件='所有目标逐份有证据。金额一致也不自动消除申报数量、历史币种、身份或版本差异。')

def digest(data):
    return hashlib.sha256(data).hexdigest()

def binary(text,name):
    rows=text.strip().splitlines()
    check(re.fullmatch(br'begin [0-7]{3} '+re.escape(name.encode()),rows[0]) and rows[-1]==b'end','binary header')
    buf=bytearray()
    for line in rows[1:-1]:
        if not line:
            continue
        size=(line[0]-32)%64
        if line.startswith(b'..') and len(line)==2+4*((size+2)//3):
            line=line[1:]
        check(size<=45 and len(line)<=1+4*((size+2)//3) and all(32<=v<=96 for v in line),'uuencode')
        # Some final lines have non-zero padding bits. The line length byte fixes the valid payload.
        buf.extend(binascii.a2b_uu(b'M'+line[1:])[:size])
    return bytes(buf)

def package(raw,record):
    check(digest(raw)==record['file'] and len(record['files'])==raw.splitlines().count(b'<DOCUMENT>')==
          raw.splitlines().count(b'</DOCUMENT>'),'document counts')
    index={}
    for item in record['files']:
        chunk=raw[item['start']:item['end']]
        check(digest(chunk)==item['sha256'] and item['filename'] not in index,'member offsets')
        index[item['filename']]=item
    name,=[name for name,v in index.items() if v['type']=='ZIP']
    def get(k):
        return raw[index[k]['start']:index[k]['end']]
    data=binary(get(name),name)
    ledger={}
    contents={}
    with ZipFile(io.BytesIO(data)) as z:
        check(len(set(z.namelist()))==len(z.namelist()) and sum(i.file_size for i in z.infolist())<384<<20
              and z.testzip() is None,'zip integrity')
        for item in z.infolist():
            k=item.filename
            check(k in index,'member missing from SGML')
            blob=z.read(k)
            graphic=index[k]['type']=='GRAPHIC'
            original=binary(get(k),k) if graphic else envelope(get(k))
            if graphic:
                status='BINARY_MATCH' if original==blob else 'BINARY_DIFFERENCE'
            else:
                a=original.replace(b'\r\n',b'\n').strip()
                b=blob.replace(b'\r\n',b'\n').strip()
                status='CONTENT_MATCH' if a==b else 'WHITESPACE' if a.split()==b.split() else 'CONTENT_DIFFERENCE'
                if status=='CONTENT_DIFFERENCE' and re.sub(br'(?m)^\.\.',b'.',a).split()==b.split():
                    status='DOUBLE_DOT'
                if status=='CONTENT_DIFFERENCE' and re.sub(br'</?R>',b'',b).split()==a.split():
                    status='REVISION_MARKUP'
            ledger[k]=dict(file=digest(blob),sgml=index[k]['sha256'],sequence=index[k]['sequence'],crc=item.CRC,status=status)
            contents[k]=blob
    return ledger,contents,digest(data)

def total(facts):
    return {(v['unit'],Decimal(v['number'])) for v in facts if not v['dimensional']}

def analyze(job,record,mapping):
    src=Path(record['path'])
    check(sha(src.with_suffix('.txt.json'))==record['meta'] and sha(src)==record['file'],'source')
    raw=src.read_bytes()
    ledger,data,archive=package(raw,record)
    check(len(mapping['instances'])==1,'instance scope')
    entry=mapping['instances'][0]
    direct=total(entry['rows'])
    if mapping['inline_files']:
        docs=[re.sub(br'^<\?xml[^>]*\?>',b'',envelope(data[name])).strip() for name in mapping['inline_files']]
        values,flags=inspect(b'<group>'+b'\n'.join(docs)+b'</group>',job)
        how='INLINE_GROUP'
    else:
        values,flags,_=instance(envelope(data[entry['file']]),job)
        how='STANDALONE'
    loaded=total(values)
    same=bool(loaded) and loaded==direct=={(job['unit'],Decimal(job['amount']))}
    count=int(record['declared'][0])
    actual=len(record['files'])
    physical=sum(r['type'] not in ('XML','ZIP','EXCEL','JSON') for r in record['files'])
    criterion='SAME' if count==actual else 'EXCLUDING_GENERATED' if count==physical else 'UNRESOLVED'
    doc,=[i for i in record['files'] if i['filename']==job['document']]
    path=Path(read(DOC/'逐件'/(job['accession']+'.json'))['original']['source'])
    a,b=plain(raw[doc['start']:doc['end']]),plain(path.read_bytes())
    conflict=None
    if a!=b:
        offset=next((p for p,(j,k) in enumerate(zip(a,b)) if j!=k),min(len(a),len(b)))
        conflict=dict(text_equal=strip(a.decode(errors='replace'))==strip(b.decode(errors='replace')),
                  byte_offset=offset,dot_only=(a[offset:offset+1]==b'.' and a[:offset]+a[offset+1:]==b),
                  original=a[max(0,offset-34):offset+14].decode(errors='replace'),
                  single=b[max(0,offset-34):offset+14].decode(errors='replace'))
    check(bool(conflict)==(mapping['primary']=='REVIEW'),'primary difference')
    return dict(zip=archive,method=how,ledger=ledger,values=values,issues=flags,assets_agree=same,primary_difference=conflict,
               declared=count,actual=actual,without_generated=physical,number_status=criterion,eligible=False)

def run():
    guard(OUT,4<<30)
    folder=OUT/'逐份'
    folder.mkdir(parents=True,exist_ok=True)
    inputs=scope()
    check(inputs==read(SUB/'范围.json'),'task')
    jobs=read(DOC/'范围.json')['jobs']
    summary=max(AT.glob('汇总-*.json'),key=lambda p:len(read(p)['records']))
    acquired=max(SUB.glob('附件覆盖-*.json'),key=lambda p:len(read(p)['records']))
    old=read(summary)
    evidence=read(acquired)
    check(set(old['records'])==set(inputs['targets'])==set(evidence['records']) and old['rule']==sha(AT/'规则.json')
          and evidence['rule']==sha(SUB/'范围.json')==read(AT/'规则.json')['scope'],'parent')
    rule=save_new(OUT/'范围.json',dict(version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,program=sha(SCRIPT),
        summary=str(summary),prior=sha(summary),full=str(acquired),receipts=sha(acquired)))
    proofs={}
    counts,stats,comp=Counter(),Counter(),Counter()
    for acc,cfg in inputs['targets'].items():
        p=AT/'逐件'/(acc+'.json')
        src=SUB/'逐件'/(acc+'.json')
        orig=read(src)['source']
        check(sha(p)==old['records'][acc] and sha(src)==evidence['records'][acc]==read(p)['evidence'] and
            sha(RAW/cfg['relative'])==orig['file'] and sha(DOC/'逐件'/(acc+'.json'))==cfg['primary'],'original')
        target=folder/(acc+'.json')
        data=analyze(jobs[acc],orig,read(p)['result'])
        proofs[acc]=save_new(target,dict(rule=rule,prior=sha(p),source=sha(src),result=data))
        counts.update(r['status'] for r in data['ledger'].values())
        stats[data['number_status']]+=1
        comp[data['method']]+=1
        comp['assets_agree']+=data['assets_agree']
        comp['primary_differences']+=bool(data['primary_difference'])
        comp['documents']+=data['actual']
        comp['months']+=len(jobs[acc]['months'])
    check(len(proofs)==len(inputs['targets']) and sha(SCRIPT)==read(OUT/'范围.json')['program'],'coverage')
    print(save_new(OUT/'包复核.json',dict(binding=rule,records=proofs,counts=dict(counts),doc_counts=dict(stats),
                summary=dict(comp),eligible=False)),len(proofs),dict(counts),dict(stats),dict(comp))

if __name__=='__main__':
    with external_output_lock(M/'完整申报包复查.lock'):
        run()
