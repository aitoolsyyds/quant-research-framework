"""Record every named component, header exception, and impacted historical usage without releasing data."""
import json,zipfile,re
from pathlib import Path
from collections import Counter
from filing_usage_packs import (M,V,WORK,PLAN,RULE,RAW,guard,check,read,save_new,sha,external_output_lock,
    PACK,BATCH,TASK,RECEIPT,validate)
from filing_usage_directories import INDEX,BIND,SCOPE,FINAL,scope
from symbol_documents import parse
from filing_directory_match import compare
from filing_directory_check import inspect
from filing_family_directory import lf,digest,binary
SCRIPT=Path(__file__)
OUT=WORK/'引用目录与封装双查'/sha(SCRIPT)[:16]
PROOF=OUT/'正文与完整包复验.json'
def match(block,name,original):
    body=block.partition(b'<TEXT>')[2].partition(b'</TEXT>')[0]
    for dot in (False,True):
        def form(x):return re.sub(rb'(?m)^\.\.',b'.',x) if dot else x
        if body.startswith(b'\nbegin '):
            try:expected=binary(form(body),name)
            except (ValueError,IndexError,RuntimeError,AssertionError):continue
            if expected==original:return 'BINARY',dot,len(expected)
        else:
            wrapper=b'<DOCUMENT>'+block
            simple=body.removeprefix(b'\n').removeprefix(b'<XBRL>\n').removesuffix(b'</XBRL>\n').removeprefix(b'<XML>\n').removesuffix(b'</XML>\n')
            for mode,src in [('WRAPPED',wrapper),('TEXT',simple)]:
                if form(src)==lf(original):return mode,dot,len(lf(original))
    return 'REVIEW',None,None
def verify(ref):
    p=Path(ref['path']);m=Path(str(p)+'.json');r=read(m)
    check(sha(p)==ref['digest']==r['sha256'] and r['bytes']==p.stat().st_size and sha(m)==ref['receipt']
        and r['url']=='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(RAW)),'摘要 '+p.name)
    return p
def review(k,t,row,page,listing,archive):
    p=verify(page);d=verify(listing);z=verify(archive)
    h,_=parse(t['task'],t['ref']);v=compare(k,p,h)
    check(inspect(k,p,v)=='COUNT_REVIEW' and v['header_agrees'] and v['json_clock_agrees'],'计数 '+k)
    validate(d.read_bytes(),k,'directory');validate(z.read_bytes(),k,'archive')
    items={x['name']:x for x in read(d)['directory']['item']}
    docs=h['docs'];names={i['name'] for i in docs.values()}
    check(len(names)==len(docs),'重名')
    other={k+s for s in ['-index.html','-index.json','-index-headers.html','.zip','.txt']}
    raw=Path(t['ref']['path']).read_bytes();blocks=raw.split(b'<DOCUMENT>')
    with zipfile.ZipFile(z) as a:
        whole=a.read(k+'.txt');info=json.loads(a.read(k+'-index.json'));meta=info['filing-info']
        desc=info['filing-docs']['document'];entries={i['sequence']:i for i in desc}
        expected=names|{k+'-index.htm',k+'-index.json',k+'.txt'}
        check(meta['accession-number']==k and len(entries)==len(desc),'包内对象')
        clocks=meta['acceptance-datetime']==h['received_new_york']
        checks=dict(raw=lf(whole)==raw,clock=clocks,count=int(meta['public-document-count'])==v['declared'],
            sequence=entries.keys()==docs.keys(),issuer=t['task']['cik'] in h['issuers'],form=meta['type']==h['form'],
            primary=h['checks']['primary'],length=h['checks']['bytes'])
        results={}
        for seq,item in docs.items():
            name=item['name'];entry=entries.get(seq,{})
            alias=(name.endswith('.xml') and entry.get('filename')==name[:-4]+'.html'
                    and "href='xsl/"+name+"'" in entry.get('file-href',''))
            okay=entry.get('type')==item['kind'] and (entry.get('filename')==name or alias)
            block=blocks[item['position']]
            b=block.partition(b'<TEXT>')[2].partition(b'</TEXT>')[0]
            check(digest(b)==item['body_sha256'],'源块')
            member=a.read(name) if name in a.namelist() else None
            mode,dot,size=match(block,name,member) if member is not None else ('ABSENT',None,None)
            declared=items.get(name,{}).get('size')
            results[seq]=dict(name=name,role='LISTED' if seq in v['listed'] else v['extra'][seq][-1],
                body=digest(b),member=digest(member) if member is not None else None,alias=alias,identity=okay,
                mode=mode,dot=dot,size=size,directory_size=declared,size_match=size is not None and str(size)==str(declared))
        return dict(page=v,task_checks=h['checks'],checks=checks,header_gap=v['declared']-len(docs),
            archive_bytes=z.stat().st_size,advertised=row['size'],zip_diff=z.stat().st_size-row['size'] if row['size'] is not None else None,
            whole=digest(whole),directory_missing=sorted(names-items.keys()),directory_extra=sorted(items.keys()-names-other),
            archive_missing=sorted(expected-set(a.namelist())),archive_extra=sorted(set(a.namelist())-expected),
            results=results,prior=t['prior'],cumulative=t['cumulative'],eligible=False)
def run():
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    check(read(BIND)==scope() and read(INDEX)['scope']==sha(BIND) and
        sha(INDEX)=='f294c0afcfcb20f116b7555559cbde5eecf9936ab1c951720c7710fb6ad36023' and
        sha(RECEIPT)=='7d48e28451dc6391bb094dbe0d1232cb9b17569bdf1325636a8151621aa786cb'
        and read(RECEIPT)['task']==sha(TASK) and read(BATCH)['source']==sha(RECEIPT) and
        read(PACK)['task']==sha(BATCH) and read(PACK)['files'].keys()==read(BATCH)['targets'].keys(),'绑定')
    tasks=read(TASK)['rows'];pages=read(INDEX)['files'];files=read(RECEIPT)['files'];more=read(PACK)['files']
    rows=read(BIND)['rows'];details={};counts=Counter();modes=Counter();diff=Counter()
    for k,t in rows.items():
        z=more[k] if k in more else files[k+'-archive']
        r=review(k,t,tasks[k],pages[k],files[k+'-directory'],z)
        details[k]=save_new(OUT/(k+'.json'),r)
        counts['gap_'+str(r['header_gap'])]+=1
        diff[str(r['zip_diff'])]+=1
        counts['header_gap']+=r['header_gap']
        counts['overlap']+=int(t['cumulative'])
        counts['text_equal']+=int(r['checks']['raw'])
        counts['other_checks']+=int(all(r['checks'].values()))
        for key in ['directory_missing','directory_extra','archive_missing','archive_extra']:counts[key]+=len(r[key])
        for x in r['results'].values():
            modes[x['mode']]+=1
            counts['members']+=1
            counts['named']+=int(x['role']=='LISTED')
            counts['alias']+=int(x['alias'])
            counts['identity']+=int(x['identity'])
            counts['size_match']+=int(x['size_match'])
            counts['dot']+=int(bool(x['dot']))
    cfg=read(SCOPE);uses=[];events=cfg['events']
    for i,u in enumerate(cfg['uses']):
        def hit(ids):return sorted({events[j]['acc'] for j in ids}&rows.keys())
        ends=hit([u['origin'],*u['latest']]);all_refs=hit(j for j,_ in u['positions'])
        uses.append(dict(ordinal=i,key=u['key'],ends=ends,all_refs=all_refs,changed=u['state']=='CHANGE',eligible=False))
    for name in ['ends','all_refs']:
        counts[name]=sum(bool(x[name]) for x in uses)
        counts[name+'_changed']=sum(bool(x[name]) and x['changed'] for x in uses)
    check(len(details)==70 and len(uses)==1265 and sum(x['changed'] for x in uses)==53,'使用范围')
    result=dict(program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),inputs={str(f):sha(f) for f in [BIND,INDEX,TASK,RECEIPT,BATCH,PACK,SCOPE,FINAL]},
        policy=dict(read(BATCH)['policy'],内容核查='分别比对原字节、回车换行、文本封装、二进制编码和行首重复点。转换仅限比对，须与包内成员逐字节一致。',限制='计数差额、压缩包长度、版本变动和实际缺件分列。同一 SEC 不同表达不作为独立来源。'),
        details=details,counts=dict(counts),modes=dict(modes),differences=dict(diff),uses=uses,eligible=False,applied=0)
    print(save_new(PROOF,result),counts,modes,diff,flush=True)
    check(read(PROOF)==result and all(sha(OUT/(k+'.json'))==h for k,h in details.items()),'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
