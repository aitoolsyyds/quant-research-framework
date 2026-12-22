"""Check DEI context against the period label, submission header and the actual cover. Never roll a date forward."""
import re,argparse,hashlib
from pathlib import Path
from collections import Counter
from xml.etree import ElementTree as ET
from center import V,M,sha,read,check,guard,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from filing_cross_timeline import SCOPE,DOCS,OUT as PRIOR,POLICY as BASE,SCRIPT as TIMELINE
from symbol_documents import parse
from filing_shift_facts import extract
from filing_revision_replay import parse as independent
SCRIPT=Path(__file__)
OUT=WORK/'期末四路核验'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='区分 SEC 目录、申报头、报表标注和该标注自身的期间。对已识别分歧回查封面和补充说明。',判断规则='只标记日期矛盾及已核对的日期用途。8-K 事件日不代表报表期末。另存申报头与实际文档数量和连续性。',独立验收='原件 SHA-256、两条 XML 解析路径、申报头和逐句正文定位。',完成条件='逐件复核，未确认的期间和附件数量保留，不把披露事件原因直接分派给各项金额。')
COVERS={
'0001013871-16-000022':('2015-12-31','2016-12-31','2015-12-31','LABEL_YEAR_CONFLICT',
    ['For the Fiscal Year ended December 31, 2015','(In millions, except per share amounts) 2015 2014 2013','Cost of operations 10,755 11,794 8,130']),
'0001104659-16-123679':('2016-04-26','2015-12-31','2015-12-31','EVENT_COVER_CONFLICT_DISCONTINUED_OPERATIONS',
    ['Date of report (Date of earliest event reported): May 26, 2016','for the year ended December 31, 2015','international social networking businesses as discontinued operations']),
'0001193125-14-220042':('2014-05-30','2013-12-31','2013-12-31','EVENT_WITH_ANNUAL_NOTE',
    ['Date of Report (Date of Earliest Event Reported): May 30, 2014','for the year ended December 31, 2013','revised solely to include the new footnote']),
'0001275158-16-000108':('2016-05-04','2016-03-29','2016-03-31','QUARTER_CONTEXT_CONFLICT',
    ['For the quarterly period ended March 29, 2016','Fiscal Quarter Ended March 29, 2016 March 31, 2015','Total revenue 113,986 105,761']),
'0001490281-17-000078':('2017-05-17','2016-12-31','2016-12-31','EVENT_WITH_DISCONTINUED_OPERATIONS',
    ['Date of Report (Date of earliest event reported): May 17, 2017','fiscal year ended December 31, 2016','businesses recently disposed of as discontinued operations'])}
def examine(k,t,d):
    ref=d['receipt'];h,texts=parse(t,ref);raw=Path(ref['path']).read_bytes()
    head=raw.partition(b'<DOCUMENT>')[0]
    period=re.findall(rb'(?m)^CONFORMED PERIOD OF REPORT:[ \t]*(\d{8})',head)
    dates=[x[:4]+'-'+x[4:6]+'-'+x[6:] for x in (v.decode() for v in period)]
    count=int(re.search(rb'PUBLIC DOCUMENT COUNT:\s*(\d+)',head)[1])
    seqs=sorted(map(int,h['docs']))
    check(h['checks']==d['checks'] and (count==len(seqs))==h['checks']['documents'],'头检查 '+k)
    labels=[];evidence=[]
    if d['state']=='READ':
        seq,xml=extract(raw,h)
        other,digest,cx,units,obs,_,_=independent(raw,{'DocumentPeriodEndDate'})
        check(other==seq and digest==hashlib.sha256(xml).hexdigest(),'实例')
        root=ET.fromstring(xml);ctx={c.get('id'):c for c in root.findall('{*}context')}
        for n,v in enumerate(root):
            if not v.tag.endswith('}DocumentPeriodEndDate') or '/dei/' not in v.tag:continue
            key=v.get('contextRef');c=ctx[key]
            if c.findtext('{*}entity/{*}identifier','').strip()!=t['cik'] or any(c.find('.//{*}'+x) is not None for x in ['segment','scenario']):continue
            end=c.findtext('{*}period/{*}endDate') or c.findtext('{*}period/{*}instant')
            labels.append([n,key,(v.text or '').strip() or None,end.strip() if end else None])
        other=[[n,a['contextRef'],s,cx[a['contextRef']].get('endDate') or cx[a['contextRef']].get('instant')] for n,ns,tag,a,s in obs
            if '/dei/' in ns and cx[a['contextRef']].get('identifier')==t['cik'] and not cx[a['contextRef']].get('dim')]
        check(other==labels and sorted(set(z[2] for z in labels))==d['labels'].get('DocumentPeriodEndDate',[]),'日期标签 '+k)
    value=sorted(set(z[2] for z in labels));ends=sorted(set(z[3] for z in labels))
    code='UNREVIEWED'
    if k in COVERS:
        index,label,end,code,quotes=COVERS[k]
        check([index]==dates==[t['reportDate']] and value==[label] and ends==[end],'日期复现')
        key=h['primary'][0];s=texts[key]
        for token in quotes:
            offset=s.index(token)
            evidence.append(dict(seq=key,digest=h['docs'][key]['body_sha256'],offset=offset,quote=token))
    return dict(program=sha(SCRIPT),filing=k,form=t['form'],header=dates,index=t['reportDate'],labels=labels,
        header_match=bool(t['reportDate'] and dates==[t['reportDate']]),label_match=bool(t['reportDate'] and value==[t['reportDate']]),
        context_match=bool(labels and all(x[2] and x[2]==x[3] for x in labels)),declared=count,actual=len(seqs),
        consecutive=seqs==list(range(1,len(seqs)+1)),cover=code,evidence=evidence,receipt=ref,eligible=False)
def run(name):
    check(re.fullmatch(r'时点复验-\d+-[0-9a-f]{16}\.json',name) is not None,'文件名')
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    p=PRIOR/name;prior=read(p);src=DOCS/prior['file'];doc=read(src);cfg=read(SCOPE)
    check(sha(src)==prior['documents'] and sha(SCOPE)==doc['source']==prior['source'] and sha(TIMELINE)==prior['program'] and sha(PLAN)==doc['plan'],'来源')
    files={};issues={};combos=Counter();attachments=Counter();changed=Counter();done=0
    for k,h in doc['files'].items():
        q=DOCS/(k+'.json');check(sha(q)==h,'原件记录');d=read(q);t=cfg['tasks'][k]
        dest=OUT/(k+'.json')
        if not dest.exists():
            save_new(dest,examine(k,t,d));done+=1
            if done%100==0:print(done,flush=True)
        a=read(dest);check(a['receipt']==d['receipt'] and a['program']==sha(SCRIPT) and a['filing']==k and a['index']==t['reportDate'],'复用')
        files[k]=sha(dest)
        mismatch=[f for f in ('header_match','label_match','context_match') if not a[f]]
        if mismatch:issues[k]=dict(flags=mismatch,cover=a['cover'])
        combos['+'.join(mismatch) or 'CONSISTENT']+=1
        attachments[str(a['actual']-a['declared'])+('_ORDERED' if a['consecutive'] else '_GAPS')]+=1
    for i in prior['risks']:
        k=cfg['events'][i]['acc']
        changed['PENDING' if k not in files else issues.get(k,{}).get('cover','CONSISTENT')]+=1
    check(sum(changed.values())==192 and len(files)==len(doc['files']),'覆盖')
    result=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,source=sha(SCOPE),timeline=sha(p),files=files,issues=issues,
        counts=dict(combos),attachments=dict(attachments),changed=dict(changed),pending=doc['pending'],eligible=False,applied=0)
    dest=OUT/name.replace('时点复验','期末复验');print(dest.name,save_new(dest,result),combos,attachments,changed,flush=True);check(read(dest)==result,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--report',required=True)
    with external_output_lock(M/'中心.lock'):run(p.parse_args().report)
