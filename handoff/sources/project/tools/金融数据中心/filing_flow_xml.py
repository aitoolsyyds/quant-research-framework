"""Trace signed and unit leads to original SEC XML, with an independent Expat read."""
from pathlib import Path
from collections import defaultdict,Counter
from xml.etree.ElementTree import ParseError
from xml.parsers.expat import ExpatError
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_flow_patterns_check import PROOF as EARLIER
from filing_flow_resume import BOUND,SCOPE,path,accepted,structure,PROOF as COMPLETE,ALL,POLICY as BASE
from filing_revision_full import inspect,SCRIPT as READER
from filing_revision_replay import replay,SCRIPT as OTHER
from filing_shift_facts import SCRIPT as EXTRACT
from symbol_documents import SCRIPT as DOCS
SCRIPT=Path(__file__)
OUT=WORK/'方向与量级原报双读'/sha(SCRIPT)[:16]
FREEZE=OUT/'字段.json'
REPORT=OUT/'全部.json'
POLICY=dict(BASE,目标='按 218 个申报号、315 个字段核对 XBRL 原标签。逐件标明头部和附件的未决情况，区分源文件结构、标签值和原报正文。',
 判断规则='以两套 XML 读取方法按主体、无分部语境、期间、单位、标准标签、顺序、金额和小数位核对原始文档。文件损坏和历史封装异常保留位置，独立追查。数字差异不作替换。',
 独立验收='ElementTree 和 Expat 分别对照原载荷与公司事实，重复、空值、单位缺失、解析失败及多重语境均保留。')
def schedule():
    check(sha(EARLIER)=='2faa82a188256aabaa4aebf596b3b7a871766f9ed81c792716977ba4fa7d9174' and
        sha(BOUND)=='4ebfc9fd16b5ab3ec24cd122d3eb6e558e1d9706a5be29f0360048379cdce4ae' and sha(SCOPE)==read(BOUND)['scope'],'绑定')
    src=read(SCOPE);targets=defaultdict(list)
    for i,v in enumerate(src['rows']):
        targets[v['acc']].append(dict(ordinal=i,item=v['item'],code=v['ticker'],tag=v['tag'],ns=v['ns'],cik=v['cik'],
            role=v['priority'],unit=v['currency'],start=v['begin_day'],end=v['reportperiod'],reference=v['raw_value']))
    check(len(targets)==218 and len(src['rows'])==315 and targets.keys()==src['tasks'].keys(),'申报范围')
    return src,dict(targets)
def run():
    guard(OUT,5<<30);src,targets=schedule()
    OUT.mkdir(exist_ok=True,parents=True)
    key=save_new(FREEZE,dict(program=sha(SCRIPT),libraries={p.name:sha(p) for p in [READER,OTHER,EXTRACT,DOCS]},
       snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,scope=sha(SCOPE),binding=sha(BOUND),earlier=sha(EARLIER),targets=targets,eligible=False))
    hashes={};flags=Counter();counts=Counter();errors={};pending=[]
    complete=COMPLETE.exists()
    if complete:
        check(read(COMPLETE)['source']==sha(ALL) and read(ALL)['binding']==sha(SCOPE),'原件收据')
        allrefs=read(ALL)['files']
    for k in src['order']:
        row=src['tasks'][k];f=path(row);out=OUT/(k+'.json')
        if not f.exists():
            check(not out.exists(),'原件缺失')
            pending.append(k);continue
        ref=accepted(row)
        check(ref['same_length'] and structure(f.read_bytes(),k),'原件')
        if complete:check(ref==allrefs[k],'申报回读')
        if not out.exists():
            doc=dict(ref=ref,binding=key,eligible=False)
            try:
                doc['detail']=inspect(row,ref,targets[k])
                doc['replay']=replay(row,doc)
            except (ValueError,ParseError,ExpatError,KeyError,IndexError) as e:
                doc['exception']=dict(kind=type(e).__name__,reason=str(e)[:200],fields=len(targets[k]))
            save_new(out,doc)
        doc=read(out)
        check(doc['ref']==ref and doc['binding']==key and not doc['eligible'],'绑定回读')
        hashes[k]=sha(out)
        if 'exception' in doc:
            errors[k]=doc['exception'];counts['PENDING']+=len(targets[k])
        else:
            d=doc['detail'];x=doc['replay']
            check([m['request'] for m in d['matches']]==targets[k] and len(x['items'])==len(targets[k]),'逐项')
            flags.update(d['flags'])
            if not x['header_period']:flags['report_period']+=1
            counts.update(v['status'] for v in x['items'])
        if len(hashes)%50==0:print(len(hashes),len(errors),flush=True)
    check(sum(counts.values())+sum(len(targets[k]) for k in pending)==315,'完整性')
    if complete and not pending:
        summary=dict(version=RULE,snapshot=V,plan=sha(PLAN),binding=key,source=sha(COMPLETE),files=hashes,flags=dict(flags),
             counts=dict(counts),errors=errors,eligible=False,corrected=0)
        print(save_new(REPORT,summary));check(read(REPORT)==summary,'读回')
    print(len(hashes),counts,flags,len(pending),len(errors),list(errors.items())[:3])
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
