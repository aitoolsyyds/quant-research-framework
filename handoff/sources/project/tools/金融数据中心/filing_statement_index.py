"""Locate table rows from all 218 original HTML statements. Keep the row index independent of amounts."""
from pathlib import Path
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from html.parser import HTMLParser
import hashlib,re,gzip,json,os,tempfile
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_flow_trace import REPORT as TRACE,POLICY as BASE
from filing_flow_xml import SCOPE,path,accepted,OUT as DOCUMENTS
from filing_flow_statement import Reader
from symbol_documents import clean
SCRIPT=Path(__file__)
OUT=WORK/'原报主表逐行及单位'/sha(SCRIPT)[:16]
FREEZE=OUT/'冻结.json'
REPORT=OUT/'原表.json'
POLICY=dict(BASE,目标='逐件回读合并主件中的表格。抽取行文字、行号、偏移、此前正文及候选身份，分开原始列示和经济含义。',
 范围='全部 218 份，先旧试算相关 25 件，再其余 184 件，保留 9 份原对照。315 个字段完整绑定。',
 输入='实际 SEC 包内主件、原始回执、上次逐字段回查、结构化标签定位，固定附件名和表单。',
 判断规则='按原文顺序提取每个 tr，不按金额或方向筛行。二次独立 HTML 读取，报告不一致。其余文字只作查表线索。无单位、标题、位置或主体证据不得自动解释。',
 输出='主件与完整提交摘要，按字符位置回溯表格行及其前方说明，控件位置与范围分开保留。',
 独立验收='按原件单独重读行和主表表头，核日期、列、金额及单位，复算各业务勾稽。不得用数组同值代替主表。',
 失败恢复='逐申报号原子提交，拒绝哈希变化，单件保留原始呈现。')
def digest(b):return hashlib.sha256(b).hexdigest()
def config():
    check(sha(TRACE)=='34e443ce0dfb7c0da849501397497d64577f7617affe5fb6e87ec66bd72426a7','依据')
    trace=read(TRACE);src=read(SCOPE)
    order=trace['order']+sorted(set(trace['docs'])-set(trace['order']))
    check(len(order)==len(set(order))==218 and len(trace['fields'])==315 and set(order)==set(src['tasks']),'范围')
    return dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,source=sha(TRACE),scope=sha(SCOPE),
        order=order,eligible=False),trace,src
def body(t,ref):
    f=path(t);check(accepted(t)==ref,'提交')
    b=f.read_bytes()
    same=[]
    for blob in b.split(b'<DOCUMENT>')[1:]:
        h,sep,bod=blob.partition(b'<TEXT>')
        if sep and re.search(rb'(?m)^<FILENAME>'+re.escape(Path(t['primaryDocument']).name.encode())+rb'\s*$',h) and re.search(
             rb'(?m)^<TYPE>'+re.escape(t['form'].encode())+rb'\s*$',h):
            same.append(bod.partition(b'</TEXT>')[0])
    check(len(same)==1,'主件')
    return same[0]
def state(k):
    p=OUT/(k+'.json.gz')
    with gzip.open(p,'rt',encoding='utf8') as f:return json.load(f)
def work(arg):
    k,t,ref,key=arg;guard(OUT,5<<30)
    p=OUT/(k+'.json.gz')
    b=body(t,ref)
    if not p.exists():
        html=b.decode('utf8','replace')
        reader=Reader();reader.feed(html);reader.close()
        records=[];last=0;n=0
        for j,m in enumerate(re.finditer(r'(?is)<tr\b[^>]*>(.*?)</tr\s*>',html)):
            text=clean(m[1])
            before=clean(html[last:m.start()])
            same=j<len(reader.rows) and reader.rows[j]==text
            records.append([m.start(),m.end(),text,before,same])
            last=m.end();n+=int(same)
        doc=dict(binding=key,ref=ref,body=digest(b),rows=records,independent=len(reader.rows),equal=n,
            decoder_replacements=html.count('\ufffd'),eligible=False)
        with tempfile.TemporaryDirectory(dir=OUT) as tmp:
            stage=Path(tmp)/p.name
            with stage.open('wb') as w,gzip.GzipFile(filename='',mode='wb',fileobj=w,mtime=0,compresslevel=4) as gz:
                gz.write(json.dumps(doc,ensure_ascii=False,separators=(',',':')).encode())
            os.rename(stage,p)
    x=state(k)
    check(x['body']==digest(b) and x['binding']==key and x['ref']==ref,'回读')
    return k,dict(file=sha(p),body=x['body'],rows=len(x['rows']),other=x['independent'],equal=x['equal'],replacements=x['decoder_replacements'])
def run():
    guard(OUT,6<<30);cfg,t,src=config()
    OUT.mkdir(exist_ok=True,parents=True)
    bind=save_new(FREEZE,cfg);files={}
    args=[(k,src['tasks'][k],t['docs'][k]['ref'],bind) for k in cfg['order']]
    with ProcessPoolExecutor(max_workers=3) as pool:
        for k,row in pool.map(work,args):
            files[k]=row
            if len(files)%50==0:print(len(files),flush=True)
    summary={col:sum(v[col] for v in files.values()) for col in ['rows','equal','other','replacements']}
    doc=dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,binding=bind,files=files,summary=summary,eligible=False)
    print(save_new(REPORT,doc),summary,sum(v['rows']!=v['other'] for v in files.values()))
    check(read(REPORT)==doc,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
