"""Second pass over archived balance-sheet denominators using namespace-aware XML."""
from collections import Counter, defaultdict
from decimal import Decimal
from io import BytesIO
from pathlib import Path
import re
from xml.etree import ElementTree as ET

from center import M,V,guard,external_output_lock,read,sha,check
from evidence import save_new
from governance import WORK,RULE,PLAN
from fiscal_entities import OUT as IX, POLICY as PRIOR
from fiscal_documents import OUT as DOC, tasks,validate

SCRIPT=Path(__file__)
OUT=WORK/'分母原件独立核对'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='通过独立 XML 解析定位上下文、缩放和空白值读法差异，逐件对照首次行内核查。',
    判断规则='按命名空间、标签、主体、时点和货币查找总表与维度值。仅处理明确的变换与十进制值。无标签和不支持的变换保持待核。',
    独立验收='不复用首轮解析结果推导数值。对照同源两次提取的逐项金额与维度，补读和冲突另列，验证缩放、无单位、错误日期、零、缺失和不同命名空间。',
    完成条件='原件、首次记录、二次核对及实际月末范围相等。程序一致不授予正式资格。')
X='{http://www.xbrl.org/2003/instance}'
I='{http://www.xbrl.org/2013/inlineXBRL}'
CUR='http://www.xbrl.org/2003/iso4217'
TRANS='http://www.xbrl.org/inlineXBRL/transformation/'
TAX=r'https?://(?:fasb\.org/us-gaap/[\d-]+|xbrl\.ifrs\.org/taxonomy/[\d-]+/ifrs-full)'

def transform(tag,ns):
    if tag.get('{http://www.w3.org/2001/XMLSchema-instance}nil') in ('1','true') or tag.get('continuedAt') or len(tag):
        return None
    raw=(tag.text or '').strip()
    factor=tag.get('scale','0')
    sign=tag.get('sign','')
    if not re.fullmatch(r'-?\d{1,2}',factor) or abs(int(factor))>12 or sign not in ('','-'):
        return None
    fmt=tag.get('format')
    if fmt:
        prefix,_,style=fmt.partition(':')
        uri=ns.get(prefix,'')
        if uri not in (TRANS+'2015-02-26',TRANS+'2020-02-12',TRANS+'2022-02-16'):
            return None
        if style=='fixed-zero' and uri!=TRANS+'2015-02-26' and raw in ('—','–','-','0'):
            return Decimal(0)
        if style!=('numdotdecimal' if uri==TRANS+'2015-02-26' else 'num-dot-decimal') or not re.fullmatch(r'(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)(?:\.[0-9]+)?',raw):
            return None
    elif not re.fullmatch(r'[0-9]+(?:\.[0-9]+)?',raw):
        return None
    digits=raw.replace(',','')
    if len(digits)>27:
        return None
    return Decimal(sign+digits).scaleb(int(factor))

def inspect(raw,job):
    if not re.search(br'inlineXBRL',raw,re.I):
        return [],{'plain_document':1}
    if re.search(br'<!ENTITY\b',raw,re.I):
        return [],{'unsupported_entity':1}
    ctx,units,values=defaultdict(list),defaultdict(list),[]
    pending={}
    stack=[{}]
    flags=Counter()
    try:
        for event,el in ET.iterparse(BytesIO(raw),events=('start-ns','start','end')):
            if event=='start-ns':
                pending[el[0]]=el[1]
            elif event=='start':
                stack.append(stack[-1]|pending if pending else stack[-1])
                pending={}
            else:
                ns=stack.pop()
                if el.tag==X+'context' and el.get('id'):
                    ctx[el.get('id')].append(el)
                if el.tag==X+'measure':
                    p,_,code=(el.text or '').strip().partition(':')
                    el.set('_currency',code if ns.get(p)==CUR and re.fullmatch('[A-Z]{3}',code) else '')
                if el.tag==X+'unit' and el.get('id'):
                    units[el.get('id')].append(el[0].get('_currency') if len(el)==1 and el[0].tag==X+'measure' else None)
                if el.tag==I+'nonFraction':
                    p,_,concept=el.get('name','').partition(':')
                    if concept=='Assets' and re.fullmatch(TAX,ns.get(p,'')):
                        values.append((el,transform(el,ns)))
    except ET.ParseError:
        return [],{'xml_review':1}
    out=[]
    for tag,amount in values:
        key=tag.get('contextRef')
        currency=units.get(tag.get('unitRef'),[])
        if len(ctx[key])!=1:
            flags['ambiguous_context']+=1
            continue
        group=ctx[key][0]
        who=group.findall(X+'entity/'+X+'identifier')
        instant=group.findall(X+'period/'+X+'instant')
        if (len(who)!=1 or who[0].get('scheme') not in ('http://www.sec.gov/CIK','https://www.sec.gov/CIK')
          or not re.fullmatch('[0-9]{1,10}',(who[0].text or '').strip())
          or (who[0].text or '').strip().zfill(10)!=job['cik'] or len(instant)!=1 or (instant[0].text or '').strip()!=job['reportperiod']):
            flags['other_or_unknown_scope']+=1
            continue
        if len(currency)!=1 or not currency[0] or amount is None:
            flags['unknown_amount_or_unit']+=1
            continue
        dim=any(x.tag in (X+'scenario',X+'segment') for x in group.iter())
        out.append(dict(context=key,dimensional=dim,unit=currency[0],number=str(amount),format=tag.get('format'),
           display=tag.text,scale=tag.get('scale','0'),decimals=tag.get('decimals')))
    return out,dict(flags)

def keys(rows):
    return Counter((r['context'],r['dimensional'],r['unit'],Decimal(r['number'])) for r in rows)

def controls():
    s=f"""<root xmlns:f="{I[1:-1]}" xmlns:u="{CUR}" xmlns:t="{TRANS}2020-02-12" xmlns:g="http://fasb.org/us-gaap/2024" xmlns:a="{X[1:-1]}">
    <a:context id="c"><a:entity><a:identifier scheme="http://www.sec.gov/CIK">7</a:identifier></a:entity>
    <a:period><a:instant>2024-01-31</a:instant></a:period></a:context>
    <a:unit id="usd"><a:measure>u:USD</a:measure></a:unit>
    <f:nonFraction name="g:Assets" contextRef="c" unitRef="usd" scale="3" format="t:num-dot-decimal">2,100</f:nonFraction></root>"""
    def test(x):
        return [Decimal(r['number']) for r in inspect(x.encode(),dict(cik='0000000007',reportperiod='2024-01-31'))[0]]
    check(test(s)==[2100000] and test(s.replace('num-dot-decimal','fixed-zero').replace('2,100','—'))==[0],'XML controls')
    for old,new in [('2,100','—'),('2024-01-31','2024-02-01'),('>7<','>8<'),('u:USD','x:USD'),('instance','unknown'),('2,100','')]:
        check(not test(s.replace(old,new)),'unsupported or wrong scope')

def run():
    controls()
    guard(OUT,2<<30)
    cfg=tasks()
    check(read(DOC/'范围.json')==cfg and read(IX/'范围.json')['documents']==sha(DOC/'范围.json'),'source rule')
    jobs=cfg['jobs']
    refs=max(IX.glob('标签核查-*.json'),key=lambda f:len(read(f)['records']))
    source=read(refs)
    check(source['binding']==sha(IX/'范围.json') and set(jobs)==set(source['records']) and not source['missing'],'pending originals')
    OUT.mkdir(parents=True,exist_ok=True)
    rule=save_new(OUT/'规则.json',dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,script=sha(SCRIPT),index=str(refs),hash=sha(refs)))
    details={}
    counts,months=Counter(),Counter()
    for acc,j in jobs.items():
        a=IX/'逐项'/(acc+'.json')
        r=DOC/'逐件'/(acc+'.json')
        original=validate(j)
        check(sha(a)==source['records'][acc] and read(a)['evidence']==sha(r) and read(r)['original']==original,'binding')
        rows,flags=inspect(Path(original['source']).read_bytes(),j)
        first=read(a)['result']
        old,new=keys(first['values']),keys(rows)
        if old-new:
            state='DIFFERENCE_REVIEW'
        elif new-old:
            state='ADDITIONAL_WHOLE' if any(not v[1] for v in new-old) else 'ADDITIONAL_DIMENSION'
        elif not any(not v['dimensional'] for v in rows):
            state='INSUFFICIENT'
        else:
            state='SAME_EXTRACTION'
        counts[state]+=1
        months[state]+=len(j['months'])
        details[acc]=dict(status=state,previous=first['status'],ticker=j['ticker'],values=rows,flags=flags,
            sha256=original['sha256'],months=j['months'],eligible=False)
    check(sum(counts.values())==len(jobs) and sum(months.values())==sum(len(j['months']) for j in jobs.values()),'coverage')
    path=OUT/'逐件复查.json'
    digest=save_new(path,dict(rule=rule,counts=dict(counts),months=dict(months),details=details,eligible=False))
    check(sha(path)==digest and read(path)['details']==details,'readback')
    print(digest,dict(counts),dict(months))

if __name__=='__main__':
    with external_output_lock(M/'分母原件独立核对.lock'):
        run()
