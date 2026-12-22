"""Reopen the issuer, currency, scaling and dimensional context of individual reported assets."""
from collections import Counter
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re

from center import M,V,guard,external_output_lock,read,sha,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from fiscal_documents import OUT as D,validate,tasks,POLICY as P
from fiscal_scale import strip

SCRIPT=Path(__file__)
OUT=WORK/'实际分母行内核查'/sha(SCRIPT)[:16]
POLICY=dict(P,目标='按目标报告期区分总资产标签、共同申报和分部余额、原币及标签缩放。按实际月末交叉核查。',
 判断规则='仅识别日期、主体、货币单位和十进制格式齐备的时点标签。按原件上下文区分整表与分部，保留缩放、字符位置与标签精度。不同币种不直接换算。',
 业务边界='行内标签可与可见原表冲突。整表标签或其他口径同数仅为线索，不据此判断最终正确值、历史会计主体或供应商到达。',
 独立验收='回查季度包和 Companyfacts 位置。验证同一文档中分部与总表同名标签、其他期间、不同货币和缩放的区分。对照原表和例外。',
 输出='原件行内值、日期、上下文、单位与精度、数值相关性和需追查项。没有相应标签的原件或附件按缺证保留。',
 完成条件='取得的原件逐件有结果，缺件及无法判定的上下文单列。任何一项不证明母公司真实经济归属。')

def attrs(s):
    return {k.lower():v for k,_,v in re.findall(r"""([\w:.-]+)\s*=\s*(["'])(.*?)\2""",s,re.S)}

def blocks(doc,name):
    found={}
    duplicates=set()
    for m in re.finditer(r'(?is)<xbrli:'+name+r'\b([^>]*)>(.*?)</xbrli:'+name+r'\s*>',doc):
        k=attrs(m[1]).get('id')
        if not k:
            continue
        if k in found:
            duplicates.add(k)
        found[k]=m[2]
    return {k:v for k,v in found.items() if k not in duplicates}

def parse(doc,job):
    contexts=blocks(doc,'context')
    units=blocks(doc,'unit')
    results=[]
    counts=Counter()
    missing=0
    for m in re.finditer(r'(?is)<ix:nonfraction\b([^>]*\bname\s*=\s*["\'](?:us-gaap|ifrs-full):Assets["\'][^>]*)>(.*?)</ix:nonfraction\s*>',doc):
        attr=attrs(m[1])
        if attr.get('name') not in ('us-gaap:Assets','ifrs-full:Assets'):
            continue
        counts['tags']+=1
        k=attr.get('contextref')
        body=contexts.get(k,'')
        period=re.findall(r'(?is)<xbrli:instant>\s*(\d{4}-\d\d-\d\d)\s*</xbrli:instant>',body)
        cik=re.findall(r'(?is)<xbrli:identifier\b[^>]*scheme=["\']https?://www.sec.gov/CIK["\'][^>]*>\s*(\d+)\s*</xbrli:identifier>',body)
        if len(period)!=1 or len(cik)!=1:
            counts['context_unknown']+=1
            continue
        if period[0]!=job['reportperiod']:
            counts['other_period']+=1
            continue
        if cik[0].zfill(10)!=job['cik']:
            counts['other_issuer']+=1
            continue
        dims=re.findall(r'(?is)<xbrldi:explicitMember\b[^>]*>(.*?)</xbrldi:explicitMember>',body)
        dimensional=bool(dims or re.search('(?i)<(?:xbrli:(?:segment|scenario)|xbrldi:typedMember)\\b',body))
        u=units.get(attr.get('unitref'),'')
        ccy=re.fullmatch(r'(?is)\s*<xbrli:measure>\s*iso4217:([a-z]{3})\s*</xbrli:measure>\s*',u)
        raw=strip(m[2])
        scale=attr.get('scale','0')
        if not ccy or attr.get('format','').lower() not in ('ixt:numdotdecimal','ixt:num-dot-decimal') or \
           not re.fullmatch(r'[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+(?:[.][0-9]+)?|[0-9]+[.][0-9]+',raw) or \
           not re.fullmatch('-?[0-9]{1,2}',scale) or abs(int(scale))>12 or attr.get('sign','') not in ('','-') or len(raw)>30 or \
           attr.get('xsi:nil') in ('true','1'):
            missing+=1
            continue
        amount=Decimal(attr.get('sign','')+raw.replace(',','')).scaleb(int(scale))
        currency=ccy[1].upper()
        results.append(dict(concept=attr['name'],context=k,members=[strip(x) for x in dims],dimensional=dimensional,offset=m.start(),
           position=attr.get('id'),unit=currency,scale=int(scale),raw=raw,decimals=attr.get('decimals'),number=str(amount),
           same_reported=currency==job['unit'] and amount==Decimal(job['amount']),
           same_legacy_digits=amount==Decimal(job['assets']),same_currency_hint=currency==job['currency']))
    check(counts['tags']==counts['context_unknown']+counts['other_period']+counts['other_issuer']+missing+len(results),'tag coverage')
    whole=[i for i in results if not i['dimensional']]
    comparable=any(i['same_reported'] for i in whole)
    aligned=[i for i in results if i['dimensional'] and i['same_legacy_digits'] and i['same_currency_hint']]
    if not counts['tags']:
        status='NO_ASSET_TAG'
    elif not whole:
        status='NO_SUPPORTED_CONTEXT'
    elif len({(i['unit'],Decimal(i['number'])) for i in whole})!=1:
        status='MULTIPLE_WHOLE'
    elif not comparable:
        status='STRUCTURED_REVIEW'
    elif job['currency']!=job['unit']:
        status='CURRENCY_REVIEW'
    elif aligned:
        status='OTHER_CONTEXT_SAME_NUMBER'
    else:
        status='NUMBER_REVIEW'
    return dict(status=status,counts=dict(counts),unsupported=missing,values=results,whole=len(whole),matches_quarter=comparable,
        possible_alternates=len(aligned),eligible=False)

def tests():
    def block(key,member):
        return f'<xbrli:context id="{key}"><xbrli:identifier scheme="http://www.sec.gov/CIK">1</xbrli:identifier>{member}<xbrli:instant>2025-06-30</xbrli:instant></xbrli:context>'
    def value(key,v):
        return f'<ix:nonFraction name="us-gaap:Assets" format="ixt:numdotdecimal" contextRef="{key}" unitRef="usd" scale="3">{v}</ix:nonFraction>'
    f=block('a','')+block('b','<xbrli:segment><xbrldi:explicitMember>Test</xbrldi:explicitMember></xbrli:segment>')
    f+='<xbrli:unit id="usd"><xbrli:measure>iso4217:USD</xbrli:measure></xbrli:unit>'+value('a','4,001')+value('b','1,001')
    j=dict(cik='0000000001',reportperiod='2025-06-30',currency='USD',unit='USD',amount='4001000',assets='1001000')
    check(parse(f,j)['status']=='OTHER_CONTEXT_SAME_NUMBER' and parse(f,dict(j,currency='CAD'))['status']=='CURRENCY_REVIEW'
        and parse(f,dict(j,cik='0000000002'))['whole']==0 and parse(f,dict(j,reportperiod='2024-06-30'))['whole']==0
        and parse(f.replace('scale="3"','scale="0"'),j)['status']=='STRUCTURED_REVIEW','controls')

def run():
    tests()
    guard(OUT,2<<30)
    dest=OUT/'逐项'
    dest.mkdir(parents=True,exist_ok=True)
    scope=D/'范围.json'
    cfg=tasks()
    check(read(scope)==cfg,'source')
    key=save_new(OUT/'范围.json',dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,documents=sha(scope)))
    refs={}
    counts,months=Counter(),Counter()
    for acc,job in cfg['jobs'].items():
        ref=D/'逐件'/(acc+'.json')
        if not ref.exists():
            continue
        data=read(ref)
        original=validate(job)
        check(data==dict(binding=sha(scope),accession=acc,original=original),'source check')
        record=dest/(acc+'.json')
        if not record.exists():
            raw=Path(original['source']).read_bytes()
            outcome=parse(raw.decode('utf-8',errors='replace'),job)
            save_new(record,dict(binding=key,evidence=sha(ref),accession=acc,result=outcome))
        doc=read(record)
        check(doc['binding']==key and doc['evidence']==sha(ref) and doc['accession']==acc and not doc['result']['eligible'],'replay')
        counts[doc['result']['status']]+=1
        months[doc['result']['status']]+=len(job['months'])
        refs[acc]=sha(record)
    tag=hashlib.sha256(json.dumps(refs,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('标签核查-'+tag+'.json'),dict(binding=key,records=refs,counts=dict(counts),months=dict(months),
        missing=sorted(set(cfg['jobs'])-set(refs)),eligible=False)),dict(counts),dict(months),len(refs))

if __name__=='__main__':
    with external_output_lock(M/'实际分母行内核查.lock'):
        run()
