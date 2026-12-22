"""Consolidate partial Q03/Q14/Q22 evidence. Preserve all Q17/Q19 and release pointers."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import sys
import xml.etree.ElementTree as ET
import re

from center import M, V, check, external_output_lock, guard, read, sha
from evidence import commit, save_new
from governance import WORK, RULE, PLAN
from insider_match import BASE, context
from insider_unit import OUT as AMOUNT, SCRIPT as UNIT_SCRIPT
from insider_validation import OUT as REVERSE, SCRIPT as REVERSE_SCRIPT, indexed
from insider_xml import OUT as XML, RAW, SCRIPT as XML_SCRIPT, cases, relative, parse, index_source

SCRIPT=Path(__file__)
SAMPLES={
    '0001079973-26-001162':'7c8c0a21544804a6714d9ced66a73031a817063f21999e06e785960a56e6939f',
    '0001697904-25-000007':'7598e92b019a1402820d0e84d289ffdb097df38b1934e96b454d61fa526ef1b3'}

def disclosures(rows):
    special={}
    for acc,digest in SAMPLES.items():
        matches=[r for r in rows if r['sec'] and r['sec']['acc']==acc]
        path=RAW/relative(matches[0])
        check(sha(path)==digest,'sample original')
        doc=ET.fromstring(re.search(rb'<ownershipDocument\b.*?</ownershipDocument>',path.read_bytes(),re.S).group())
        notes={n.get('id'):''.join(n.itertext()) for n in doc.findall('footnotes/footnote')}
        output=dict(source=str(path),digest=digest,vendor_keys=[
            [r[k] for k in ('ticker','date','formtype','ownername','rownum')] for r in matches],
            use='QUARANTINE',applied=False)
        if acc=='0001079973-26-001162':
            entries=doc.findall('nonDerivativeTable/nonDerivativeTransaction')
            quantities=sorted(int(n.findtext('transactionAmounts/transactionShares/value')) for n in entries)
            check(len(matches)==2 and quantities==[76225,100000] and
                  sorted(abs(int(r['transactionshares'])) for r in matches)==quantities,'transfer size')
            check(all(n.findtext('transactionAmounts/transactionPricePerShare/value')=='480000' and
                      n.find('transactionAmounts/transactionPricePerShare/footnoteId').get('id')=='F1' for n in entries)
                  and 'aggregate principal amount of $480,000' in notes['F1']
                  and all(x in notes['F1'] for x in ('100,000','76,225')),'aggregate note')
            check(all(r['transactionvalue']=='480000' for r in matches),'value conflict')
            output.update(footnote='F1',aggregate=480000,reported_rows=2,shares=quantities,
                fields=['transactionvalue','transactionpricepershare'],
                reason='两行共抵偿一笔债务。原件每股栏重复列示合计额。禁止两行累加或擅自分配每笔金额。')
        else:
            note,pref=doc.findall('derivativeTable/derivativeTransaction')
            match,=matches
            check(note.findtext('transactionAmounts/transactionShares/value') is None and
                  note.findtext('transactionAmounts/transactionTotalValue/value')=='425'
                  and pref.findtext('transactionAmounts/transactionShares/value')=='1223'
                  and pref.findtext('transactionAmounts/transactionPricePerShare/value')=='4'
                  and pref.findtext('conversionOrExercisePrice/value')=='40320000'
                  and 'conversion price of $40,320,000' in notes['F6'],'security context')
            check(match['transactionshares']=='-1223' and match['sec']['sec_title']==note.findtext('securityTitle/value')
                  and match['transactionvalue']=='40320000' and parse(match,path.read_bytes())['status']=='TITLE_CONFLICT',
                  'conflicting row')
            output.update(footnote='F6',fields=['securitytitle','transactionshares','transactionvalue','transactionpricepershare'],
                reason='季度表的股数与原件证券行错配。原件优先股交易价 4，转换价 40320000，供应商交易金额等于转换价。分开核实交易币种、证券类别与换算口径。')
        special[acc]=output
    return special

def validate_xml(rows,keys,inputs):
    folder=XML/sha(BASE/'分年清单.json')[:16]
    cfg=read(folder/'规则与范围.json')
    check(cfg['program']==sha(XML_SCRIPT) and not cfg['trial'] and cfg['expected']==len(rows)
          and cfg['manifest']==sha(BASE/'分年清单.json') and cfg['key']==keys,'XML scope')
    path,=[p for p in folder.glob('原件核对-*.json') if not read(p)['missing']
           and set(read(p)['totals'])<=set(('UNLINKED','NODE_LOCATED','TITLE_CONFLICT'))]
    report=read(path)
    check(report['policy']==sha(folder/'规则与范围.json') and not report['missing'] and
          not report['published'] and report['corrections']==0,'XML incomplete')
    inputs.extend([path,folder/'规则与范围.json'])
    summary=Counter()
    counts=Counter()
    documents=set()
    for row,item in zip(rows,report['cases'],strict=True):
        check([row[k] for k in keys]==item['key'] and row['linkage']==item['link'],'wrong XML key')
        summary[item['status']]+=1
        counts['all']+=1
        negative=row['transactionpricepershare'].startswith('-')
        future=row['reason']=='after_filing'
        counts['negative']+=int(negative)
        counts['after_filing']+=int(future)
        if not row['sec']:
            check(item['status']=='UNLINKED' and not item.get('document'),'unexpected XML')
            continue
        if item['header_source']=='SEC_INDEX':
            file,header,extra=index_source(row)
            check(all(item[k]==v for k,v in extra.items()),'SEC index header')
            counts['from_sec_index']+=1
        else:
            file,header=RAW/relative(row),None
        meta=file.with_suffix(file.suffix+'.json')
        check(file==RAW/item['document'] and sha(file)==item['sha256']==read(meta)['sha256']
              and read(meta)['url']=='https://www.sec.gov/Archives/edgar/data/'+item['document']
              and item['receipt']==sha(meta),'XML source drift')
        documents.add(item['document'])
        actual=parse(row,file.read_bytes(),header=header)
        check(all(item[k]==v for k,v in actual.items()),'XML extraction drift')
        if item['status']=='NODE_LOCATED':
            counts['from_attached_xml']+=int('attachment' in item)
            counts['same_raw_date']+=int(item['vendor_date'])
            counts['after_filing_in_original']+=int(future and item['after_filing'] is True)
            counts['acceptance_header']+=int(bool(item['accepted_raw']))
            counts['negative_linked']+=int(negative)
            counts['negative_but_positive_original']+=int(negative and bool(item['price']) and Decimal(item['price'])>0)
            counts['price_xml_quarter_different']+=int(item['source_price']=='DIFFERENT')
            counts['price_xml_vendor_different']+=int(item['vendor_price']=='DIFFERENT')
    check(summary==report['totals'] and len(documents)==report['expected_documents'],'XML totals')
    return dict(documents=len(documents),states=dict(summary),metrics=dict(counts))

def verify(register=False):
    guard()
    scope,prior,_=context(False)
    check(scope==read(BASE/'规则与范围.json'),'scope drift')
    inputs=[BASE/'分年清单.json',BASE/'规则与范围.json',REVERSE/'全量反查.json',REVERSE/'反查范围.json',
            AMOUNT/'规则与范围.json',AMOUNT/'金额核对.json',AMOUNT/'原包计算.json']
    manifest=read(inputs[0])
    fact=read(inputs[2])
    reverse=read(inputs[3])
    check(reverse['inventory']==indexed() and reverse['annual']==sha(inputs[0]) and
          reverse['program']==sha(REVERSE_SCRIPT) and fact['policy']==sha(inputs[3]),'replay binding')
    totals=Counter()
    for yr,h in manifest['years'].items():
        ref=REVERSE/(yr+'.json')
        year=BASE/yr
        record=read(ref)
        check(sha(ref)==fact['years'][yr] and record['source']==h==sha(year/'对账.json')
              and record['policy']==fact['policy'] and sha(year/'links.parquet')==read(year/'对账.json')['links'],
              'annual proof '+yr)
        totals.update(record['metrics'])
    check(totals==fact['totals'] and totals['rows']==prior['totals']['rows'],'annual metrics')
    amount=read(inputs[5])
    check(sha(UNIT_SCRIPT)==read(inputs[4])['program'] and amount['policy']==sha(inputs[4]) and
          amount['raw']==sha(inputs[6]) and amount['groups']==read(inputs[6])['groups']
          and amount['totals']['rows']==totals['rows'] and not amount['eligible'],'unit mismatch')
    rows,keys=cases(BASE)
    xml=validate_xml(rows,keys,inputs)
    check(xml['metrics']['all']==prior['distinct_cases'] and xml['metrics']['after_filing']==totals['after_filing']
          and xml['metrics']['negative']==totals['negative_price'],'original anomaly set')
    tasks=scope['tasks']
    check(len(tasks)==3*len(manifest['years']) and set(tasks.values())==set(scope['files']['insiders']),'job count')
    result=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),
                states={j:'PARTIAL' for j in tasks},sources={str(f):sha(f) for f in inputs},
                files=reverse['inventory'],totals=fact['totals'],counts=fact['coverage'],
                amount=amount['totals'],xml=xml,quarantine=disclosures(rows),published=False,corrections=0,
                limits=['Q03 发行人、报告人和证券主档仅建立候选关系，原始证券类别、代码沿革和连续性未全部确证。',
                        'Q14 申报日与已定位原件的接收头分别保留。披露时刻和供应商到达时间不能推断。',
                        'Q22 已核对原包金额分布、季度表原行及反向键，季度提取和 XML 属同一披露，无法证明交易真实无误。',
                        '不替换 Q17、Q19 的日期适用性回执。晚报、披露错误、单位冲突、原件和缺失键继续追查。'])
    receipt=WORK/'内部人分区验收'/sha(SCRIPT)[:16]/'内部人核验.json'
    if register:
        guard(receipt)
        receipt.parent.mkdir(parents=True,exist_ok=True)
        save_new(receipt,result)
        commit({j:('PARTIAL',receipt) for j in tasks})
    check(read(receipt)==result,'receipt readback')
    print(receipt,sha(receipt),len(tasks),xml)
    return receipt

if __name__=='__main__':
    check(sys.argv[1:] in ([],['--register']),'unknown arguments')
    with external_output_lock(M/'内部人分区验收.lock'):
        verify('--register' in sys.argv)
