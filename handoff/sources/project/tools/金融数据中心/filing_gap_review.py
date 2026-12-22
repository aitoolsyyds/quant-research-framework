"""Reconcile non-symbol discrepancies with the original statements. Never overwrite source amounts."""
from datetime import datetime
from zoneinfo import ZoneInfo
from collections import Counter
import hashlib,re
from pathlib import Path
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from filing_gap_resume import PROOF,SCOPE,POLICY as BASE
from merger_filings_review import clean
from normalize import connect
from filing_actual_inputs import DATA,RESULT
SCRIPT=Path(__file__)
OUT=WORK/'历史版本五项原表判别'/sha(SCRIPT)[:16]
REPORT=OUT/'原报复算.json'
POLICY=dict(BASE,目标='从申报头和财务报表正文解释五项历史差异，识别跨披露口径混算。',
 判断规则='先固定资产负债表、损益表及季度附注的日期和列号。申报接收时间缺证不补。资产采用期末列，流量以同一版本相同期间核算。年度减前期只测试差异能否复现。',
 业务边界='金额对应不等于证券资格、历史到达、单位及供应商口径均已验证。合并前后主体分开，季度附注仅作同版重算，保留原申报与归档输入。',
 独立验收='取年报季度栏四项求和与年度表互证。分别比较未修订及修订九个月数。用第二套程序回查原始表行及全年与四季同口径可比性。')
def inspect(k,r,v):
    f=Path(v['path']);raw=f.read_bytes()
    check(sha(f)==v['digest'] and sha(f.with_suffix('.txt.json'))==v['source'] and len(raw)==r['size'],'摘要')
    header,*docs=raw.split(b'<DOCUMENT>')
    h=header.decode('latin1')
    def line(field):
        m=re.search('(?m)^\\s*'+field+':[ \\t]*(.*)$',h)
        return m[1].strip() if m else ''
    check(line('ACCESSION NUMBER')==k and line('CENTRAL INDEX KEY')==r['cik'] and
        line('CONFORMED SUBMISSION TYPE')==r['form'] and line('FILED AS OF DATE')==r['filingDate'].replace('-','') and
        line('CONFORMED PERIOD OF REPORT')==r['reportDate'].replace('-','') and int(line('PUBLIC DOCUMENT COUNT'))==len(docs),'申报头 '+k)
    acc=re.search(r'<ACCEPTANCE-DATETIME>(\d{14})',h)
    indexed=datetime.fromisoformat(r['acceptanceDateTime'].replace('Z','+00:00')).astimezone(ZoneInfo('America/New_York'))
    status='NO_HEADER_TIME' if not acc else 'AGREES' if indexed.strftime('%Y%m%d%H%M%S')==acc[1] else 'CONFLICT'
    main=docs[0].split(b'</DOCUMENT>')[0]
    check(re.search(rb'<TYPE>([^\n]+)',main)[1].decode().strip()==r['form'],'表单')
    if r['primaryDocument']:check(b'<FILENAME>'+r['primaryDocument'].encode()+b'\n' in main,'主件')
    d=main.split(b'<TEXT>',1)[1].split(b'</TEXT>',1)[0]
    return dict(issuer=line('COMPANY CONFORMED NAME'),cik=r['cik'],form=r['form'],filed=r['filingDate'],
        date=r['reportDate'],documents=len(docs),header_time=acc[1] if acc else None,index_time=r['acceptanceDateTime'],
        clock=status,raw=sha(f),body=hashlib.sha256(d).hexdigest()),d
def run():
    guard(OUT,4<<30)
    cfg=read(SCOPE);receipts=read(PROOF);cases=cfg['cases']
    check(sha(PROOF)=='335e673c13ae8894f3a7b332ecbd2230e98f9e253082c18968a03062ef068773' and
          receipts['binding']==sha(SCOPE) and receipts['tests']==88 and sha(DATA)==read(RESULT)['data'],'范围')
    headers={};body={};marks={}
    for k,r in cfg['tasks'].items():
        headers[k],doc=inspect(k,r,receipts['files'][k])
        body[k]=doc
    def lines(k):
        return [' '.join(l.split()) for l in body[k].decode('latin1').splitlines()]
    def values(k,i,label,scale=1):
        s=lines(k)[i]
        check(s.lower().startswith(label.lower()),'行名 '+k+' '+str(i))
        v=[int(q.replace(',',''))*scale for q in re.findall(r'\d[\d,]*',s)]
        marks.setdefault(k,{})[str(i)]=[label,scale,v]
        return v
    def original(t,new=False):
        return [int(x) if x else None for x in (cases[t][f+('_new' if new else '')] for f in ('assets','revenue','cor','gp'))]
    def text(k):return ' '.join(clean(body[k]).split())
    # Reference and comparison columns are fixed independently of the supplier amount.
    results={}
    for k in ('0000910066-94-000008','0000910066-94-000014'):
        l=lines(k)
        check('JANUARY 31, 1994' in l[13] and l[104]=='January 31, April 30,' and l[105]=='1994 1993' and
              'Three Months Ended' in l[193] and 'January 31,' in l[194] and l[195].startswith('1994 ') and
              headers[k]['date']==cases['CASY']['reportperiod']=='1994-01-30','日期差异')
        a=values(k,128,'Total assets')[0];rev=values(k,202,'173,')[0];cost=values(k,205,'Cost of goods')[0]
        check(values(k,198,'Net sales')[0]+values(k,200,'Franchise revenue')[0]==rev and
            [a,rev,cost,rev-cost]==original('CASY'),'原申报合计')
    results['CASY']=dict(status='HEADER_BODY_DATE_CONFLICT',statement='1994-01-31',header='1994-01-30',inputs=original('CASY'))
    k='0000813298-98-000021';l=lines(k)
    check('October 31, 1998' in l[65] and 'thousands' in l[66] and 'thousands' in l[141] and
        l[144]=='Three Months Ended' and l[145].startswith('October 31,') and l[146].startswith('1998 '),'列')
    dx=[values(k,i,lab,1000)[0] for i,lab in [(92,'Total assets'),(149,'Sales'),(151,'occupancy'),(153,'Gross profit')]]
    check(dx==original('DXLG',True) and dx[0]==values(k,124,'Total liabilities',1000)[0] and original('DXLG')==[None]+dx[1:],'填补')
    results['DXLG']=dict(status='NEW_ASSET_SUPPORTED',inputs=dx)
    k='0001437749-16-025451';txt=text(k)
    check('Consolidated Balance Sheets (In thousands, except share amounts) December 31, March 31, 2015 2015' in txt and
          '(In thousands) (unaudited) Three Months Ended December 31, Nine Months Ended December 31, 2015 2014 2015 2014' in txt
          and 'unable to file its Quarterly Report on Form 10-Q for the period ending December 31, 2015' in text('0001437749-16-025102'),'日期和迟报')
    data=[]
    for label in ('Total assets','Net revenue','Cost of revenue','Gross profit'):
        m=re.search(re.escape(label)+r' (?:\$ )?([\d,]+)',txt)
        data.append(int(m[1].replace(',',''))*1000)
        marks.setdefault(k,{})[label]=[m.start(),m[1],1000]
    check(data==original('SPDC') and data[1]-data[2]==data[3],'旧值')
    results['SPDC']=dict(status='OLD_STATEMENT_SUPPORTED_NEW_KEY_MISSING',inputs=data)
    for k in ('0001193125-21-122807','0001193125-21-123305'):
        check('Marvell continuing as a wholly owned subsidiary of MTI' in text(k) and headers[k]['date']=='2021-04-20','合并')
    check('one share of common stock, $0.002 par value per share, of MTI' in text('0001193125-21-122807'),'换股')
    matches=[]
    for k in body:
        if not k.startswith('0000891618-00-'):continue
        l=lines(k)
        found=[i for i,y in enumerate(l) if y.startswith('Total assets') and '$' in y and 'CONSOLIDATED BALANCE SHEETS' in l[i-35:i]]
        if not found:
            check(k=='0000891618-00-003552','资产列 '+k)
            continue
        i,=found
        h=' '.join(l[i-35:i])
        check('IN THOUSANDS' in h and 'JANUARY 31,' in h and 'APRIL 30,' in h and '1999 2000 2000' in h,'资产日期 '+k)
        _,prev,current=values(k,i,'Total assets',1000)
        check(prev==original('MRVL')[0] and current==original('MRVL',True)[0],'列校验')
        matches.append(k)
    check(len(matches)==6 and '0000891618-00-003536' in matches,'公开文件')
    k='0000891618-00-003536'
    check('ENDED APRIL 30,' in lines(k)[6120] and 'IN THOUSANDS' in lines(k)[6115] and
          [values(k,6126,'Net revenue',1000)[-1],values(k,6128,'Cost of product revenue',1000)[-1]]==original('MRVL')[1:3],'收入')
    results['MRVL']=dict(status='PREDECESSOR_COMPARISON_COLUMN',previous=prev,current=current,original_cik=headers[k]['cik'],
        later_cik=headers['0001193125-21-123305']['cik'],confirmations=sorted(matches))
    k='0000950123-03-014068';l=lines(k)
    check('SEPTEMBER 30, 2003' in l[3863] and 'THOUSANDS' in l[3864] and 'THOUSANDS' in l[3981] and
        'Years Ended September 30' in l[3985] and l[3987].startswith('2003 ') and
        'QUARTERLY FINANCIAL DATA' in l[5922] and 'thousands' in l[5923] and 'Fourth Quarter' in l[5927]
        and l[5930]=='Fiscal 2003' and 'discontinued operations' in l[1346],'财年')
    annual=[values(k,i,label,1000)[0] for i,label in [(3990,'REVENUES'),(3992,'DIRECT EXPENSES'),(3994,'Gross profit')]]
    rev=values(k,5931,'Net revenues',1000);gp=values(k,5932,'Gross profit',1000)
    quarters=[[r,r-g,g] for r,g in zip(rev,gp,strict=True)]
    check(len(quarters)==4 and [sum(v) for v in zip(*quarters)]==annual and
          values(k,3912,'TOTAL ASSETS',1000)[0]==original('DLHC')[0]==original('DLHC',True)[0],'年度口径')
    variants={}
    for acc,idx,updated in [('0000950123-03-009036',[305,307,309],True),('0000950123-03-012247',[330,333,335],False)]:
        h=' '.join(lines(acc)[idx[0]-10:idx[0]])
        check('nine months ended June 30, 2002 2003' in h,'累计日期')
        nine=[values(acc,i,lab)[0] for i,lab in zip(idx,['REVENUES','DIRECT EXPENSES' if updated else 'EXPENSES','Gross profit'])]
        derived=[a-b for a,b in zip(annual,nine)]
        check(derived==original('DLHC',updated)[1:] and all(a!=b for a,b in zip(derived,quarters[-1])),'跨期反例')
        variants[acc]=dict(ytd=nine,residual=derived,snapshot='snapshot' if updated else 'base')
    results['DLHC']=dict(status='INCOMPATIBLE_WITH_ANNUAL_QUARTER_NOTE',annual=annual,quarters=quarters,contrasts=variants,
        order=['revenue','direct_cost_inferred_for_quarter_note','gross_profit'],note='季度成本由收入减毛利推算。年报第11项季度表未经审计，两个历史版本的差额均不作季度实际值。')
    with connect() as db:
        hits=db.execute('select count(*) from read_parquet(?) where ordinal in (select unnest(?))',[str(DATA),[v['ordinal'] for v in cases.values()]]).fetchone()[0]
        check(hits==0,'月度引用')
    record=dict(policy=POLICY,plan=sha(PLAN),program=sha(SCRIPT),version=RULE,snapshot=V,source=sha(PROOF),archive=sha(DATA),
          headers=headers,clocks=dict(Counter(r['clock'] for r in headers.values())),rows=marks,results=results,old_references=hits,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,record),record['clocks'],results['DLHC'],flush=True)
    check(read(REPORT)==record,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
