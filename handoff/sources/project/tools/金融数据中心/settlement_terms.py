"""Bind audited filing clauses to one or more historical classes. No actual receipt or investability asserted."""
import re
from html.parser import HTMLParser
from collections import Counter,defaultdict
from decimal import Decimal
from datetime import date
from pathlib import Path
from center import M,V,check,read,sha,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from settlement_extension import RESULT,INDEX,RECEIPT,SCOPE,REPORT,PROOF,VERSION,POLICY as BASE
from filing_history import clean
SCRIPT=Path(__file__)
OUT=WORK/'V2.2终止事件核查'/sha(SCRIPT)[:16]
REVIEW=OUT/'原报权益与例外.json'
POLICY=dict(BASE,目标='分清合同权益、实际支付、额外权益、非股东资产出售和跨市场继续交易。根据原件验证候选而不覆盖价格。',
 范围='固定十项样本，另对同档未列对价的16个候选事件全查，重叠两项。其他记录只生成逐项核查优先级。',
 判断规则='以8-K原文的普通股条款、有效日、股份类别和适用条件为准。按申报号复用，不按主体等同类别。选择权分支不相加。不得将资产购买款当股东款。',
 输出='报价末日、合同事件日、原件片段位置、条款、状态、未决原因和逐窗口索引。无价格或训练输出。',
 独立验收='字符流和HTML节点两种方式定位原文。核对版本、数字、对价组合、限制和原始窗口。没有支付、交割或证券映射证据的项仍限制。',
 修复边界='只记入更正候选和复验范围。未授予用途、未应用更正。不能从样本外推其余记录正确。')
# Event date, contract feature, selected evidence markers and structured terms.
SPECS={
'RVBD':('2015-04-24','CASH_BASE',['Riverbed Technology','completed its merger','Owned Shares or Dissenting Shares','$21.00'],{'cash_usd':'21.00'}),
'CNCE':('2023-03-06','CONTINGENT',['completed its acquisition of Concert','$8.00 per share','one contingent value right','milestones'],{'cash_usd':'8.00','CVR':'1'}),
'OMED':('2019-04-23','CONTINGENT',['OncoMed continuing','Mereo Depositary Shares','one contingent value right','rounded down','no cash being paid'],{'instrument':'Mereo ADS','ratio':None,'CVR':'1','fraction':'round_down'}),
'SMMF':('2024-05-03','STOCK_BASE',['Summit merged with and into','0.5043 shares','Burke & Herbert','preferred stock'],{'common_share_ratio':'0.5043'}),
'ABDC':('2020-01-31','DIVIDEND_OFFSET',['completed its acquisition of Alcentra','$3.1784 per share','$0.80 per share final dividend','0.4041 shares'],{'gross_cash':'3.1784','deduct_paid_dividend':'0.80','net_cash':'2.3784','shares':'0.4041'}),
'CFCB':('2017-06-09','CHOICE_MISSING',['Centrue merged','proration provisions','$14.2831 in cash and 0.3544','$9.3625 in cash and 0.4943','no valid election','0.7604 shares'],{'cash_election':['14.2831','0.3544'],'mixed_election':['9.3625','0.4943'],'stock_or_no_election':['0','0.7604']}),
'CLBH':('2017-03-03','ELECTION',['completed the Merger','1.002 shares','$20.00 in cash','prorated','25% of the total','75% of the total'],{'either_cash':'20.00','or_shares':'1.002','subject_to_proration':True}),
'OPOF':('2025-09-01','ELECTION',['Old Point merged','proration and allocation','$41.00 per share','1.14 shares'],{'either_cash':'41.00','or_shares':'1.14','subject_to_proration':True}),
'PTVCA':('2021-06-01','MISSING_CASH',['PTVCA','PTVCB','Company Class A Shares','Company Class B Shares','was completed','$23.30 in cash'],{'cash_usd':'23.30','classes':'A/B'}),
'LSXMK':('2024-09-09','MISSING_STOCK',['LSXMA','LSXMB','LSXMK','Liberty SiriusXM common stock','0.8375 of a share','in lieu of any fractional','one-tenth (0.1)'],{'New_Sirius':'0.8375','exclude_other_issuer_ratio':'0.1','fraction':'cash_in_lieu'}),
'BATRK1':('2023-07-18','CLASS_REDEMPTION',['BATRA','BATRK','Liberty Braves common stock','one share of the corresponding series'],{'Atlanta_Braves':'1','historical_symbol_check':True}),
'LEXEA':('2019-07-26','ROUNDING',['Series A common stock','Series B common stock','exchange ratio equal to 0.36','rounded up to the next whole share'],{'Expedia':'0.36','fraction':'round_up_holder_series'}),
'CHUBK':('2018-05-21','MISSING_CASH',["CommerceHub's Series A, Series B and Series C",'$22.75 in cash','withholding taxes'],{'cash_usd':'22.75','classes':'A/B/C'}),
'QADA':('2021-11-05','MISSING_CASH',['Class A Common Stock','Class B Common Stock','QADA','QADB','$87.50 in cash per Share'],{'cash_usd':'87.50','classes':'A/B'}),
'NBRVF':(None,'ISSUER_ASSET_SALE',['NBRV','Asset Purchase Agreement','Sumitomo','lefamulin','Item 2.01'],{}),
'FTDCQ':(None,'ISSUER_ASSET_SALE',['FTD','Item 2.01','completed the sale','Interflora Sale','FTD UK Holdings Limited'],{}),
'ACER':('2023-11-17','OTC_AND_CVR',['November 9, 2023','OTC Pink','Merger was completed','0.1210 of a share','Zevra common stock','non-transferable contingent value right'],{'OTC_start':'2023-11-09','Zevra':'0.1210','CVR':'1'}),
'STRZB':('2016-12-08','MULTI_CLASS',['Starz Series B Common Stock','$7.26 in cash','0.6321 of a share of Lions Gate Non-Voting Stock',"0.6321 of a share of Lions Gate's Class A",'0.6784'],{'series_B_cash':'7.26','voting_shares':'0.6321','nonvoting_shares':'0.6321','exclude_A':'0.6784'}),
'LVNTA':('2018-03-09','SERIES_EXCHANGE',['Series A Liberty Ventures','LVNTA','for one share of GLIBA','Series B Liberty Ventures','LVNTB','for one share of GLIBB'],{'LVNTA':'GLIBA','LVNTB':'GLIBB','ratio':'1'})}
ALIASES={'LSXMA':'LSXMK','LSXMB':'LSXMK','BATRA1':'BATRK1','CHUBB':'CHUBK','LVNTB':'LVNTA'}
class Text(HTMLParser):
    def __init__(self):
        super().__init__();self.items=[]
    def handle_data(self,data):self.items.append(data)
def norm(s):
    return ' '.join(s.replace('’',"'").replace(chr(8203),'').lower().split())
def validate(file,ticker):
    f=Path(file['path'])
    check(sha(f)==file['hash'] and sha(f.with_suffix('.htm.json'))==file['receipt'],'原件')
    h=f.read_text(errors='replace')
    alt=Text();alt.feed(h);alt.close()
    a,b=norm(clean(h)),norm(' '.join(alt.items))
    when,kind,markers,terms=SPECS[ALIASES.get(ticker,ticker)]
    if when:markers=markers+[date.fromisoformat(when).strftime('%B %-d, %Y')]
    positions=[]
    for marker in markers:
        phrase=norm(marker)
        check(phrase in a and phrase in b,ticker+' '+phrase)
        positions.append([a.index(phrase),b.index(phrase),len(phrase)])
    return dict(date=when,flag=kind,terms=terms,positions=positions,primary=file)
def run():
    guard(OUT,4<<30)
    check(sha(RESULT)=='519c25610ce8f22d59c37298d8880aef3e144eda5c7c67cee9a622428ed51996'
       and read(RESULT)['binding']==sha(INDEX) and read(INDEX)['sample']==sha(RECEIPT)
       and read(RECEIPT)['binding']==sha(SCOPE) and read(SCOPE)['source']==sha(PROOF)
       and read(PROOF)['source']==sha(REPORT),'绑定')
    targets={}
    for key,v in read(SCOPE)['targets'].items():
        targets[key]=(v['key'][4],read(RECEIPT)['files'][key])
    for acc,cases in read(INDEX)['cases'].items():
        for sid,ticker,day,num in cases:
            pair=(acc,read(RESULT)['files'][acc])
            check(targets.setdefault(ticker,pair)==pair,'复用')
    check(len(targets)==24 and len({acc for acc,f in targets.values()})==19,'去重')
    out=[];stats=Counter();terms=[];shared={sid for r in read(PROOF)['shared'].values() for sid in r}
    for v in read(REPORT)['events']:
        k=v['ticker'];source=v['kind'];sid=v['id'];cat='REVIEW'
        if k in targets:
            acc,file=targets[k]
            check(any(a==acc for a,n in v['links']),'文件关联')
            x=validate(file,k)
            f,=[r for r in v['filings'] if r['accessionNumber']==acc]
            check(file['url'].endswith('/'+str(int(v['cik']))+'/'+acc.replace('-','')+'/'+f['primaryDocument']),'原档')
            when=x['date']
            x.update(id=sid,ticker=k,day=v['day'],accession=acc,received=f['acceptanceDateTime'],source_type=source,
              days_from_last=(date.fromisoformat(when)-date.fromisoformat(v['day'])).days if when else None,
              security_confirmed=False,confirmed_payment=None,eligible=False)
            terms.append(x)
            cat='CLAUSE_'+x['flag']
        elif sid in shared:cat='SHARED_CLASS_CHECK'
        elif len(v['links'])>1:cat='MULTIPLE_RECORDS'
        elif source=='ELECTION':cat='NEEDS_PRORATION'
        elif source=='NO_DEAL_TERMS':
            kinds={e[1] for e in v['actions']}
            if 'bankruptcyliquidation' in kinds:cat='DISTRESS_OR_LIQUIDATION'
            elif 'exchangeto' in kinds:cat='VENUE_CONTINUITY'
            else:cat='NO_TERMS'
        elif v['links']:cat='SAME_FILE_TERMS_PENDING'
        else:cat='NO_COMMON_PAIR'
        stats[cat]+=1
        out.append([sid,v['day'],k,cat,source,[z[0] for z in v['windows']],None])
    check(len(terms)==24 and len(out)==2020 and sum(len(v[5]) for v in out)==2033,'回查')
    a=next(x['terms'] for x in terms if x['ticker']=='ABDC')
    check(Decimal(a['gross_cash'])-Decimal(a['deduct_paid_dividend'])==Decimal(a['net_cash']),'股息')
    result=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,
      inputs={str(p):sha(p) for p in [REPORT,PROOF,RECEIPT,SCOPE,INDEX,RESULT]},terms=terms,counts=dict(stats),
      cases=out,columns=['security_id','last_quote','ticker','review_reason','source_hint','signal_dates','confirmed_payment'],
      eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REVIEW,result),dict(stats))
    check(read(REVIEW)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'收益输入.lock'):run()
