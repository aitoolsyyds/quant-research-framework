"""Explain all six discrepancies between direct and latest implied quarter using primary report text."""
import re,hashlib
from pathlib import Path
from decimal import Decimal
from collections import Counter
from center import M,V,check,sha,guard,read,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_comparative_timing import SCOPE,REPORT,PROOF as SOURCE,OUT as PROOFS,POLICY as BASE
from filing_amendment_notes import PROOF as NOTES
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'季度倒算差异正文复验'/sha(SCRIPT)[:16]
REPORT_OUT=OUT/'冲突定位.json'
POLICY=dict(BASE,目标='检查直接披露与最新跨申报倒算不一致的全部六个比较位置。',判断规则='按申报号、表头、单位、列位置、修订说明和实际值对照。已变更业务范围、日期问题、展示单位和年度更正不得混用。',独立验收='同时按千美元正文、XML 值、年度与季度加总、各次接收时间核验。直接金额也需复验单位。',业务边界='同一申报的正文与实例不构成独立经济来源。仅保留冲突和金额解释，不把最新证据回填到历史。')
def run():
    guard(OUT,3<<30);src=read(SOURCE);cfg=read(SCOPE);manifest=read(REPORT)
    check(sha(SOURCE)=='3e4a2cf9a4397bb8474b0ce542eb2bf772bfb9deeac64a2594072a8687145faf'
      and src['input']==sha(REPORT) and manifest['scope']==sha(SCOPE) and sha(PLAN)==src['plan']
      and sha(NOTES)=='4c70d77c537ce72d87b293cc4454409e56936bf5c7f7310a79ce5d72586162a9','输入')
    ids={rid for rid,r in src['rows'].items() if r['status']=='ARITHMETIC_ONLY'}
    check(ids=={'14244','14245','114424','114425','132866','177365'},'比较范围')
    cases={};quotes={};labels=Counter()
    def locate(k,*phrases):
        h,texts=parse(cfg['tasks'][k],manifest['files'][k]);i,=h['primary'];b=texts[i]
        offset=0;positions=[]
        for phrase in phrases:
            start=b.index(phrase,offset);positions.append([start,phrase]);offset=start+len(phrase)
        quotes[k]=dict(primary=h['docs'][i],sequence=i,lookup=positions,normalized=hashlib.sha256(b.encode()).hexdigest())
        return b
    def bind(rid,code,reason,year,nine,direct):
        row=src['rows'][rid];dst=row['final']
        for key,amount in [('YEAR',year),('NINE',nine),('Q4',direct)]:
            line,=[r for r in row['rows'] if r['kind']==key and r['acc']==dst['inputs'][key]]
            check(line['verified'] and not line['excluded'] and int(line['amount'])==amount and line['time']<=dst['stamp'],'来源金额')
        check(year-nine==row['request']['mr']==int(dst['delta']) and direct!=year-nine and not dst['same_document'],'算术')
        cases[rid]=dict(code=code,reason=reason,inputs=dst,unit='USD',state='E',eligible=False)
        labels[code]+=1
    locate('0001275187-16-000034','Amounts in thousands, except per share information','Gross profit 174,316 175,796 180,174',
      'NOTE R—IMMATERIAL ERROR CORRECTIONS','Year ended May 31, 2014 As previously reported Adjustments As revised','Gross profit 179,668 506 180,174')
    locate('0001275187-15-000015','in thousands of dollars, except per share data','Nine Months Ended Feb 28, 2015 Feb 28, 2014 Feb 28, 2015 Feb 28, 2014','Gross profit 37,851 44,793 131,332 132,258')
    locate('0001275187-15-000011','2014 First quarter Second quarter Third quarter Fourth quarter (in thousands, except per share data)','Gross profit 42,580 44,885 44,793 47,410')
    check(sum([42580,44885,44793])==132258 and 132258+47410==179668 and 179668+506==180174,'ANGO')
    for rid in ('14244','14245'):
        bind(rid,'ANNUAL_CHANGE_UNALLOCATED','ANGO 年度毛利后来增加 506,000 美元。按较早累计值倒算等于把完整年度差额归入第四季，季度归属缺证。两次比较共享一组输入。',180174000,132258000,47410000)
    locate('0000049728-15-000100','NINE MONTHS ENDED JUNE 26, 2015 and JUNE 27, 2014','in thousands, except share and per share data',
       'Net sales $ 34,444 $ 32,992 $ 98,276 $ 99,934 Cost of sales 29,741 29,197 87,757 88,118 Gross profit 4,703 3,795 10,519 11,816',
       'still evaluating whether SCB will be reported as discontinued operations')
    locate('0000049728-15-000119','activity related to SCB in discontinued operations in the consolidated income statements for all periods presented',
       'YEARS ENDED SEPTEMBER 30, 2015 and 2014 (in thousands, except share and per share data)',
       'Net sales $ 126,999 $ 120,837 Cost of sales 110,704 107,148 Gross profit 16,295 13,689','quarterly amounts are rounded separately',
       'Net Sales Gross Profit','in thousands, except per share data','Fourth 2014 $ 31,600 $ 3,479','Third 2014 29,173 3,144','Second 2014 30,819 3,620','First 2014 29,244 3,446')
    locate('0000049728-15-000082','Net sales $ 35,687 $ 39,122 $ 135,621 $ 140,946 Cost of sales 32,179 33,668 120,297 123,269 Gross profit 3,508 5,454 15,324 17,677')
    check(120837-107148==13689==3479+3144+3620+3446 and 99934-88118==11816 and 31600+29173+30819+29244==120836,'IEC')
    bind('114424','BASIS_CHANGED','IEC 年度比较栏已调整终止经营，九个月数来自调整之前。后报第四季按同表销售额减毛利得 28,121 千美元，仅作同口径对照。此前直接成本为 32,179 千美元。',107148000,88118000,32179000)
    bind('114425','BASIS_CHANGED','IEC 年度比较栏已将 SCB 列作终止经营，先前三季度累计未采用该重列。按同一份后报前三季毛利相加为 10,210 千美元，扣除后与直接第四季一致。',13689000,11816000,3479000)
    locate('0001213900-15-001644','NOTE 18 - SELECTED QUARTERLY FINANCIAL DATA (UNAUDITED)','in thousands, except share and per share data',
       'NOTE 18 - SELECTED QUARTERLY FINANCIAL DATA (UNAUDITED) (continued)','Quarter 2013 First Second Third Fourth','Gross profit 5,016 9,613 7,632 25,423')
    locate('0001144204-14-066595','quarterly consolidated financial data for the four quarters of 2013','Three Months Ended March 31 June 30 September 30 December 31',
        'Gross Profit 5,016,398 9,612,718 7,632,216 25,423,147')
    p=PROOFS/'0001213900-15-001644.json';check(sha(p)==src['documents'][p.stem],'PME')
    detail,=[x for x in read(p)['results'] if x['rid']==121];h,=detail['hits'];u,=detail['precision']
    check(h[3:]==['2013-10-01','2013-12-31','USD','25423'] and u['decimals']=='0' and u['pos']==h[0],'单位冲突')
    check(5016398+9612718+7632216==22261332 and 47684479-22261332==25423147,'同报季度')
    bind('177365','DISPLAYED_THOUSANDS_VS_XML_USD','PME 后报附注 18 的季度表注明千美元，结构化实例却把 25,423 记作美元。早先修订件披露 25,423,147 美元。保留精度差，不按倍数修改。',47684479,22261332,25423)
    check(read(NOTES)['statements']['0000886163-14-000124']['amounts'][4]==14737000,'LGND')
    bind('132866','QUARTER_VS_SUBTRACTION','LGND 季度直接披露与全年减前三季度相差 1,000 美元。另一次错年风险独立记录，不推定这一差值由错年造成。',48973000,34237000,14737000)
    check(cases.keys()==ids,'缺项')
    result=dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,source=sha(SOURCE),prior=sha(NOTES),cases=cases,
       locations=quotes,counts=dict(labels),applied=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(REPORT_OUT,result),labels);check(read(REPORT_OUT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
