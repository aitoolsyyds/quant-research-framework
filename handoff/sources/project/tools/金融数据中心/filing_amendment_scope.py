"""Locate scope in each non-instance amendment. Never synthesize a missing reported number."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
import hashlib
from center import V,M,check,guard,read,sha,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from filing_family_envelope import PROOF as SOURCE,SOURCE as FILES,SCOPE,REPORT,POLICY as BASE
from filing_family_complete import FS
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'无实例修订范围'/sha(SCRIPT)[:16]
PROOF=OUT/'正文逐件.json'
POLICY=dict(BASE,目标='逐份看无独立实例修订件的实际更改范围，区分披露变化、复列财表和附件。',范围='由完整版本附件核验回执反查所有空位，按申报号和行号交叉核对。',判断规则='锚定封面、修订原因、修订所涉事项和例外。区分数字复列、文本修订及未明示的范围。会计准则的修订不能替代申报修订说明。',失败恢复='保留上游，原件、范围、时间、序号或引文变化即停止重查。',业务边界='仅解释报送范围，未核报表不能机械继承前值。范围说明、财务重列和下一份有金额的申报分别登记。',完成条件='27 件、83 个版本位置、77 个事实分别独立计数，均可反查正文及相邻版本。')
# Primary-document phrases are accession-specific, not general classification rules.
SCOPES={
'0000078749-15-000025':('PART_III','Items 10 through 14 of Part III','to include Part III information'),
'0000862861-15-000013':('COVER','update the date on the cover page','does not amend any other information'),
'0000878526-18-000032':('EXHIBIT_INDEX','update the Exhibit Index','no financial statements are contained'),
'0000878526-18-000044':('PART_III_INDEX','Items 10, 11, 12, 13, and 14 of Part III','update the Exhibit Index'),
'0000899751-15-000011':('CASH_FLOW_TYPO','extraneous numerical information','Consolidated Statements of Cash Flows','do not affect the XBRL data'),
'0000930413-14-002872':('NOTE_6','solely to clarify certain disclosures set forth in footnote 6','6. INVESTMENT IN NEW MEADOWLANDS RACETRACK'),
'0001013871-14-000006':('ATTESTATION','include the attestation report','does not affect the original financial statements'),
'0001062993-15-002280':('PART_III','solely for the purpose of disclosing information required in Part III','other than Part III and Part IV'),
'0001062993-18-001528':('TECHNICAL_REPORTS','technical reports filed on April 6, 2018','No other changes, amendments, alterations or additions'),
'0001144204-14-039283':('SIGNATURE','corrected dates on the signature page','correct the signatures'),
'0001144204-14-058024':('CONTROLS','Management’s Report on Internal Controls','does not change any of the other disclosure'),
'0001144204-14-063271':('PART_III','solely for the purpose of disclosing information required in Part III','other than Part III and Part IV'),
'0001144204-15-064214':('CONTROLS','changes to Item 4','quarter ended March 31, 2015','No changes have been made to the Original Filing'),
'0001144204-15-064227':('CONTROLS','changes to Item 4','quarter ended June 30, 2015','No changes have been made to the Original Filing'),
'0001144204-16-136617':('SCOPE_UNRESOLVED','FORM 20-F/A (Amendment No. 2','FOR THE FISCAL YEAR ENDED DECEMBER 31, 2015'),
'0001144204-16-140599':('SCOPE_UNRESOLVED','FORM 20-F/A (Amendment No. 3','FOR THE FISCAL YEAR ENDED DECEMBER 31, 2015'),
'0001193125-13-329140':('CONTROLS_REVENUE_RISK','Part I, Item 4','Changes in Internal Control over Financial Reporting','historically recognized revenue'),
'0001193125-15-329341':('AGREEMENT','confidential treatment request','re-instating certain information','no other changes have been made'),
'0001193125-16-570144':('PART_III','to amend Part III','no longer intend to file our definitive proxy statement'),
'0001213900-14-002759':('PART_III_INDEX','Items 10, 11, 12, 13 and 14','addition of the Part III information and updates to the Exhibit Index'),
'0001279569-15-001446':('AUDIT_AND_CONTROLS','Exhibit 99.2','amended Report of Independent Registered Public Accounting Firm','material weakness','does not amend the audited consolidated financial statements'),
'0001297996-16-000151':('SUBSIDIARIES','restate Exhibits 21.1 and 21.2','include additional subsidiaries'),
'0001393905-14-000280':('FILER_STATUS','not required to file as an accelerated filer','still a smaller reporting company'),
'0001393905-15-000211':('PART_III','with respect to Items 10-14','Changes made in this amendment include: PART III'),
'0001437749-14-011403':('REPLACEMENT','replaces in its entirety Items 1 through 14','comment letter dated May 15, 2014'),
'0001445305-14-003980':('CERTIFICATION','amend the certification attached as Exhibit 31.2','Original Filing is unchanged'),
'0001499807-17-000023':('AUDIT','replace the audit report of KPMG','does not modify the unqualified opinion')}
def run():
    guard(OUT,3<<30);env=read(SOURCE);cfg=read(SCOPE);doc=read(REPORT)
    check(sha(SOURCE)=='669f2a1ec50660f8bb625e3fcb0c856d76cee5ad7938ea85d3d35ed9eac3fed2'
       and env['source']==sha(REPORT) and sha(SCOPE)==doc['scope'] and sha(FS)==cfg['facts'] and sha(PLAN)==cfg['plan'],'上游')
    check(SCOPES.keys()=={k for k,d in env['documents'].items() if d['gaps']},'无实例范围')
    rows={r['rid']:r for r in read(FS)['rows']};series={r['rid']:r for r in doc['series']}
    cases={};tracked=set();hits=Counter();changed=set()
    for k,(scope,*phrases) in SCOPES.items():
        p=FILES/(k+'.json');d=read(p);t=cfg['tasks'][k];entry=env['documents'][k]
        check(sha(p)==entry['source'] and d['state']=='NO_UNIQUE_INSTANCE' and not entry['instances'],'明细')
        h,texts=parse(t,d['receipt']);check(h==d['header'] and all(h['checks'].values()) and t['form'].endswith('/A'),'申报头')
        seq,=h['primary'];body=texts[seq];pos=0;quotes=[]
        for s in phrases:
            start=body.find(s,pos);check(start>=0,k+' '+s);pos=start+len(s);quotes.append([start,s])
        if scope=='SCOPE_UNRESOLVED':check('This amendment defers the effective date of the previously issued ASU' in body,'会计准则')
        refs=[];matches=[]
        for rid,j,phase in entry['gaps']:
            a=rows[rid];v=series[rid];values=v['values']
            check(t['reportDate']==a['reportperiod'] and t['cik']==a['cik'] and k==v['chain'][j] and values[j] is None
              and v['stamps'][j]==t['acceptanceDateTime'] and (rid,j) not in tracked,'归属')
            tracked.add((rid,j));hits[phase]+=1
            def locate(indices):
                for index in indices:
                    if values[index] is not None:return [v['chain'][index],v['stamps'][index],values[index]]
            left=locate(range(j-1,-1,-1));right=locate(range(j+1,len(values)))
            different=bool(left and right and Decimal(left[2])!=Decimal(right[2]))
            if different:changed.add(rid)
            refs.append(dict(rid=rid,index=j,phase=phase,left=left,right=right,different=different,item=a['item'],eligible=False))
            for n in {int(a['raw_value']),int(a['candidate'])}:
                for scale in (1,1000,1000000):
                    if n%scale:continue
                    token=f'{n//scale:,}'
                    if len(token)<4:continue
                    for seq2,b in texts.items():
                        if token in b:matches.append([rid,seq2,token,scale,b.count(token)])
        cases[k]=dict(scope=scope,anchors=quotes,body=hashlib.sha256(body.encode()).hexdigest(),file=sha(p),
            primary=seq,refs=refs,search_hints=matches,eligible=False)
    expected={(r['rid'],i) for r in series.values() for i,x in enumerate(r['values']) if x is None}
    check(expected==tracked and len(expected)==83 and {n for n,_ in tracked}==set(env['affected']) and hits==env['phase'],'全覆盖')
    result=dict(policy=POLICY,program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),source=sha(SOURCE),cases=cases,
        different=sorted(changed),positions=dict(hits),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,result),hits,len(changed),[k for k,d in cases.items() if d['search_hints']]);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
