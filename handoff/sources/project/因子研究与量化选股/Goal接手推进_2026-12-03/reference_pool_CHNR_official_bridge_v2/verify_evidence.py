"""Read public/local identity metadata only; no qualification or factor execution."""
import csv,hashlib,json,re
from pathlib import Path
from html.parser import HTMLParser
import pyarrow.dataset as ds
H=Path(__file__).resolve().parent;G=H.parent;B=G.parent
D=B/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
D65=B/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_资格节点边界与压缩预算修复_v65'
def pin(p):
 p=p.resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for block in iter(lambda:f.read(1048576),b''):h.update(block)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def save(n,x):
 with (H/n).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
class Text(HTMLParser):
 def __init__(self):super().__init__();self.data=[]
 def handle_data(self,d):self.data.append(d)
def text(n):
 p=Text();p.feed((H/n).read_text());return re.sub(r'\s+',' ',' '.join(p.data)).strip()
sub=json.loads((H/'SEC_SUBMISSIONS.json').read_text());assert str(sub['cik']).isdigit() and int(sub['cik'])==793628
r=sub['filings']['recent'];wanted=['0000943440-10-000374','0001553350-22-000366','0001553350-23-000225','0001079973-23-000705','0001079973-24-000389','0001079973-25-001003','0001553350-26-000083','0001116502-06-000498'];ac={}
for a in wanted:
 i=r['accessionNumber'].index(a);ac[a]={k:r[k][i]for k in ['accessionNumber','filingDate','reportDate','acceptanceDateTime','form','primaryDocument']}
assert ac['0000943440-10-000374']['acceptanceDateTime']=='2010-05-26T20:49:16.000Z'
loc={};spec={'SEC_20F_2025.html':['our only class of outstanding equity securities','since November 22, 2004','market opening on June 13, 2025'], 'SEC_13DA_2006.html':['G211OU 10 9 (formerly, 169406 30 3)'],'NASDAQ_SPLIT2023.html':['G2110U117','April 3, 2023'],'NASDAQ_SPLIT2025.html':['G2110U125','June 13, 2025'],'SEC_SPLIT2025_EX99.html':['G2110U125','June 13, 2025']}
for n,terms in spec.items():
 t=text(n);items=[]
 for s in terms:
  assert s in t,(n,s);items.append(dict(exact_normalized_text=s,start_character=t.index(s)))
 loc[n]=dict(raw=pin(H/n),locator_encoding='HTMLParser.handle_data concatenated with spaces;Unicode whitespace collapsed',locators=items)
master=[(i,x)for i,x in enumerate(csv.DictReader((D/'security_master_native.csv').open()),2)if x['permaticker']=='119247'];assert len(master)==1 and master[0][0]==3862
m=master[0][1];assert m['ticker']=='CHNR' and {'G2110U109','G2110U117','G2110U125'}<=set(m['cusips'].split())
a=ds.dataset(D/'actions_native_inputs.parquet').to_table(filter=ds.field('ticker')=='CHNR').to_pylist();assert len(a)==10 and all(x['permaticker']==119247 for x in a)
splits={x['date']:x['value']for x in a if x['action']=='split'};assert splits['2023-04-03']=='0.2'and splits['2025-06-13']=='0.125'
plan=json.loads((D65/'candidate_protocol.json').read_text());assert plan['actual_time_policy']=='NULL, trust bound frozen date-state model only.'
interface=B/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json';q=json.loads(interface.read_text());assert 'Complete vendor event history within provider coverage'in q['membership_assumptions']
months=list(csv.DictReader((B/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2/derived/monthly_schedule_inputs.csv').open()));assert len(months)==192
save('ACCEPTANCE_FACTS.json',dict(source=pin(H/'SEC_SUBMISSIONS.json'),rows=ac,actual_acceptance_is_not_modeled_qualification_clock=True))
save('PRIMARY_LOCATORS.json',loc)
save('NATIVE_EVENT_MATCH.json',dict(native=119247,master=pin(D/'security_master_native.csv'),master_line=3862,master_row=m,actions=pin(D/'actions_native_inputs.parquet'),selected_action_rows=a,event_matches=[dict(date='2023-04-03',native_ratio='0.2',official_ratio='1-for-5',official_cusip='G2110U117',cusip_in_native_set=True,source='NASDAQ_SPLIT2023.html'),dict(date='2025-06-13',native_ratio='0.125',official_ratio='1-for-8',official_cusip='G2110U125',cusip_in_native_set=True,source='NASDAQ_SPLIT2025.html')],event_match_test='PASS_IDENTITY_METADATA_ONLY_NOT_QUALIFICATION_ADOPTION'))
save('MONTH_CANDIDATES.json',dict(native=119247,status='192_CONDITIONAL_TYPE_INTERVAL_CANDIDATES_FOR_ROOT_REVIEW_NOT_ADOPTED',source_interval='SEC2025 annual report Item9C explicit common-shares listed since2004-11-22;through2025 report and2026 filing',qualification_policy=pin(D65/'candidate_protocol.json'),source_contract=pin(interface),conditional_assumptions=q['membership_assumptions'],strict_historical_PIT_certified=False,not_require_same_publication_before_each_historical_month=True,exact_cusip_start_end_certified=False,months=[dict(month=str(x['score_month']),last_session=x['last_month_session'],existing='UNKNOWN',candidate_type='DIRECT_COMMON_SHARE',adopted=False)for x in months],remaining_adoption='ROOT independent acceptance of native/security-class bridge and versioned qualification evidence;no mask change authorized here'))
save('CHECK.json',dict(status='PASS_READ_ONLY_IDENTITY_SOURCE_AND_SCOPE_CHECKS',source_pins=[pin(D65/'qualification.py'),pin(D65/'README.md'),pin(D65/'candidate_protocol.json'),pin(interface)],rows=192,event_matches=2,qualification_changed=False,factor_computed=False,formal_credit=0))
print('PASS192 candidate months;2native/official event matches;8acceptance facts;qualification unchanged')
