"""Omitted real rows and omitted opposite-value synthetic rows must fail exact selection equality."""
from copy import deepcopy
from pathlib import Path
import csv,io,json,zipfile
import verify as v

def rejected(fn):
 try:fn()
 except AssertionError as e:assert 'SOURCE_SELECTION_MULTISET_MISMATCH'in str(e);return
 raise AssertionError('INCOMPLETE_SELECTION_ACCEPTED')
def csv_bytes(fields,rows):
 f=io.StringIO(newline='');w=csv.DictWriter(f,fieldnames=fields,lineterminator='\r\n');w.writeheader();w.writerows(rows);return f.getvalue().encode()
def main():
 for ref in v.doc(v.H/'CODE_RELEASE.json')['pins']:v.checked(ref)
 old_release=v.doc(v.V1/'RELEASE.json')
 for ref in old_release['pins']:v.checked(ref)
 p=v.doc(v.V1/'PHYSICAL_SOURCE_WITNESSES.json');cases=[]
 for name in v.DERIVED:
  source=v.DER/name;fresh,_=v.full_filter(source.read_bytes(),str(source),lambda r:r['ticker']in v.NATIVES);v.equal_multiset(p['derived_rows'][name],fresh,name);assert fresh;rejected(lambda:v.equal_multiset(fresh[1:],fresh,'omit_real_derived/'+name));cases.append(dict(case='omit_real_derived',source=name,omitted_ticker=fresh[0]['row']['ticker'],physical_line=fresh[0]['physical_line_start'],rejected=True))
 for table in ('actions','tickers'):
  archive=v.RAW/'raw'/(table+'.zip')
  with zipfile.ZipFile(archive)as z:raw=z.read(table+'.csv')
  all9,_=v.full_filter(raw,str(archive)+'!'+table+'.csv',lambda r:r['ticker']in v.NATIVES);fresh=[w for w in all9 if w['row']['action']in v.ROLES]if table=='actions'else[w for w in all9 if w['row']['table']=='stocks'];v.equal_multiset(p['raw_rows'][table],fresh,table);assert fresh;rejected(lambda:v.equal_multiset(fresh[1:],fresh,'omit_real_raw/'+table));rejected(lambda:v.equal_multiset(fresh+[fresh[0]],fresh,'extra_duplicate/'+table));cases.append(dict(case='omit_real_raw_and_extra_duplicate',source=table,omitted_ticker=fresh[0]['row']['ticker'],physical_line=fresh[0]['physical_line_start'],rejected=True))
 # Explicitly synthetic complete CSVs: supplied witnesses are faithful, but omit the opposite candidate.
 actions=[dict(date='2010-01-01',action='sicchangefrom',ticker='IEP',name='fixture',value='3674.0',contraticker='',contraname='fixture'),dict(date='2011-01-01',action='sicchangefrom',ticker='IEP',name='fixture',value='6798.0',contraticker='',contraname='fixture')]
 fields=list(actions[0]);fresh,_=v.full_filter(csv_bytes(fields,actions),'EXPLICIT_SYNTHETIC_RAW_SIC',lambda r:r['ticker']in v.NATIVES);assert fresh[1]['row']['value']=='6798.0';rejected(lambda:v.equal_multiset(fresh[:1],fresh,'omit_opposite_raw_sic6798'));cases.append(dict(case='omit_opposite_raw_sic6798',synthetic=True,rejected=True))
 venue=[r|dict(ticker='KEGX',action='exchangefrom',contraname='OTC'if i==0 else'NASDAQ')for i,r in enumerate(actions)];fresh,_=v.full_filter(csv_bytes(fields,venue),'EXPLICIT_SYNTHETIC_RAW_VENUE',lambda r:r['ticker']in v.NATIVES);rejected(lambda:v.equal_multiset(fresh[:1],fresh,'omit_opposite_raw_nasdaq'));cases.append(dict(case='omit_opposite_raw_nasdaq',synthetic=True,rejected=True))
 sic=[dict(ticker='IEP',permaticker='124754',start_date='2010-01-01',end_date_exclusive='2011-01-01',sic_code='3674.0'),dict(ticker='IEP',permaticker='124754',start_date='2011-01-01',end_date_exclusive='',sic_code='6798.0')];fresh,_=v.full_filter(csv_bytes(list(sic[0]),sic),'EXPLICIT_SYNTHETIC_DERIVED_SIC',lambda r:r['ticker']in v.NATIVES);rejected(lambda:v.equal_multiset(fresh[:1],fresh,'omit_opposite_derived_sic6798'));cases.append(dict(case='omit_opposite_derived_sic6798',synthetic=True,rejected=True))
 # A nonqualification action is still inventoried, but deliberately excluded only from the old proof projection.
 actions[1]=actions[1]|dict(action='dividend',name='quoted\nmultiline fixture');fresh,meta=v.full_filter(csv_bytes(fields,actions),'EXPLICIT_SYNTHETIC_ALL_ACTIONS',lambda r:r['ticker']in v.NATIVES);assert len(fresh)==2 and fresh[1]['physical_line_end']>fresh[1]['physical_line_start'];projection=[w for w in fresh if w['row']['action']in v.ROLES];v.equal_multiset(projection,[fresh[0]],'declared_projection_preserves_full_inventory');cases.append(dict(case='all_action_inventory_vs_declared_projection_and_multiline',synthetic=True,passed=True))
 for ref in old_release['pins']:v.checked(ref)
 result=dict(status='SOURCE_COMPLETENESS_OMISSION_AND_OPPOSITE_CANDIDATE_NEGATIVES_PASSED',cases=cases,old_frozen_outputs_unchanged=True,qualification_changes=0,factor_calls=0)
 with(v.H/'TEST_RESULTS.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
 print(json.dumps(dict(status=result['status'],cases=len(cases))))
if __name__=='__main__':main()
