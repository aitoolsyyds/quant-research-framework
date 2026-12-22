"""Re-select full original CSVs independently; v1 physical fidelity did not prove selection completeness."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
from hashlib import sha256
import csv,io,json,zipfile
H=Path(__file__).resolve().parent;G=H.parent;V1=G/'reference_pool_binary_invariance_proof_v1';ROOT=G.parent;DER=ROOT/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';RAW=ROOT/'研究数据/Sharadar全历史_2026-12-01'
NATIVES={'KEGX':199074,'IEP':124754,'DSPG':197519,'SKIN':632046,'XRX':199200,'MCOM':110365,'HGAS':632817,'SPEC':636527,'APGN':633153}
DERIVED=('security_master_native.csv','listing_life_boundaries.csv','paired_historical_events.csv','exchange_intervals_vendor_reconstruction.csv','sic_intervals_vendor_reconstruction.csv')
ROLES=frozenset(('listed','initiated','delisted','spacunitseparation','exchangefrom','exchangeto','sicchangefrom','sicchangeto','tickerchangefrom','tickerchangeto'))
def doc(p):return json.loads(Path(p).read_bytes())
def pin(p):
 p=Path(p);assert p.resolve()==p and 'dependency_windows'not in p.name;raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
def checked(ref):
 p=Path(ref['path']);a=pin(p);assert all(a[k]==ref[k]for k in ['path','bytes','sha256']),'SOURCE_PIN_DRIFT';return p

def full_filter(raw,source,selector):
 """Parse to EOF; physical positions come from the independent whole-stream CSV reader."""
 lines=raw.splitlines(keepends=True);reader=csv.DictReader(io.StringIO(raw.decode('utf-8-sig'),newline=''));header=reader.fieldnames;previous=reader.line_num;selected=[];records=0
 for row in reader:
  records+=1;start=previous+1;end=reader.line_num;previous=end
  if selector(row):
   body=b''.join(lines[start-1:end]);selected.append(dict(source=source,physical_line_start=start,physical_line_end=end,raw_sha256=sha256(body).hexdigest(),raw_utf8=body.decode('utf-8-sig'),row=row))
 return selected,dict(source=source,records_parsed_to_EOF=records,physical_lines=reader.line_num,headers=header,source_bytes=len(raw),source_sha256=sha256(raw).hexdigest(),selected_rows=len(selected))
def fingerprint(rows):
 return Counter(json.dumps(r,ensure_ascii=False,sort_keys=True,separators=(',',':'))for r in rows)
def equal_multiset(actual,expected,label):
 a=fingerprint(actual);e=fingerprint(expected)
 assert a==e,json.dumps(dict(code='SOURCE_SELECTION_MULTISET_MISMATCH',label=label,missing_rows=sum((e-a).values()),extra_rows=sum((a-e).values())))
 return dict(label=label,selected_rows=len(expected),missing=0,extra=0,multiplicity_and_physical_positions_checked=True)
def source_values(ticker,raw_all,derived,issues):
 venue=ticker=='KEGX';vals=set()
 for w in raw_all['tickers']:
  r=w['row']
  if r['ticker']==ticker and r['table']=='stocks':vals.add(r['exchange'if venue else'siccode'])
 for w in raw_all['actions']:
  r=w['row']
  if r['ticker']==ticker and r['action']in (('exchangefrom','exchangeto')if venue else('sicchangefrom','sicchangeto')):vals.add(r['contraname'if venue else'value'])
 for w in derived['exchange_intervals_vendor_reconstruction.csv'if venue else'sic_intervals_vendor_reconstruction.csv']:
  r=w['row']
  if r['ticker']==ticker:vals.add(r['exchange'if venue else'sic_code'])
 for r in issues['exchange'if venue else'sic']:
  if r['ticker']==ticker:
   for key in ('expected_from','actual_from','expected','actual'):
    if key in r:vals.add(r[key])
 return vals

def main():
 for ref in doc(H/'CODE_RELEASE.json')['pins']:checked(ref)
 release=doc(V1/'RELEASE.json')
 for ref in release['pins']:checked(ref)
 for name in ['CODE_RELEASE.json','VERIFIER_CODE.json']:
  for ref in doc(V1/name)['pins']:checked(ref)
 physical=doc(V1/'PHYSICAL_SOURCE_WITNESSES.json');proof=doc(V1/'PROOFS.json');assert set(physical['csv_metadata'])==set(physical['derived_rows'])==set(DERIVED);assert set(physical['raw_metadata'])==set(physical['raw_rows'])=={'actions','tickers'}
 derived={};raw_all={};parsed=[];comparisons=[]
 for name in DERIVED:
  p=DER/name;assert physical['csv_metadata'][name]['source']==str(p);raw=p.read_bytes();rows,meta=full_filter(raw,str(p),lambda r:r['ticker']in NATIVES);assert meta['source_sha256']==physical['csv_metadata'][name]['uncompressed_sha256'];comparisons.append(equal_multiset(physical['derived_rows'][name],rows,'derived/'+name));derived[name]=rows;parsed.append(meta)
 for table in ('actions','tickers'):
  archive=RAW/'raw'/(table+'.zip');receipt=doc(RAW/'evidence'/(table+'.json'));assert physical['raw_metadata'][table]['zip']['path']==str(archive);assert pin(archive)['sha256']==receipt['sha256']and archive.stat().st_size==receipt['bytes']
  with zipfile.ZipFile(archive)as z:
   member=z.getinfo(table+'.csv');assert len(z.infolist())==1 and receipt['members']==[dict(name=member.filename,bytes=member.file_size,crc32=member.CRC)];raw=z.read(member)
  assert sha256(raw).hexdigest()==physical['raw_metadata'][table]['uncompressed_sha256'];all_selected,meta=full_filter(raw,str(archive)+'!'+table+'.csv',lambda r:r['ticker']in NATIVES);raw_all[table]=all_selected;parsed.append(meta)
  projection=[w for w in all_selected if w['row']['action']in ROLES]if table=='actions'else[w for w in all_selected if w['row']['table']=='stocks']
  comparisons.append(equal_multiset(physical['raw_rows'][table],projection,'raw/'+table+'/declared_qualification_projection'))
  if table=='tickers':
   stocks=[r for r in csv.DictReader(io.StringIO(raw.decode('utf-8-sig'),newline=''))if r['table']=='stocks'];assert len(stocks)==len({r['ticker']for r in stocks})==len({r['permaticker']for r in stocks})==21052;assert len(projection)==9 and {w['row']['ticker']:int(w['row']['permaticker'])for w in projection}==NATIVES
  del raw
 issues={k:doc(DER/n)for k,n in [('exchange','exchange_chain_issues.json'),('sic','sic_chain_issues.json')]};records={r['ticker']:r for r in proof['records']};assert len(proof['records'])==len(records)==9 and {t:r['native']for t,r in records.items()}==NATIVES
 certificates=[]
 for ticker,native in NATIVES.items():
  record=records[ticker];fresh=source_values(ticker,raw_all,derived,issues);assert fresh==set(record['certificate']['values']),'COMPLETE_CANDIDATE_UNIVERSE_DIFFERS_FROM_V1';assert fresh and ''not in fresh
  if ticker=='KEGX':assert all(v!='NASDAQ'for v in fresh)
  else:
   numeric=[Decimal(v)for v in fresh];assert all(v.is_finite()and v==v.to_integral_value()and v!=6798 for v in numeric)
  actual_issues=[x for x in issues['exchange'if ticker=='KEGX'else'sic']if x['ticker']==ticker];equal_multiset(record['original_chain_issues'],actual_issues,'all_chain_issue_rows/'+ticker)
  certificates.append(dict(ticker=ticker,native=native,all_actual_source_candidates=sorted(fresh),binary_constant_false=True,exact_chain_resolved=False,qualification_adopted=False))
 # The old proof's own selected physical rows are not used to drive any selector above.
 inventory=dict(raw_all_nine_tickers_all_roles=raw_all,derived_all_nine_tickers_all_rows=derived,source_parses=parsed,selection_comparisons=comparisons,raw_actions_all_type_counts=dict(Counter(w['row']['action']for w in raw_all['actions'])),raw_actions_qualification_role_counts=dict(Counter(w['row']['action']for w in raw_all['actions']if w['row']['action']in ROLES)),raw_tickers_all_table_counts=dict(Counter(w['row']['table']for w in raw_all['tickers'])),qualification_projection_roles=sorted(ROLES),scope='Full9 ticker raw inventory is new; old raw witness contained qualification-role/stock-table projection, not every dividend/rights/nonstock row')
 with(H/'COMPLETE_SOURCE_SELECTIONS.json').open('x')as f:json.dump(inventory,f,ensure_ascii=False,indent=2);f.write('\n')
 for ref in doc(H/'CODE_RELEASE.json')['pins']:checked(ref)
 for ref in release['pins']:checked(ref)
 result=dict(status='SOURCE_SELECTION_COMPLETENESS_AND_BINARY_UNIVERSE_VERIFIED_NOT_ADOPTION',whole_csv_sources=len(parsed),natives=9,source_selection_comparisons=comparisons,certificates=certificates,all_raw_nine_ticker_actions=len(raw_all['actions']),all_raw_nine_ticker_metadata_rows=len(raw_all['tickers']),full_csv_records_scanned=sum(x['records_parsed_to_EOF']for x in parsed),old_result_scope='Physical-row faithfulness only; lacked independent selected-set completeness',new_result_scope='Full original CSV scan, exact projected witness multiset, complete freshly derived predicate candidate set',original_results_unchanged=True,qualification_changes=0,factor_calls=0,formal_credit=0,full_reference_pool_confirmed=False)
 with(H/'VERIFIED_COMPLETENESS.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
 return result
if __name__=='__main__':r=main();print(json.dumps(dict(status=r['status'],csv=r['whole_csv_sources'],scanned=r['full_csv_records_scanned'],natives=9,raw_actions=r['all_raw_nine_ticker_actions'],formal_credit=0)))
