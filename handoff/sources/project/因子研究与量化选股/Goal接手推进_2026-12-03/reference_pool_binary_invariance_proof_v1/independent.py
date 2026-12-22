"""Independent physical readback and universal predicate checks; does not call prove.py or its classifier."""
from pathlib import Path
from decimal import Decimal
from hashlib import sha256
from collections import Counter
import csv,io,json,zipfile
H=Path(__file__).resolve().parent;G=H.parent;ROOT=G.parent;DER=ROOT/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
def doc(p):return json.loads(Path(p).read_bytes())
def check_ref(ref):
 p=Path(ref['path']);assert p.resolve()==p;raw=p.read_bytes();assert len(raw)==ref['bytes']and sha256(raw).hexdigest()==ref['sha256'];return raw

def main():
 for ref in doc(H/'VERIFIER_CODE.json')['pins']:check_ref(ref)
 physical=doc(H/'PHYSICAL_SOURCE_WITNESSES.json');proof=doc(H/'PROOFS.json');impact=doc(H/'COUNTEREXAMPLES_AND_IMPACT.json');witness_count=0;lookups={}
 for name,meta in physical['csv_metadata'].items():
  raw=Path(meta['source']).read_bytes();assert len(raw)==meta['uncompressed_bytes']and sha256(raw).hexdigest()==meta['uncompressed_sha256'];lines=raw.splitlines(keepends=True);header=meta['header_witness'];assert b''.join(lines[header['physical_line_start']-1:header['physical_line_end']]).decode('utf-8-sig')==header['raw_utf8'];lookups[name]={}
  for w in physical['derived_rows'][name]:
   b=b''.join(lines[w['physical_line_start']-1:w['physical_line_end']]);assert sha256(b).hexdigest()==w['raw_sha256']and b.decode('utf-8-sig')==w['raw_utf8'];rows=list(csv.DictReader(io.StringIO(','.join(meta['header'])+'\n'+b.decode('utf-8-sig'),newline='')));assert rows==[w['row']];key=json.dumps(w['row'],sort_keys=True);assert key not in lookups[name];lookups[name][key]=dict(source=meta['source'],physical_line_start=w['physical_line_start'],physical_line_end=w['physical_line_end'],raw_sha256=w['raw_sha256']);witness_count+=1
  if name=='security_master_native.csv':
   allrows=list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'),newline='')));assert len(allrows)==len({r['ticker']for r in allrows})==len({r['permaticker']for r in allrows})==21052
  del raw,lines
 for table,meta in physical['raw_metadata'].items():
  compressed=check_ref(meta['zip']);check_ref(meta['receipt'])
  with zipfile.ZipFile(io.BytesIO(compressed))as z:raw=z.read(table+'.csv')
  assert len(raw)==meta['uncompressed_bytes']and sha256(raw).hexdigest()==meta['uncompressed_sha256'];lines=raw.splitlines(keepends=True)
  for w in physical['raw_rows'][table]:
   b=b''.join(lines[w['physical_line_start']-1:w['physical_line_end']]);assert sha256(b).hexdigest()==w['raw_sha256']and b.decode('utf-8-sig')==w['raw_utf8'];rows=list(csv.DictReader(io.StringIO(','.join(meta['header'])+'\n'+b.decode('utf-8-sig'),newline='')));assert rows==[w['row']];witness_count+=1
  if table=='tickers':
   stocks=[r for r in csv.DictReader(io.StringIO(raw.decode('utf-8-sig'),newline=''))if r['table']=='stocks'];assert len(stocks)==len({r['ticker']for r in stocks})==len({r['permaticker']for r in stocks})==21052
  del raw,lines,compressed
 for ref in physical['sources']:check_ref(ref)
 month_plan=doc(ROOT/'本地自动流水线_2026-12-03/history2_full_period_batch_v1/MONTH_NODE_PLAN.json');links=[];counts=Counter();all_nodes=[]
 for record in proof['records']:
  ticker=record['ticker'];native=record['native'];rawmaster=next(w['row']for w in physical['raw_rows']['tickers']if w['row']['ticker']==ticker);assert int(rawmaster['permaticker'])==native;assert all(record['derived_master']['row'][k]==v for k,v in rawmaster.items())
  isvenue=ticker=='KEGX';values=set();source_intervals=physical['derived_rows']['exchange_intervals_vendor_reconstruction.csv'if isvenue else'sic_intervals_vendor_reconstruction.csv'];field='exchange'if isvenue else'sic_code'
  values.update(w['row'][field]for w in source_intervals if w['row']['ticker']==ticker);values.add(rawmaster['exchange'if isvenue else'siccode'])
  rawactions=[w['row']for w in physical['raw_rows']['actions']if w['row']['ticker']==ticker]
  values.update(a['contraname'if isvenue else'value']for a in rawactions if a['action']in(['exchangefrom','exchangeto']if isvenue else['sicchangefrom','sicchangeto']))
  for issue in record['original_chain_issues']:
   for key in ['expected_from','actual_from','expected','actual']:
    if key in issue:values.add(issue[key])
  assert values==set(record['certificate']['values'])
  if isvenue:assert values and all(v and v!='NASDAQ'for v in values)
  else:
   nums=[Decimal(v)for v in values];assert nums and all(v.is_finite()and v==v.to_integral_value()and v!=6798 for v in nums)
  assert record['exact_chain_resolved']is False and record['requires_new_root_adopted_isolation_policy']is True and record['legal_reit_status_proven']is False
  segs=record['segments'];assert segs and all(x['end_exclusive']>x['start_inclusive']for x in segs);assert all(x['end_exclusive']==y['start_inclusive']for x,y in zip(segs,segs[1:]));segment_links=[]
  for seg in segs:
   vr=seg['source_venue'];sr=seg['source_sic'];assert vr['start_date']<=seg['start_inclusive']and(not vr['end_date_inclusive']or seg['start_inclusive']<=vr['end_date_inclusive']);assert sr['start_date']<=seg['start_inclusive']and(not sr['end_date_exclusive']or seg['start_inclusive']<sr['end_date_exclusive']);assert seg['binary_predicate']is False
   segment_links.append(dict(start_inclusive=seg['start_inclusive'],end_exclusive=seg['end_exclusive'],venue_source=lookups['exchange_intervals_vendor_reconstruction.csv'][json.dumps(vr,sort_keys=True)],sic_source=lookups['sic_intervals_vendor_reconstruction.csv'][json.dumps(sr,sort_keys=True)]))
  selected=[]
  for cell in record['months']:
   original=month_plan['months'][cell['month']]['delayed_output'];assert cell['node']==original;assert original['known_at_model']==original['asof_at'];all_nodes.append(original['date_key'])
   if cell['in_affected_existing_unknown_set']:
    assert cell['state']==2 and record['life_start']<=original['date_key']and(not record['last_trade_inclusive']or original['date_key']<=record['last_trade_inclusive']);assert any(s['start_inclusive']<=original['date_key']<s['end_exclusive']for s in segs);selected.append(cell['month']);counts[record['kind']]+=1
  assert len(selected)==record['existing_affected_months'];links.append(dict(native=native,ticker=ticker,life_source=lookups['listing_life_boundaries.csv'][json.dumps(record['life'],sort_keys=True)],derived_master_source=lookups['security_master_native.csv'][json.dumps(record['derived_master']['row'],sort_keys=True)],segments=segment_links,affected_months=selected))
 assert counts==dict(VENUE_NOT_NASDAQ=131,SIC_NOT_6798_PROXY=599)and max(all_nodes)=='2026-01-02';assert proof['qualification_changed']is False and proof['formal_credit']==0 and impact['current_unknown_security_months']==68304 and impact['all192_months_still_have_unknown']is True
 # Actual empty-SIC physical counterexamples remain UNKNOWN; no number is supplied.
 wanted={r['ticker']for r in impact['counterexamples'][-1]['entities']};p=DER/'sic_intervals_vendor_reconstruction.csv';raw=p.read_bytes();lines=raw.splitlines(keepends=True);rd=csv.DictReader(io.StringIO(raw.decode(),newline=''));missing=[]
 for r in rd:
  if r['ticker']in wanted:
   assert r['sic_code']=='';b=b''.join(lines[rd.line_num-1:rd.line_num]);missing.append(dict(row=r,physical_line=rd.line_num,raw_sha256=sha256(b).hexdigest(),raw_utf8=b.decode()))
 assert {x['row']['ticker']for x in missing}==wanted
 with(H/'SOURCE_LINKS_AND_EMPTY_COUNTEREXAMPLES.json').open('x')as f:json.dump(dict(links=links,empty_sic_source=str(p),empty_sic_source_sha256=sha256(raw).hexdigest(),empty_sic_rows=missing,all_empty_sic_unknowns_unchanged=True),f,ensure_ascii=False,indent=2)
 for ref in doc(H/'VERIFIER_CODE.json')['pins']:check_ref(ref)
 result=dict(status='INDEPENDENT_PHYSICAL_ROWS_AND_BINARY_CERTIFICATES_VERIFIED_NOT_ADOPTION',natives=9,physical_witness_records=witness_count,intervals=sum(len(x['segments'])for x in links),all_original_month_node_clocks_exact=True,venue_unknown_candidate_months=131,sic_unknown_candidate_months=599,empty_sic_entities_kept=9,current_unknown_unchanged=68304,qualification_changes=0,factor_calls=0,formal_credit=0)
 with(H/'INDEPENDENT_RESULT.json').open('x')as f:json.dump(result,f,indent=2);f.write('\n')
 return result
if __name__=='__main__':print(json.dumps(main()))
