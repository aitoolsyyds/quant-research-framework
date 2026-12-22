from pathlib import Path
import csv,gzip,json,hashlib
from collections import Counter,defaultdict
H=Path(__file__).resolve().parent
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def rows(n):
 with (H/n).open(newline='') as f:return list(csv.DictReader(f))
def main():
 # Reuse owned committed metadata only; never open any authorized source again.
 data=json.loads(gzip.decompress((H/'projected_inputs.json.gz').read_bytes()));master,targets,index,span,edges=data
 target={str(x['permaticker']):x for x in targets};mi={x['permaticker']:x for x in master};ii={x['permaticker']:x for x in index};si={x['permaticker']:x for x in span}
 assert len(target)==2590 and all(x['eligible'] is True for x in targets)
 assert all(x['security_id']=='SHARADAR:'+str(x['permaticker']) for x in targets)
 actual=rows('target_2590_company_origin_candidates.csv');siblings=rows('candidate_sibling_quote_origins.csv');w=rows('annual_date_projection_whitelist_PROPOSAL.csv')
 assert len(actual)==len({r['native_security_id'] for r in actual})==2590
 check=[];groups=defaultdict(list)
 for x in master:
  if x['CIK_state']=='COHERENT_CURRENT_CIK_CANDIDATE':groups[x['current_company_cik_candidate']].append(x['permaticker'])
 for r in actual:
  pid=r['native_security_id'];m=mi[pid];q=ii[pid];assert r['own_source_min_date']==q['source_min_date']==m['firstpricedate']
  assert r['own_origin_state']==('LEFT_BOUNDARY_CENSORED' if q['source_min_date']<='1997-12-31' else 'OBSERVED_VENDOR_ORIGIN_NOT_IPO')
  cohort=groups[m['current_company_cik_candidate']] if m['CIK_state']=='COHERENT_CURRENT_CIK_CANDIDATE' else [pid]
  expected=min(ii[s]['source_min_date'] for s in cohort if ii.get(s,{}).get('source_min_date') and ii[s]['source_min_date']<='2020-12-31')
  assert expected==r['candidate_current_group_min_quote_date'] and len(cohort)==int(r['current_candidate_sibling_count'])
  relevant=[e for e in edges if pid in e['left_native'].split(';') or pid in e['right_native'].split(';')]
  early=sum(e['endpoint_state']=='DISTINCT_CLASSES_SAME_CURRENT_CIK' and e['date_raw']<='2020-12-31' for e in relevant)
  late=sum(e['endpoint_state']=='DISTINCT_CLASSES_SAME_CURRENT_CIK' and e['date_raw']>'2020-12-31' for e in relevant)
  assert int(r['direct_before_date_edge_records'])==early and int(r['post_target_edge_records'])==late
  assert r['historical_issuer_bridge_approved']=='False' and r['age_value_not_computed']=='True'
 for s in siblings:
  pid=s['native_security_id'];assert all(ii[pid][k]==si[pid][k] for k in ['ticker','source_min_date','source_max_date','source_rows'])
  assert s['source_min_date']==ii[pid]['source_min_date'] and s['master_record_ordinal']==mi[pid]['derived_csv_data_row_ordinal']
 assert len(w)==len(siblings)==2902 and len({r['ticker'] for r in w})==2902
 ready=json.loads((H/'READY.json').read_text())
 for e in ready['files']:assert hashlib.sha256(Path(e['path']).read_bytes()).hexdigest()==e['sha256']
 save('owned_metadata_validation.json',dict(status='PASS_RECONSTRUCTION_FROM_OWNED_METADATA',checks=['2590 unique target IDs and eligible true','security_id/native relation','all2590 class and candidate-group quote minima independently reconstructed','all2590 before/after direct-edge counts independently reconstructed','2902 sibling quote-index/span/ordinal comparisons','all2902 ticker proposal keys unique','pre-read READY code unchanged'],qualification_unknown_values=dict(Counter(str(x['eligibility_unknown']) for x in targets)),target_clock_note='2021-01-04T21:00:00Z is fixed accepted target context inherited from v9 filename/controller contract; target parquet projected columns contain no timestamp; not newly inferred from price dates',original_input_reopens=0,age_calculations=0))
 print('PASS 2590 target reconstructions / 2902 sibling cross-checks; 0 original input reopens')
if __name__=='__main__':main()
