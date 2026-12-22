"""Independent raw-fact truth table; never calls adapted classifier for answers."""
from datetime import datetime
from collections import Counter
import gzip,json
from adapter import H,NATIVE,doc,checked,save,pin,setup
from build import metadata

def interval(rows,day,endfield,inclusive):
 candidates=[(i,r)for i,r in enumerate(rows)if r['start_date']<=day]
 if not candidates:return None
 r=max(candidates,key=lambda z:(z[1]['start_date'],z[0]))[1];end=r[endfield]
 return None if end and(day>end if inclusive else day>=end)else r

def oracle(r,ctx,day,evidence):
 sym=r['ticker'];n=int(r['permaticker']);life=ctx.life[sym];starts=[d for k in ['listed_dates','initiated_dates']for d in life[k].split(';')if d];ends=[d for d in life['last_trade_exit_dates'].split(';')if d];sep=[d for d in life['common_unit_separation_dates'].split(';')if d]
 assert starts and len(ends)<=1
 venue=interval(ctx.exchanges[sym],day,'end_date_inclusive',True);sic=interval(ctx.sics[sym],day,'end_date_exclusive',False)
 try:code=str(int(float(sic['sic_code'])))if sic else''
 except(ValueError,TypeError):code=''
 direct=bool(evidence and n==119247 and sym=='CHNR'and r.get('_source_line')==3862 and evidence['start']<=day<=evidence['end'])
 if day<min(starts):why='BEFORE_SOURCE_LISTED_OR_INITIATED_ANCHOR'
 elif ends and day>ends[0]:why='AFTER_SOURCE_LAST_TRADE_EXIT'
 elif sym in ctx.venue_bad:why='UNKNOWN_EXCHANGE_CHAIN_CONFLICT'
 elif venue is None:why='UNKNOWN_LEFT_CENSORED_VENUE'
 elif venue['exchange']!='NASDAQ':why='NOT_NASDAQ_AT_MONTH_END'
 elif 'Preferred'in r['category']or'Common Stock'not in r['category']:why='EXCLUDED_NONCOMMON_CATEGORY'
 elif r['category'].startswith('ADR')and not direct:why='UNKNOWN_FOREIGN_CERTIFICATE_TYPE'
 elif n in ctx.unit_perms:why='EXCLUDED_EXPLICIT_UNIT_SECURITY'
 elif sep and day<min(sep):why='UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION'
 elif sym in ctx.sic_bad or not code:why='UNKNOWN_HISTORICAL_SIC_REIT_SCREEN'
 elif code=='6798':why='EXCLUDED_HISTORICAL_SIC6798_REIT_PROXY'
 elif r['isdelisted']=='Y'and not ends and day>r['lastpricedate']:why='UNKNOWN_UNDATED_EXIT_AFTER_PRICE_COVERAGE'
 else:why='ELIGIBLE_VENDOR_RECONSTRUCTION'
 return (1 if why=='ELIGIBLE_VENDOR_RECONSTRUCTION'else 2 if why.startswith('UNKNOWN_')else 0),why

def run():
 ready=doc(H/'DIFFERENCE_READY.json');_,_,_,nodes=metadata();ctx=setup(nodes);raw,=[r for r in ctx['original'].master if int(r['permaticker'])==NATIVE];counts=Counter();seen=set();refs={}
 for role,ref in [('nodes',ready['nodes']),('daily',ready['daily'])]:
  with gzip.open(checked(ref),'rt')as f:
   for line,s in enumerate(f,1):
    v=json.loads(s);node=v['node'];key=role,node['key'];assert key not in seen;seen.add(key)
    for provider in ctx['providers']:assert provider._validate_plan_node(node)==node and dict(provider._nodes[node['key']])==node
    for r in [v['source_raster']]+([v['source_index_pin']]if role=='daily'else[v['source_axis']]):
     if r['path']not in refs:checked(r);refs[r['path']]=r
     else:assert refs[r['path']]==r
    # Expected state derives independently from all raw rules, not production
    # state or its old foreign-type branch result.
    expected,reason=oracle(raw,ctx['original'],node['date_key'],ctx['evidence']);old,oldreason=oracle(raw,ctx['original'],node['date_key'],None)
    assert(expected,reason)==(v['new_state'],v['new']['eligibility_reason'])and(old,oldreason)==(v['old_state'],v['old']['eligibility_reason'])
    original=json.loads(ctx['original'].query_at(node['date_key'],security_ids=['SHARADAR:119247']).to_json(orient='records'))[0];assert original==v['old']
    changed={'eligible','eligibility_unknown','eligibility_reason','paired_subset_eligible'};assert all(v['old'][k]==v['new'][k]for k in v['old'].keys()-changed)
    assert v['new']['category_snapshot']=='ADR Common Stock'and v['new']['strict_known_at_proven']is False
    known=node['known_at_model'];assert known is not None and datetime.fromisoformat(known)<=datetime.fromisoformat(node['asof_at']);assert v['clock_reason']is None and v['roster_consumable']
    assert v['type_evidence']==ctx['evidence']and v['new_state']==1 and v['old_state']==2
    counts[role]+=1
 assert counts=={'nodes':456,'daily':4024}
 save(H/'INDEPENDENT_CHECK.json',dict(status='PASS_RAW_FACT_INDEPENDENT_TYPE_TRUTH_TABLE_ALL4480_NODE_RECORDS',counts=dict(counts),candidate=pin(H/'DIFFERENCE_READY.json'),original_source_category_preserved=True,nonaffected_source_columns_exact=True,full_structure_state_only=True,factor_arithmetic_cases=0,usable_factor_definitions=0,pointers_switched=False,qualification_deployed=False,formal_credit=0))
 print('PASS independent raw truth table4480 source-state/clock records;no factor calculation')
if __name__=='__main__':run()
