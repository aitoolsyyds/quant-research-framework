"""Artificial end-to-end calls plus separately written literal scalar answers."""
from pathlib import Path
import json,sys,os,time,resource,math,argparse
from fractions import Fraction as F
from decimal import Decimal,localcontext
from copy import deepcopy
from artificial_fixtures import fixture,row
from component import calculate,request,SPECS,QCUT
HERE=Path(__file__).resolve().parent
checks=[]
def check(label,condition):
 if not condition:raise AssertionError(label)
 checks.append(label)
def reject(label,fn):
 try:fn()
 except(ValueError,KeyError):check(label,True);return
 raise AssertionError('NOT_REJECTED:'+label)
def run(sid,dto):return calculate(request('FORMULAIC101:'+sid if len(sid)==3 else'OSAP:2026.10:'+sid),dto)
def values(out):return[(r['security_id'],r['period_id'],r['raw'],r['status'])for r in out['rows']]
def pairrank(vals):
 valid=[x for x in vals.values()if x is not None];n=len(valid)
 return {p:None if x is None else F(2*sum(y<x for y in valid)+sum(y==x for y in valid)+1,2*n)for p,x in vals.items()}
def exactcorr(x,y):
 n=len(x);a=sum(x)/n;b=sum(y)/n;xx=sum((v-a)**2 for v in x);yy=sum((v-b)**2 for v in y);xy=sum((v-a)*(w-b)for v,w in zip(x,y))
 if xx*yy==0:return None
 with localcontext()as c:
  c.prec=80
  dec=lambda f:Decimal(f.numerator)/Decimal(f.denominator)
  return float(dec(xy)/(dec(xx)*dec(yy)).sqrt())
def main():
 parser=argparse.ArgumentParser();parser.add_argument('--output-dir',required=True);args=parser.parse_args()
 target=Path(args.output_dir).resolve();target.mkdir(parents=True,exist_ok=False)
 started=time.time();d=fixture();m=fixture('monthly',20,40);outputs={}
 for sid in SPECS:
  z=calculate(request(sid),d if sid.startswith('FORMULAIC')else m);outputs[sid]=z
  check('all_rows_preserved:'+sid,len(z['rows'])==(24 if sid.startswith('FORMULAIC')else 40))
  check('no_score_or_real:'+sid,all(r['origin']=='ARTIFICIAL'and r['score']is None for r in z['rows']))
 check('all34_ids',len(outputs)==34)
 # Literal 033 exact input ratios and independent pairwise rank counts.
 for q in d['schedules']:
  t=q['asof_index'];ps=d['pools'][t]['members'];a={p:F.from_float(row(d,p,t)['fields']['open']['value'])/F.from_float(row(d,p,t)['fields']['close']['value'])-1 for p in ps};expected=pairrank(a)
  for r in outputs['FORMULAIC101:033']['rows']:
   if r['period_id']==q['period_id']:check('033_pairwise:'+r['security_id']+str(t),r['raw']==(float(expected[r['security_id']])if r['security_id']in ps else None))
 # 010: literal condition on four consecutive close changes, independent ranks.
 for q in d['schedules']:
  t=q['asof_index'];a={}
  for p in d['pools'][t]['members']:
   xs=[F.from_float(row(d,p,k)['fields']['close']['value'])for k in range(t-4,t+1)];ds=[b-a for a,b in zip(xs,xs[1:])];a[p]=ds[-1]if all(x>0 for x in ds)or all(x<0 for x in ds)else-ds[-1]
  expected=pairrank(a)
  for r in outputs['FORMULAIC101:010']['rows']:
   if r['period_id']==q['period_id']:check('010_literal:'+r['security_id']+str(t),r['raw']==(float(expected[r['security_id']])if r['security_id']in expected else None))
 # 006 direct Fraction centered cross moments -> independent Decimal square root.
 for r in outputs['FORMULAIC101:006']['rows']:
  t=next(q['asof_index']for q in d['schedules']if q['period_id']==r['period_id']);p=r['security_id'];x=[F.from_float(row(d,p,k)['fields']['open']['value'])for k in range(t-9,t+1)];y=[F.from_float(row(d,p,k)['fields']['volume']['value'])for k in range(t-9,t+1)];exp=-exactcorr(x,y)
  check('006_fraction_decimal:'+p+str(t),abs(r['raw']-exp)<=2e-15)
 # Specific literal 033 tied [1,1,3,4] ratios => [3/8,3/8,3/4,1].
 a=fixture(nids=4,nperiods=12);t=11
 for p,o in zip(a['ids'],[2.,2.,4.,5.]):row(a,p,t)['fields']['open']['value']=o;row(a,p,t)['fields']['close']['value']=1.
 a['schedules']=a['schedules'][-1:];check('033_literal_ties_3_8_3_8_3_4_1',[r['raw']for r in run('033',a)['rows']]==[.375,.375,.75,1.])
 # Nonconstant outputs, no three-ID completeness claim.
 check('daily_nonconstant_033',len({r['raw']for r in outputs['FORMULAIC101:033']['rows']if r['raw']is not None})>2)
 check('monthly_nonconstant',len({r['raw']for r in outputs['OSAP:2026.10:MomVol']['rows']if r['raw']is not None})>1)
 # Monthly qcut literals on 1..20, explicit independently assigned right-closed bins.
 for bins in[3,5,10]:
  codes=QCUT.source(list(range(1,21)),bins)[0];expected=[min(bins,math.ceil((i-1)*bins/19))if i>1 else 1 for i in range(1,21)]
  check('qcut_literal_1_to_20_q'+str(bins),codes==expected)

 # Monthly literal order is deliberately monotone: short increases with ID,
 # long decreases, volume increases. Twenty securities make q5 groups of four.
 for r in outputs['OSAP:2026.10:MomRev']['rows']:
  i=m['ids'].index(r['security_id']);exp=0. if i<4 else 1. if i>=16 else None
  check('MomRev_literal_20_order:'+str(i)+r['period_id'],r['raw']==exp)
 for r in outputs['OSAP:2026.10:MomVol']['rows']:
  i=m['ids'].index(r['security_id']);exp=float(i//2+1)if i>=13 else None
  check('MomVol_literal_20_order:'+str(i)+r['period_id'],r['raw']==exp)
 # 037 first component exact signed rho^2 and second O-C, independent rank counts.
 for q in d['schedules']:
  t=q['asof_index'];first={};second={}
  for p in d['pools'][t]['members']:
   oo=[F.from_float(row(d,p,k)['fields']['open']['value'])for k in range(t-200,t)]
   cc=[F.from_float(row(d,p,k)['fields']['close']['value'])for k in range(t-200,t+1)]
   x=[a-b for a,b in zip(oo,cc[:-1])];y=cc[1:];sx=sum(x);sy=sum(y);xy=200*sum(a*b for a,b in zip(x,y))-sx*sy;xx=200*sum(a*a for a in x)-sx*sx;yy=200*sum(b*b for b in y)-sy*sy
   first[p]=None if xx*yy==0 else (1 if xy>0 else -1 if xy<0 else 0)*xy*xy/(xx*yy)
   second[p]=F.from_float(row(d,p,t)['fields']['open']['value'])-cc[-1]
  first_ranks,second_ranks=pairrank(first),pairrank(second)
  for r in outputs['FORMULAIC101:037']['rows']:
   if r['period_id']==q['period_id']:
    p=r['security_id'];exp=None if first_ranks.get(p)is None or second_ranks.get(p)is None else first_ranks[p]+second_ranks[p]
    check('037_fraction_literal:'+p+str(t),r['raw']==(None if exp is None else float(exp)))
 # Stateful metadata rejects, no real data sources or B worker invoked.
 bad=deepcopy(d);bad['origin']='REAL';reject('REAL_refused',lambda:run('033',bad))
 bad=deepcopy(d);bad['rows'].append(deepcopy(bad['rows'][0]));reject('duplicate_grid',lambda:run('033',bad))
 bad=deepcopy(d);bad['future_return']=[1.];reject('future_label_column',lambda:run('033',bad))
 bad=request('FORMULAIC101:033');bad['project_version']='wrong';reject('wrong_version',lambda:calculate(bad,d))
 bad=request('FORMULAIC101:033');bad['variant_key']='prefix';reject('wrong_variant',lambda:calculate(bad,d))
 reject('daily_not_monthly_recompute',lambda:run('MomRev',d))
 bad=deepcopy(d);bad['schedules'][0]['signal_available_at']=bad['calendar'][0]['close_at'];reject('early_signal',lambda:run('033',bad))
 bad=deepcopy(d);bad['ids'][0]='ARTIFICIAL:S٢';reject('unicode_id',lambda:run('033',bad))
 # Unknown volume must affect volume consumers only, not 033/010.
 bad=deepcopy(d);p=d['ids'][0];t=259;row(bad,p,t)['fields']['volume']['unit']='UNKNOWN'
 check('irrelevant_unknown_volume_033',values(run('033',bad))==values(outputs['FORMULAIC101:033']))
 check('unknown_volume_holds_016_whole_node',all(r['status']=='HELD'for r in run('016',bad)['rows']if r['period_id']==d['calendar'][t]['period_id']))
 # Incomplete historical rank reference holds node; time-only 006 remains usable.
 bad=deepcopy(d);bad['pools'][257]['members']=bad['pools'][257]['members'][1:]
 check('missing_historical_pool_003',all(r['status']=='HELD'for r in run('003',bad)['rows']))
 check('no_global_pool_AND_006',values(run('006',bad))==values(outputs['FORMULAIC101:006']))
 bad=deepcopy(d);bad['pools'][259]['members'].append(bad['pools'][259]['members'][0]);reject('duplicate_pool',lambda:run('033',bad))
 bad=deepcopy(d);bad['pools'][259]['known_at']='2099-01-01T00:00:00Z';check('future_pool_clock_held',all(r['status']=='HELD'for r in run('033',bad)['rows']if r['period_id']==d['calendar'][259]['period_id']))
 bad=deepcopy(d);row(bad,p,259)['fields']['open']['available_at']='2099-01-01T00:00:00Z';check('future_cell_holds_rank',all(r['status']=='HELD'for r in run('033',bad)['rows']if r['period_id']==d['calendar'][259]['period_id']))
 # Known null is excluded from valid denominator, unknown is not silently discarded.
 bad=deepcopy(d);c=row(bad,p,259)['fields']['open'];c['state']='SOURCE_NULL';c['value']=None
 z=run('033',bad);node=z['diagnostics'][-1]['nodes'][0];check('source_null_full_valid_denominators',node['full_denominator']==len(d['pools'][259]['members']) and node['valid_denominator']==len(d['pools'][259]['members'])-1 and not any(r['status']=='HELD'for r in z['rows']))
 c['state']='CACHE_GAP';check('unknown_not_before_rank_drop',all(r['status']=='HELD'for r in run('033',bad)['rows']if r['period_id']==d['calendar'][259]['period_id']))
 # 037: current O null affects only second component rank, first remains 12 valid.
 bad=deepcopy(d);c=row(bad,p,259)['fields']['open'];c['state']='SOURCE_NULL';c['value']=None
 z=run('037',bad);nodes=z['diagnostics'][-1]['nodes'];check('037_first_no_current_open',next(x for x in nodes if x['node']=='037_first_history_only')['valid_denominator']==len(d['pools'][259]['members']));check('037_second_current_open_null',next(x for x in nodes if x['node']=='037_second_current_only')['valid_denominator']==len(d['pools'][259]['members'])-1)
 # Supplied output pool is independent of same-date rank reference.
 bad=deepcopy(a);bad['schedules'][0]['output_ids']=a['ids'][:2];check('output_pool_does_not_change_rank',[r['raw']for r in run('033',bad)['rows']]==[.375,.375])
 # Permutation invariance, chunking schedules does not replace history/calendar.
 bad=deepcopy(d);bad['ids'].reverse();bad['rows'].reverse()
 for pool in bad['pools']:pool['members'].reverse();pool['expected_members'].reverse()
 check('permutation_033',values(run('033',bad))==values(outputs['FORMULAIC101:033']))
 both=run('029',d);split=[]
 for q in d['schedules']:
  split+=calculate(request('FORMULAIC101:029'),d,[q['period_id']])['rows']
 check('schedule_chunk_invariance_029',values({'rows':split})==values(both))
 # Count unknown held locally, full qcut still includes this security.
 bad=deepcopy(m);r=row(bad,m['ids'][0],39);r['observation_count']['lower']=0;r['observation_count']['upper']=None
 z=run('MomVol',bad);check('unknown_age_local',sum(r['status']=='HELD'for r in z['rows'])==1);check('unknown_age_qcut_fullpool',all(n['full_denominator']==20 for n in z['diagnostics'][-1]['nodes']))
 bad=deepcopy(m);bad['calendar'][4]['period_id']='200013';reject('illegal_month',lambda:run('MomRev',bad))
 bad=deepcopy(m);row(bad,m['ids'][0],39)['observation_count']['lower']=True;reject('bool_count_not_integer',lambda:run('MomVol',bad))
 result={'status':'PASS_ARTIFICIAL_ONLY','checks':checks,'check_count':len(checks),'source_count':34,'output_rows':sum(len(v['rows'])for v in outputs.values()),'real_payload_reads':0,'source_reads':0,'pid':os.getpid(),'elapsed_seconds':time.time()-started,'peak_rss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'limits':{'rss_bytes':512*1024**2,'grid_rows_per_context':4096},'not_proved':['REAL integration','Stage5 real use permission','all arbitrary inputs','all formula independent scalar answers','full historical family correctness','effectiveness']}
 check('RSS_under512MiB',result['peak_rss_bytes']<=512*1024**2)
 result['check_count']=len(checks)
 (target/'artificial_outputs.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2)+'\n');(target/'test_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='checks'},ensure_ascii=False),flush=True)
if __name__=='__main__':main()
