"""Derive inspectable per-source dependency metadata from frozen ASTs. No evaluator."""
from pathlib import Path
import json,math
HERE=Path(__file__).resolve().parent
TEMPORAL={'correlation','covariance','stddev','sum','product','ts_rank','ts_argmax','ts_argmin','ts_min','ts_max','decay_linear','sma','min','max'}
def literal(node):return float(node['literal'])if node.get('kind')=='number'else None
def children(node):return [(k,v)for k,v in node.items()if isinstance(v,dict)]+[(str(i),v)for i,v in enumerate(node.get('args',[]))if isinstance(v,dict)]
def fieldset(n):
 out={n['name']}if n.get('kind')=='input'else set()
 for _,c in children(n):out|=fieldset(c)
 return out

def metadata(ast):
 nodes=[]
 def visit(n,path='root',oldest=0,newest=0):
  kind=n.get('kind');name=n.get('name');args=n.get('args',[])
  extra=0
  if kind=='call'and name in TEMPORAL|{'delay','delta'}and len(args)>1:
   d=literal(args[-1])
   if d is not None:extra=int(math.floor(d))-(0 if name in {'delay','delta'}else 1)
  rec={'node_id':path,'kind':kind,'operator':name if kind=='call'else n.get('op',kind),'leaf_fields':sorted(fieldset(n)),'evaluation_indices_relative_to_endpoint':[-oldest,-newest],'adds_historical_slots':extra,'pool':'COMPLETE_DYNAMIC_REFERENCE_POOL_AT_EACH_EVALUATION_INDEX'if name in {'rank','scale'}and kind=='call'else'NO_DIRECT_CS_POOL','clock':'logical_index.input_ready_at, additionally <= output.signal_available_at','null':'known mathematical/source undefined retained; unknown dependency HELD, never removed before rank','source_node':n if kind in{'input','number'}else None}
  nodes.append(rec)
  for key,c in children(n):
   # time-window operands are conservatively enumerated over all source slots.
   add=extra if kind=='call'and key.isdigit()and int(key)<len(args)-1 else 0
   exact_delay=add if kind=='call'and name=='delay' else 0
   visit(c,path+'/'+key,oldest+add,newest+exact_delay)
 visit(ast)
 return nodes

def main():
 specs=json.loads((HERE/'exact34_specs.json').read_text());rows=[]
 for s in specs:
  sid=s['source_id'];formula=s['exact_formula']
  if isinstance(formula,dict):
   ast=formula['expression_tree'];nodes=metadata(ast);fields=sorted(fieldset(ast));freq='daily'
   semantic={'rank':'CS average ordinal/N_valid exact known ties; full/valid denominators distinct','ts_rank':'same security fixed calendar window, average ties / window length; full-window required','stddev':'sample ddof1 for retained kernels; exact variance used only where monotone rank identity proven','correlation':'source zero variance -> NULL; stable centered/scaled kernel for finite complete domain; no nearzero cutoff','special':'018 exact radical rank;033 exact ratio;037 only V2 separate component masks;029 monotone log/L1 identity only in its frozen positive/nonzero domain','returns':'PROJECT_SPLIT_ADJUSTED_CLOSE_TO_CLOSE_RETURN_V1, same class adjacent logical sessions; no cash wealth or future labels'}
  else:
   freq='monthly';fields=['price_index']+(['monthly_volume','observation_count']if sid.endswith('MomVol')else[])
   nodes=[{'node_id':'short_momentum','field':'price_index','calendar_lags':list(range(1,7)),'formula':'RI[t-1]/RI[t-6]-1, all6 strict index points required','pool':'complete endpoint reference pool, BEFORE age filtering'}, {'node_id':'short_qcut','q':10 if sid.endswith('MomVol')else 5,'profile':'PANDAS_3_1_1_NUMPY_2_5_5_QCUT_LABELS_FALSE_DUPLICATES_DROP_v1','pool':'complete endpoint reference pool'}]
   if sid.endswith('MomVol'):nodes.extend([{'node_id':'meanvol','field':'monthly_volume','calendar_lags':list(range(6)),'minimum_known_valid':5,'unknown_input':'HELD instead of exclusion'},{'node_id':'volume_qcut','q':3,'pool':'complete endpoint reference pool independently of short marginal and age'},{'node_id':'observation_count_gate','input':'observed month lower/upper evidence','rule':'lower>=24 accepted; upper<24 known ruleNULL; otherwise HELD, not firstprice/IPO inference','pool':'does not change quantile reference population'}])
   else:nodes.extend([{'node_id':'long_momentum','field':'price_index','calendar_lags':list(range(13,38)),'formula':'RI[t-13]/RI[t-37]-1, all25 calendar points required'},{'node_id':'long_qcut','q':5,'pool':'independent valid marginal within same complete endpoint reference pool'}])
   semantic={'missing':'strict index project: no author-ret missing->zero substitution; known missing required point NULL; cache/unit/clock unknown HELD','monthly_volume':'six calendar month sums, >=5 known valid; zero volume is valid','wealth':'vendor adjusted index is not full shareholder wealth','count':'observed months evidence, not listing age or IPO date'}
  rows.append({'source_id':sid,'source_version':s['source_version'],'project_version':s['binding']['project_version'],'input_basis':s['binding']['input_basis'],'parameters':s['binding']['parameters'],'variant_key':s['binding']['variant_key'],'input_frequency':freq,'scoring_frequency':'explicit schedule on that input calendar; daily sampling does NOT aggregate/recompute monthly','fields':fields,'currency_basis':'USD_FIXED_SNAPSHOT, OHLC USD per snapshot split share; volume snapshot split shares; index vendor-adjusted index with fixed USD price basis','nodes':nodes,'semantics':semantic,'output_pool':'schedule.output_ids, independent from historical and endpoint rank pool; missing rank membership produces NULL rather than changing reference ranks','calculation_binding':s['binding']['kernel_reuse_refs'],'runtime_callable':('component.Monthly.value; source_qcut.source' if freq=='monthly' else 'component.Special.value -> frozen component018/rank018' if sid.endswith(':018') else 'component.Special.value -> frozen rank_core.calculate' if sid.endswith(':033') else 'component.Special.value -> V2 history_component/current_component separately' if sid.endswith(':037') else 'component.daily -> frozen Production.value('+sid.split(':')[-1]+',security_id,logical_index)'), 'DAG_metadata_only':True,'execution_scope':'ARTIFICIAL supplied in-memory only; no Stage5 REAL allowance or B registry modification'})
 (HERE/'dag34.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({'records':len(rows),'daily':sum(x['input_frequency']=='daily'for x in rows),'monthly':sum(x['input_frequency']=='monthly'for x in rows)}))
if __name__=='__main__':main()
