"""Input metadata/selection boundaries and <=8MiB accepted D22 sample oracle."""
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal as D
import json,pickle,gzip,hashlib,sys,importlib.util,os,resource
import pandas as pd,pyarrow as pa,pyarrow.parquet as pq
Q=Path(__file__).resolve().parent;P=Q.parent;D43=P/'D_REAL历史均秩研发恢复_v43';m=json.loads((D43/'delivery_manifest.json').read_text());pins={e['path']:e for e in m['files']}
s=importlib.util.spec_from_file_location('A48_public_loader_post',D43/'input_loader.py');lm=importlib.util.module_from_spec(s);sys.modules[s.name]=lm;s.loader.exec_module(lm);lm.old.load_index_module();b=(Q/'trusted_input_checkpoint.pkl.gz').read_bytes();assert hashlib.sha256(b).hexdigest()=='b922a6ef7d28dcd68ba70f17dd72cca2e24ecc15087268eb42b430283d5b395c';st=pickle.loads(gzip.decompress(b));idx=st['index'];checks=Counter();ledger=[dict(path=str(Q/'trusted_input_checkpoint.pkl.gz'),bytes=len(b),kind='OWNED_PREPARED')]
# All pool/clock/conditions from the actual normalized input, never from computed ranks.
for k,snap in st['snapshots'].items():
 pool=snap['pool'];label=int(snap['period_id']);acc=st['pool_accounting'][label];assert len(pool['members'])==len(set(pool['members']))==acc['eligible'];assert acc['all_reference_keys']==21052;assert pool['complete']is True;assert pd.Timestamp(pool['known_at'])<=pd.Timestamp(snap['asof_at']);assert pd.Timestamp(snap['model_at'])<=pd.Timestamp(snap['asof_at'])
 for sid in pool['members']:
  c=st['qualification_conditions'][label][sid];assert c['eligible']is True and c['unknown']is False
 checks['full_reference_pool_metadata']+=1
# Source versions/types/units and flags are crosschecked against observed rows, not presumed from filenames.
featurepath=next(k for k in pins if k.endswith('/features_REAL.json'));key=hashlib.sha256(featurepath.encode()).hexdigest()+'.json';observed_bytes=(Q/'owned_outputs'/key).read_bytes();assert hashlib.sha256(observed_bytes).hexdigest()==pins[featurepath]['sha256'];ledger.append(dict(path=str(Q/'owned_outputs'/key),bytes=len(observed_bytes),kind='OWNED_CURRENT_OUTPUT'));observed=json.loads(observed_bytes)
expected={'OSAP:2026.10:MeanRankRevGrowth':('SHARADAR_NASDAQ_ARY_USD_REVENUE_GROWTH_ORDINAL_6M_V21','weightedordinalrank'),'OSAP:2026.10:RDAbility':('SHARADAR_NASDAQ_ARY_USD_SALES_RD_INTENSITY_OLS8_6M_V21','log-sales-growth perlogRDintensity slope')}
for r in observed:
 assert(r['project_definition_version'],r['unit_basis'])==expected[r['source_id']];assert r['original_definition_version']=='9f053398c4995651d822e90d81526d0644c6f3e5';assert r['security_id'].startswith('SHARADAR:')and str(int(r['security_id'][9:]))==r['security_id'][9:];assert r['value_kind']=='decimal80_text'and(r['raw_value']is None or type(r['raw_value'])is str);assert r['actual_available_at']is None and r['actual_published_at']is None;checks['version_unit_native_kind']+=1
sample=[];w=json.loads((Q/'rank_real_unknown_witnesses.json').read_text())
for z in w:
 witness=z['witness'];assert witness['reason']=='UNKNOWN_USD_REVENUE';bad=[c for tag in ['now','lag']for c in witness[tag]if c['status']not in ['valid_native_fact','missing_source']];assert bad;assert all(c['status']!='missing_source'for c in bad)
 for c in witness['now']+witness['lag']:sample.append(dict(purpose='RANK_UNKNOWN_WITNESS',period=z['period'],cell=c))
 checks['five_real_unknown_witnesses']+=1
answers=json.loads((Q/'RD_Decimal110_OLS_answers.json').read_text());chosen=[]
for a in answers:
 if a['sid']not in chosen:chosen.append(a['sid'])
 if len(chosen)==3:break
for sid in chosen:
 for c in idx.data[sid]:
  sample.append(dict(purpose='FINITE_RD_RAW_HISTORY_SAMPLE',security_id=sid,cell=c))
partids={int(x['cell']['source_ref']['cache_source_part_index'])for x in sample};plan=json.loads((D43/'recovery_read_plan.json').read_text());chosenrefs=[e for e in plan['readset']if e['kind']in ['facts','quality']and int(Path(e['path']).stem)in partids];total=sum(e['bytes']for e in chosenrefs);assert total<=8388608
scope=dict(status='EXACT_D22_SAMPLE_BEFORE_READ',sample_cells=len(sample),part_ids=sorted(partids),refs=chosenrefs,bytes=total,cap=8388608,columns='existing accepted D22 narrow threefield facts+quality, no original sources',prepared_checkpoint_read_total_planned=7357251*4)
(Q/'exact_D22_sample_plan.json').write_text(json.dumps(scope,ensure_ascii=False,indent=2)+'\n');print('D22_SAMPLE_PLAN',len(chosenrefs),'files',total,'bytes',flush=True)
facts={};quality={}
for e in chosenrefs:
 p=Path(e['path']);s=p.stat();assert(s.st_size,s.st_mtime_ns)==(e['bytes'],e['mtime_ns']);buf=p.read_bytes();assert len(buf)==e['bytes']and hashlib.sha256(buf).hexdigest()==e['sha256'];ledger.append(dict(path=str(p),bytes=len(buf),kind='D22_SAMPLE',opens=1));dest=facts if e['kind']=='facts'else quality
 for r in pq.read_table(pa.BufferReader(buf),use_threads=False).to_pylist():dest[r['parquet_physical_ordinal']]=r
for x in sample:
 c=x['cell'];o=c['source_ref']['parquet_physical_ordinal'];f=c['field'];raw=facts[o];qual=quality[o];v=None if c['source_value']is None else D(c['source_value']);assert raw[f]==v;assert qual[f]==c['quality_enum']and qual['domain__'+f]==c['quality_domain'];assert raw['resolved_security_id']==c['security_id'];assert c['value_currency_basis']==('USD'if f=='revenueusd'else'NATIVE_REPORTING_CURRENCY');assert c['dimension']=='ARY';checks['raw_numeric_quality_identity_cells']+=1
# Notice scopes are unknown, not proved misstatement or permanent all-field invalidity.
scope_counts={k:dict(idx.notices[k].value_counts(dropna=False))for k in ['affected_periods','affected_concepts','use_rule']};assert any('UNKNOWN'in str(k)for k in scope_counts['affected_concepts'])
result=dict(status='PASS_SCOPE_AND_ACCEPTED_CACHE_SAMPLE',PID=os.getpid(),checks=dict(checks),chosen_finite_RD_native_ids=chosen,sample_cells=len(sample),D22_sample_read_bytes=total,prepared_copy_read_bytes=len(b),owned_current_output_read_bytes=len(observed_bytes),source_original_fundamentals_or_quotes_reads=0,notice_scope_counts=scope_counts,notice_meaning='unresolved fieldscope; no assertion revenue/rnd wrong, no automatic sourceNULL or VALID rewrite',RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,ledger=ledger)
(Q/'scope_sample_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k not in ['ledger','notice_scope_counts']},default=str),flush=True)
