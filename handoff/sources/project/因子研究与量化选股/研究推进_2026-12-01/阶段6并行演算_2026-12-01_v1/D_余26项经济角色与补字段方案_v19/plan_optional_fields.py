"""Footer-only optional addedcolumns onalreadyknown108ordinals; no payloadread."""
import collections,hashlib,json,sys
from pathlib import Path
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=BASE.parent;PROD=RUN/'阶段5顺序数据验收/全局公共清洗有界扩展_v2/production'
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
statepath=PROD/'state.json';specpath=PROD/'spec.json';state=json.loads(statepath.read_text());spec=json.loads(specpath.read_text());assert state['status']=='COMPLETE';statepin=pin(statepath);specpin=pin(specpath);c=json.loads((BASE/'D_JKP流量比率算子_v10/batch_contract.json').read_text());refs=json.loads(Path(c['source_refs']['path']).read_text());assert len(refs)==108 and hashlib.sha256(Path(c['source_refs']['path']).read_bytes()).hexdigest()==c['source_refs']['sha256'];parts={str((PROD/p['facts']['path']).resolve()):p for p in state['committed_parts']};group=collections.defaultdict(list)
for r in refs:group[(r['typed_fact_path'],r['typed_RG'])].append(r['parquet_physical_ordinal'])
assert len(group)==97;cache={};types={};options=[];fieldmap={r['name']:r for r in spec['fields']}
for label,fields,purpose in [('DEBT_BALANCES_2',['debtc','debtnc'],'ConditionalCOWC/NNCOAbalancediagnostic; doesNOTsolveCOPNIprimarypriority'),('REVENUE_USD_FX_2',['revenueusd','fxusd'],'Optionalreportcurrency/USDDimensioncheckforfutureRevenuecohort; notautomaticFXconversionororiginalCohortadoption'),('UNION_4_IF_BOTH_ADOPTED',['debtc','debtnc','revenueusd','fxusd'],'Avoidrepeatpassonlyifrootchoosesbothpurposes')]:
 projections=[]
 for(path,rg),ordinals in sorted(group.items()):
  part=parts[str(Path(path).resolve())]
  for kind in ['facts','quality']:
   ref=part[kind];f=PROD/ref['path'];st=f.stat();assert(st.st_size,st.st_mtime_ns)==(ref['bytes'],ref['mtime_ns'])
   if str(f)not in cache:cache[str(f)]=pq.ParquetFile(f)
   pf=cache[str(f)];cols=['parquet_physical_ordinal']+fields if kind=='facts'else['parquet_physical_ordinal']+[n for field in fields for n in [field,'domain__'+field]];names=pf.schema_arrow.names;assert set(cols)<=set(names);meta=pf.metadata.row_group(rg)
   for field in fields:
    if kind=='facts':types[field]=str(pf.schema_arrow.field(field).type)
   projections.append({'kind':kind,'path':str(f),'part_id':part['part_id'],'accepted_ref':ref,'row_group':rg,'ordinals':sorted(ordinals),'physical_rows':meta.num_rows,'columns':cols,'compressed_projection_bytes':sum(meta.column(names.index(col)).total_compressed_size for col in cols),'uncompressed_projection_bytes':sum(meta.column(names.index(col)).total_uncompressed_size for col in cols)})
 summary={kind:{'files':len({r['path']for r in projections if r['kind']==kind}),'RGs':sum(r['kind']==kind for r in projections),'physical_rows':sum(r['physical_rows']for r in projections if r['kind']==kind),'compressed_projection_bytes':sum(r['compressed_projection_bytes']for r in projections if r['kind']==kind),'uncompressed_projection_bytes':sum(r['uncompressed_projection_bytes']for r in projections if r['kind']==kind)}for kind in ['facts','quality']};assert all(summary[k]['physical_rows']==696219 for k in summary);options.append({'option':label,'fields':fields,'purpose':purpose,'summary':summary,'projections':projections,'proposed_caps':{'actual_file_read_bytes':67108864,'RSS_bytes':1073741824,'Arrow_threads':2,'batch_rows':8192,'selected_rows':108,'physical_rows_perkind':696219,'new_originalsource_reads':0},'field_semantics':[{'field':f,'Arrow_type':types[f],'scale_power10':fieldmap[f]['scale_power10'],'unit':fieldmap[f]['normalized_unit'],'currency_basis':fieldmap[f]['currency_basis'],'period_role':'POINT_IN_TIME_BALANCE_NEVER_4Q_SUM'if f in ['debtc','debtnc']else'REPORTED_ANNUAL_OR_QUARTER_REVENUE_USD_NO_DUPLICATE_FX'if f=='revenueusd'else'REPORTED_FX_RATE_NOT_CUMULATIVE'}for f in fields]})
assert pin(statepath)==statepin and pin(specpath)==specpin
(P/'optional_projection_plan.json').write_text(json.dumps({'status':'PROPOSED_METADATA_ONLY_NO_EXTRACTION_AUTHORIZATION','source_refs':c['source_refs'],'state':statepin,'spec':specpin,'fixed108ordinals':sorted(r['parquet_physical_ordinal']for r in refs),'options':options,'body_reads':0,'large_parquet_hashes_recomputed':0,'no_original_cop_niq_or_eqpo_unblocked_by_thisplan':True,'guard_requirement':'actualapprovedrawpurpose+fieldsORapprovedperIDrole_deltaBEFOREcache/sourcehashandpayload; latestinvalid/NULL retained, nofill0','cohort_plan_note':'Theseoptionsonlyaddcolumnstoknown108rows; theyDONOTsupplywholecrosssectionor13annualhistoryforOSAPrank/RDAbility. Cohortroster/windowrequiresseparaterootcontractbeforebroadertypedprojection.'},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'FOOTER_PLAN_ONLY','groups':97,'options':[{k:v for k,v in o.items()if k in ['option','fields','summary']}for o in options]},ensure_ascii=False))
