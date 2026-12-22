"""Atomic whitelist/checkpoint storage and single-table readers. No directory glob."""
from pathlib import Path
from datetime import datetime,timezone,date
from decimal import Decimal
from collections import OrderedDict,Counter
import json,os,uuid,hashlib,bisect
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
from kernel import clean_batch
from schema_config import VERSION,SNAPSHOT,digest

def read_json(p):return json.loads(Path(p).read_text())
def json_default(value):
    if isinstance(value,(datetime,date)):return value.isoformat()
    if isinstance(value,Decimal):return str(value)
    if isinstance(value,np.integer):return int(value)
    raise TypeError('unsupported JSON artifact type: '+type(value).__name__)

def atomic_json(p,obj):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True);tmp=p.with_name(p.name+'.tmp.'+uuid.uuid4().hex)
    with tmp.open('w') as f:json.dump(obj,f,ensure_ascii=False,indent=2,default=json_default);f.write('\n');f.flush();os.fsync(f.fileno())
    os.replace(tmp,p)
    fd=os.open(p.parent,os.O_RDONLY);os.fsync(fd);os.close(fd)
def canonical_hash(obj):return hashlib.sha256(json.dumps(obj,sort_keys=True,ensure_ascii=False).encode()).hexdigest()
def file_ref(p,root):return {'path':str(Path(p).relative_to(root)),'bytes':Path(p).stat().st_size,'sha256':digest(p)}
def checked_path(root,ref):
    root=Path(root).resolve();p=(root/ref['path']).resolve()
    if not p.is_relative_to(root):raise RuntimeError('part escaped root')
    if not p.is_file() or p.stat().st_size!=ref['bytes'] or digest(p)!=ref['sha256']:raise RuntimeError('committed file binding changed')
    return p
class SourceSession:
    def __init__(self,max_cached_row_groups=1):self.cache=OrderedDict();self.limit=max_cached_row_groups;self.bound={};self.read_counts=Counter()
    def bind(self,spec):
        path=spec['source_path'];p=Path(path);st=p.stat();signature=(st.st_size,st.st_mtime_ns)
        if path in self.bound:
            if self.bound[path]['stat']!=signature:raise RuntimeError('source changed during session')
            return self.bound[path]['footer']
        if st.st_size!=spec['source_bytes'] or st.st_mtime_ns!=spec['source_mtime_ns']:raise RuntimeError('source stat changed')
        if digest(p)!=spec['source_file_id']:raise RuntimeError('source digest mismatch')
        footer=pq.ParquetFile(p)
        if footer.metadata.num_rows!=spec['source_rows'] or footer.metadata.num_row_groups!=spec['source_row_groups']:raise RuntimeError('source footer changed')
        if footer.schema_arrow.names!=[f['name'] for f in spec['fields']]:raise RuntimeError('source schema changed')
        self.bound[path]={'stat':signature,'footer':footer};return footer
    def get(self,spec,rg):
        footer=self.bind(spec);key=(spec['source_path'],rg)
        if key in self.cache:self.cache.move_to_end(key);return self.cache[key]
        table=footer.read_row_group(rg);self.read_counts[key]+=1;self.cache[key]=table
        while len(self.cache)>self.limit:self.cache.popitem(last=False)
        return table

def family(table):
    if table in ('stocks','funds','daily','metrics','fundamentals','holdings','holdings_ticker','holdings_investor'):return {'family':'numeric_facts','subtype':table,'roles':['source_native_values'],'not_news_text':True}
    if table in ('actions','events','insiders','sp500'):return {'family':'structured_events','subtype':table,'roles':['event_context_and_numeric_components','membership_snapshot' if table=='sp500' else 'event'],'not_news_text':True}
    return {'family':'reference','subtype':table,'roles':['identity_time_unit_mapping' if table=='tickers' else 'documentation'],'not_news_text':True}

def initialize(root,specs):
    root=Path(root);root.mkdir(parents=True,exist_ok=True);conf=root/'config.json';h=canonical_hash(specs)
    if conf.exists():
        if canonical_hash(read_json(conf))!=h:raise RuntimeError('configuration changed; use new release')
        if (root/'catalog.json').exists():return
    atomic_json(conf,specs)
    catalog={'logical_common_schema':{'source_snapshot_id':'virtualutf8','source_table':'virtualutf8','source_file_id':'virtualSHA256','source_path':'virtualutf8','parquet_physical_ordinal':'int64physical','source_row_group':'int32physical','source_row_offset':'int64physical','csv_logical_ordinal':'virtualnullableint64ALLNULL','native_security_id':'nullableint64physical security-context-only','candidate_native_security_id':'nullableint64snapshotcandidateNOTexacthistory','native_key_state':'utf8physical','entity_kind':'utf8physical','row_issue_mask':'uint32physical+globalkeysidecar','field_issues':'committedsparsesidecarordinal/field/code','source_product_key':'lazilyresolvedrawkeystruct','source_lastupdated_date':'date32notpublication','published_at':'virtualtimestampUTCactualNULL','available_at':'virtualtimestampUTCactualNULL','assumed_available_at':'virtualtimestampUTCmodelNULLforG1','availability_model_id':'virtualnullableutf8','ingested_at':'virtualactualrunUTC','security_id':'derivednativeonlynevercandidate','cleaning_version':'virtualutf8','unit_version':'virtualutf8','purpose_eligibility':'virtualexplicitrestriction'},'version':VERSION,'config_sha256':h,'status':'PARTIAL','logical_layers':'numeric_facts / structured_events / reference;not two megatables;no news/sentiment feed','tables':{}}
    for t,s in specs.items():catalog['tables'][t]={'status':'NOT_BUILT','schema':s['fields'],'source_file_id':s['source_file_id'],'source_rows':s['source_rows'],'source_namespace':'frozen_input_parquet_physical_ordinal','csv_logical_ordinal':None,'classification':family(t),'state_path':'tables/'+t+'/state.json','published_at':None,'available_at':None,'assumed_available_at':None,'source_unit_scale':'per-field config;not blanketUSD/million'}
    atomic_json(root/'catalog.json',catalog)

def update_catalog(root,t,state):
    c=read_json(Path(root)/'catalog.json');c['tables'][t]['status']=state['status'];c['tables'][t]['committed_rows']=sum(p['rows'] for p in state['committed_parts']);c['tables'][t]['complete_generation']=state.get('completed_at');c['status']='COMPLETE' if all(v['status']=='COMPLETE' for v in c['tables'].values()) else 'PARTIAL';atomic_json(Path(root)/'catalog.json',c)
def get_spec(root,t):
    c=read_json(Path(root)/'catalog.json');specs=read_json(Path(root)/'config.json')
    if canonical_hash(specs)!=c['config_sha256']:raise RuntimeError('catalog/config mismatch')
    if t not in specs:raise KeyError('unknown source table')
    return specs[t]
def committed_parts(root,t,require_complete=True):
    root=Path(root);c=read_json(root/'catalog.json')
    if t not in c['tables']:raise KeyError(t)
    p=root/c['tables'][t]['state_path']
    if not p.exists():raise RuntimeError('requested table NOT_BUILT')
    state=read_json(p)
    if require_complete and (state['status']!='COMPLETE' or c['tables'][t]['status']!='COMPLETE'):raise RuntimeError('requested table not COMPLETE')
    spec=get_spec(root,t)
    if state['spec_hash']!=canonical_hash(spec):raise RuntimeError('table configuration changed')
    parts=[];rgs=[]
    for receipt in state['committed_parts']:
        parts.append(checked_path(root,receipt['facts']));checked_path(root,receipt['issues']);checked_path(root,receipt['qc']);rgs.extend(receipt['source_row_groups'])
    if len(rgs)!=len(set(rgs)):raise RuntimeError('source rowgroup committed twice')
    if require_complete:
        if sorted(rgs)!=list(range(spec['source_row_groups'])) or sum(r['rows'] for r in state['committed_parts'])!=spec['source_rows']:raise RuntimeError('source row coverage incomplete')
        checked_path(root,state['global_key_flags']);checked_path(root,state['global_key_qc'])
    return spec,state,parts

def resolve_raw(root,table,ordinals,fields=None,session=None):
    spec=get_spec(root,table);session=session or SourceSession();footer=session.bind(spec);fields=fields or [f['name'] for f in spec['fields']]
    if set(fields)-set(footer.schema_arrow.names):raise ValueError('unknown raw field')
    for i in ordinals:
        if isinstance(i,(bool,np.bool_)) or not isinstance(i,(int,np.integer)) or not 0<=int(i)<spec['source_rows']:raise ValueError('physical ordinal must be in-range exact integer')
    counts=[footer.metadata.row_group(i).num_rows for i in range(footer.metadata.num_row_groups)];ends=np.cumsum(counts);values=np.asarray(ordinals,dtype=np.int64);groups=np.searchsorted(ends,values,side='right');pieces=[]
    for rg in np.unique(groups):
        positions=np.flatnonzero(groups==rg);offsets=values[positions]-(ends[rg-1] if rg else 0);raw=session.get(spec,int(rg)).select(fields).take(pa.array(offsets,pa.int64()));pieces.append(raw.append_column('__request_position',pa.array(positions,pa.int64())))
    out=pa.concat_tables(pieces).sort_by('__request_position').drop(['__request_position']) if pieces else pa.table({f:pa.array([],pa.string()) for f in fields})
    return out.append_column('parquet_physical_ordinal',pa.array(ordinals,pa.int64())).replace_schema_metadata({b'status':b'RAW_SOURCE_ONLY_NOT_TABLE_COMPLETENESS',b'source_file_id':spec['source_file_id'].encode(),b'ordinal_namespace':b'frozen_parquet_physical_not_CSV'})

def global_key_qc(root,t,session):
    spec,state,paths=committed_parts(root,t,False);keys=spec['candidate_keys'];cols=keys+['parquet_physical_ordinal'];projection=pa.concat_tables([pq.read_table(p,columns=cols) for p in paths]);df=projection.to_pandas();ordinals=df.parquet_physical_ordinal.to_numpy()
    if len(ordinals)!=spec['source_rows'] or len(np.unique(ordinals))!=len(ordinals) or not np.array_equal(np.sort(ordinals),np.arange(spec['source_rows'])):raise RuntimeError('surrogate source coverage failure')
    flags=np.zeros(len(df),dtype=np.uint32);missing=df[keys].isna().any(axis=1).to_numpy();flags[missing]|=128;dup=df.duplicated(keys,keep=False).to_numpy();flags[dup]|=16;conflict_groups=collision_groups=exact_groups=0
    grouped=df.loc[dup].groupby(keys,dropna=False,sort=False)
    for _,g in grouped:
        raw=resolve_raw(root,t,g.parquet_physical_ordinal.astype(int).tolist(),session=session).drop(['parquet_physical_ordinal']).to_pylist();tuples={tuple(r.values()) for r in raw};rawkeys={tuple(r[k] for k in keys) for r in raw}
        if len(tuples)>1:flags[g.index]|=32;conflict_groups+=1
        else:exact_groups+=1
        if len(rawkeys)>1:flags[g.index]|=64;collision_groups+=1
    mask=flags!=0;out=pa.table({'parquet_physical_ordinal':pa.array(ordinals[mask],pa.int64()),'key_issue_mask':pa.array(flags[mask],pa.uint32())});dest=Path(root)/'tables'/t/'key_qc';dest.mkdir(parents=True,exist_ok=True);pq.write_table(out,dest/'flags.parquet')
    report={'source_rows':len(df),'surrogate_unique_and_full':True,'keys':keys,'duplicate_rows':int(dup.sum()),'conflicting_payload_groups':conflict_groups,'exact_duplicate_groups':exact_groups,'typed_key_collision_groups':collision_groups,'missing_key_rows':int(missing.sum()),'all_duplicate_and_conflict_members_marked':True,'scope':'all whitelist committed parts;no storagebucket assumptions;no row deletion'};atomic_json(dest/'report.json',report);return file_ref(dest/'flags.parquet',root),file_ref(dest/'report.json',root)

def write_part(root,t,spec,tables,exceptions,qcs,rgs):
    dest=Path(root)/'tables'/t/'attempts'/uuid.uuid4().hex;dest.mkdir(parents=True);facts=pa.concat_tables(tables);issue=pa.concat_tables(exceptions);pq.write_table(facts,dest/'facts.parquet',compression='zstd',row_group_size=131072);pq.write_table(issue,dest/'issues.parquet',compression='zstd');qc={}
    for q in qcs:
        for field,counts in q.items():
            acc=qc.setdefault(field,Counter());acc.update(counts)
    atomic_json(dest/'qc.json',{k:dict(v) for k,v in qc.items()})
    for p in [dest/'facts.parquet',dest/'issues.parquet']:
        with p.open('rb') as f:os.fsync(f.fileno())
    receipt={'part_id':dest.name,'rows':len(facts),'source_row_groups':rgs,'facts':file_ref(dest/'facts.parquet',root),'issues':file_ref(dest/'issues.parquet',root),'qc':file_ref(dest/'qc.json',root)};atomic_json(dest/'receipt.json',receipt);return receipt

def run_table(root,spec,session,*,native_lookup=None,groups_per_part=1,target_rows=262144,fault=None):
    root=Path(root);t=spec['table']
    if not spec['authorized']:raise RuntimeError('table not authorized in this batch')
    path=root/'tables'/t/'state.json';state=read_json(path) if path.exists() else {'table':t,'status':'BUILDING','spec_hash':canonical_hash(spec),'committed_parts':[],'started_at':datetime.now(timezone.utc).isoformat(),'ingested_at':datetime.now(timezone.utc).isoformat()}
    if state['spec_hash']!=canonical_hash(spec):raise RuntimeError('changed config cannot resume')
    if state['status']=='COMPLETE':
        committed_parts(root,t,False);checked_path(root,state['global_key_flags']);checked_path(root,state['global_key_qc']);update_catalog(root,t,state);committed_parts(root,t,True);return {'status':'REUSED_COMPLETE','new_source_rowgroup_reads':0}
    atomic_json(path,state);update_catalog(root,t,state);done={g for p in state['committed_parts'] for g in p['source_row_groups']};footer=session.bind(spec);offset=0;pending=[];issues=[];qcs=[];rgs=[]
    for rg in range(footer.metadata.num_row_groups):
        n=footer.metadata.row_group(rg).num_rows
        if rg in done:offset+=n;continue
        raw=session.get(spec,rg);facts,ex,qc=clean_batch(raw,spec['fields'],rg,offset,native_lookup,t);offset+=n;pending.append(facts);issues.append(ex);qcs.append(qc);rgs.append(rg)
        if len(rgs)>=groups_per_part or sum(len(x) for x in pending)>=target_rows or rg==footer.metadata.num_row_groups-1:
            receipt=write_part(root,t,spec,pending,issues,qcs,rgs)
            if fault=='before_commit':raise RuntimeError('injected failure before atomic receipt commit')
            state['committed_parts'].append(receipt);state['last_committed_source_row_groups']=sorted(g for p in state['committed_parts'] for g in p['source_row_groups']);atomic_json(path,state);update_catalog(root,t,state);pending=[];issues=[];qcs=[];rgs=[]
            if fault=='after_first_commit' and len(state['committed_parts'])==1:raise RuntimeError('injected failure after checkpoint')
    state['status']='VERIFYING';atomic_json(path,state);update_catalog(root,t,state)
    flags,report=global_key_qc(root,t,session);state['global_key_flags']=flags;state['global_key_qc']=report;state['status']='COMPLETE';state['completed_at']=datetime.now(timezone.utc).isoformat();atomic_json(path,state);update_catalog(root,t,state);return {'status':'COMPLETE','rows':sum(p['rows'] for p in state['committed_parts'])}

def read_facts(root,table,fields=None,*,filters=None,as_of=None,availability_policy='verified_only',include_raw=False,session=None):
    root=Path(root);spec,state,paths=committed_parts(root,table,True);common={'source_snapshot_id':spec['source_snapshot_id'],'source_table':table,'source_file_id':spec['source_file_id'],'source_path':spec['source_path'],'cleaning_version':spec['version'],'unit_version':spec['unit_version'],'revision_state':'snapshot','csv_ordinal_state':'NOT_RECONSTRUCTED','purpose_eligibility':spec['purpose']}
    virtual=set(common)|{'published_at','available_at','assumed_available_at','public_date','availability_model_id','csv_logical_ordinal','ingested_at','security_id','source_lastupdated_date','source_product_key'};schema=pq.read_schema(paths[0]);wanted=(schema.names+list(common)+['published_at','available_at','assumed_available_at','csv_logical_ordinal','security_id']) if fields is None else fields
    if not isinstance(wanted,(list,tuple)) or not wanted or len(set(wanted))!=len(wanted):raise ValueError('explicit nonempty unique fields required;empty projection never broadens to all')
    if set(wanted)-set(schema.names)-virtual:raise ValueError('unknown logical columns')
    if filters:
        if not isinstance(filters,list) or any(not isinstance(f,tuple) or len(f)!=3 or f[0] not in schema.names for f in filters):raise ValueError('filters must explicitly reference physical columns in this table;no joins/time guessing')
        for name,op,value in filters:
            if pa.types.is_decimal(schema.field(name).type) and any(isinstance(v,(float,np.floating)) for v in (value if isinstance(value,(list,tuple)) else [value])):raise ValueError('decimal predicate must use Decimal or exact integer,not binary float')
    needed=set(wanted)-virtual;needed|={'parquet_physical_ordinal','row_issue_mask','native_security_id'}
    if 'source_lastupdated_date' in wanted and 'lastupdated' in schema.names:needed.add('lastupdated')
    facts=pa.concat_tables([pq.read_table(p,columns=[n for n in schema.names if n in needed],filters=filters) for p in paths]);n=len(facts)
    keyflags=pq.read_table(checked_path(root,state['global_key_flags']));idx=pc.index_in(facts['parquet_physical_ordinal'],value_set=keyflags['parquet_physical_ordinal']);km=pc.fill_null(pc.take(keyflags['key_issue_mask'],idx),0);facts=facts.set_column(facts.schema.get_field_index('row_issue_mask'),'row_issue_mask',pc.bit_wise_or(facts['row_issue_mask'],km))
    for name in wanted:
        if name in facts.column_names:continue
        if name in common:arr=pa.array([common[name]]*n)
        elif name in ('published_at','available_at','assumed_available_at'):arr=pa.nulls(n,pa.timestamp('us','UTC'))
        elif name=='public_date':arr=pa.nulls(n,pa.date32())
        elif name=='csv_logical_ordinal':arr=pa.nulls(n,pa.int64())
        elif name=='ingested_at':arr=pa.array([datetime.fromisoformat(state['ingested_at'])]*n,type=pa.timestamp('us','UTC'))
        elif name=='security_id':arr=pc.binary_join_element_wise(pa.scalar('SHARADAR:'),pc.cast(facts['native_security_id'],pa.string()),pa.scalar(''))
        elif name=='source_lastupdated_date':arr=facts['lastupdated'] if 'lastupdated' in facts.column_names else pa.nulls(n,pa.date32())
        elif name=='source_product_key':
            raw=resolve_raw(root,table,facts['parquet_physical_ordinal'].to_pylist(),spec['candidate_keys'],session);arr=pa.StructArray.from_arrays([raw[k].combine_chunks() for k in spec['candidate_keys']],spec['candidate_keys'])
        else:arr=pa.nulls(n,pa.string())
        facts=facts.append_column(name,arr)
    status='COMPLETE_REFERENCE_FACTS_NOT_HISTORICAL_AVAILABILITY'
    if as_of is not None:
        instant=pd.Timestamp(as_of)
        if pd.isna(instant) or instant.tzinfo is None:raise ValueError('as_of must be timezone aware')
        if availability_policy!='verified_only':raise ValueError('no approved availability model configured forG1;unknown timestamp cannot substitute')
        facts=facts.slice(0,0);status='NO_VERIFIED_AVAILABILITY_G1_ACTUAL_TIME_NULL'
    if include_raw:
        raw=resolve_raw(root,table,facts['parquet_physical_ordinal'].to_pylist(),session=session)
        for f in spec['fields']:facts=facts.append_column('raw__'+f['name'],raw[f['name']])
    return facts.select(wanted+([f'raw__{f["name"]}' for f in spec['fields']] if include_raw else [])).replace_schema_metadata({b'query_status':status.encode(),b'query_plan':json.dumps({'single_table':table,'committed_paths':len(paths),'projected_fields':sorted(needed),'filters':str(filters),'full_library_join':False}).encode()})
