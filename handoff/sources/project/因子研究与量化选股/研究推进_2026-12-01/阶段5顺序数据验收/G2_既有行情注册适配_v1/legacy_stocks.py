"""Domain-only bounded projection over accepted legacy stocks; no catalog writes."""
import hashlib,importlib.util,json,re
from datetime import date,datetime,timezone
from pathlib import Path
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

DEFAULT=Path(__file__).with_name('source_descriptor.json')
RAW=['ticker','date','open','high','low','close','volume','closeadj','closeunadj','lastupdated','field_issue_mask','zero_volume','bar_close_at']
COMMON=['source_snapshot_id','source_table','source_file_id','source_path','parquet_physical_ordinal','source_row_group','source_row_offset','csv_logical_ordinal','native_security_id','candidate_native_security_id','native_key_state','entity_kind','row_issue_mask','source_product_key','source_lastupdated_date','published_at','available_at','assumed_available_at','availability_model_id','ingested_at','security_id','cleaning_version','unit_version','purpose_eligibility','legacy_permaticker','identity_resolution','ordinary_observation_ready','quarantine_reason']

def exact_native(value):
    if type(value) is int and value>0:return value
    if type(value) is str and re.fullmatch(r'(?:SHARADAR:)?[1-9][0-9]*',value):return int(value.removeprefix('SHARADAR:'))
    raise ValueError('native key requires positive ASCII integer or SHARADAR:<integer>')

def day(value):
    if type(value) is date:return value
    if type(value) is str and re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}',value):return date.fromisoformat(value)
    raise ValueError('date requires date or canonical ASCII YYYY-MM-DD')

class LegacyStocks:
    def __init__(self,descriptor=DEFAULT):
        self.descriptor=Path(descriptor);self.spec=json.loads(self.descriptor.read_text());s=self.spec
        if s['facts_rows']!=s['source']['source_rows'] or len(s['parts'])!=65:raise ValueError('incomplete descriptor')
        for key in ['B_store_manifest','B_bottom_reader','B_overlay_manifest','B_overlay','B_preunit','B_mapping','G2_coverage_receipt','G2_coverage_manifest']:
            b=s['bindings'][key]
            if hashlib.sha256(Path(b['path']).read_bytes()).hexdigest()!=b['sha256']:raise ValueError('changed binding '+key)
        path=Path(s['source']['source_path']);st=path.stat()
        if (st.st_size,st.st_mtime_ns)!=(s['source']['source_bytes'],s['source']['source_mtime_ns']):raise ValueError('source stat changed')
        # Reuse B's complete-store gate and units, not its full-history pandas concat.
        module=importlib.util.spec_from_file_location('g2_accepted_B_daily',s['bindings']['B_bottom_reader']['path']);b=importlib.util.module_from_spec(module);module.loader.exec_module(b)
        self.base=b.load_manifest(Path(s['parts'][0]['path']).parent)
        self.overlay={};self.candidates={}
        for batch in pq.ParquetFile(s['overlay_identity']).iter_batches(columns=['source_row_id','permaticker'],batch_size=4096,use_threads=False):
            for ordinal,pid in zip(batch.column(0).to_pylist(),batch.column(1).to_pylist()):
                if ordinal in self.overlay:raise ValueError('duplicate identity supplement')
                self.overlay[ordinal]=exact_native(pid)
        for batch in pq.ParquetFile(s['preunit_candidates']).iter_batches(columns=['source_row_id','candidate_permaticker'],batch_size=4096,use_threads=False):
            for ordinal,pid in zip(batch.column(0).to_pylist(),batch.column(1).to_pylist()):self.candidates[ordinal]=exact_native(pid)
        if len(self.overlay)!=1234 or len(self.candidates)!=55 or set(self.overlay)&set(self.candidates):raise ValueError('identity supplement partition changed')
        self.io_trace=[]

    def locate(self,ordinals):
        x=list(ordinals);n=self.spec['source']['source_rows']
        if any(type(i) is not int or not 0<=i<n for i in x):raise ValueError('exact physical ordinals required')
        a=np.asarray(x,dtype=np.int64);prefix=np.asarray(self.spec['source_row_group_prefix'],dtype=np.int64);rg=np.searchsorted(prefix,a,side='right')-1
        return pa.table({'parquet_physical_ordinal':a,'source_row_group':pa.array(rg,pa.int32()),'source_row_offset':a-prefix[rg]})

    def _read(self,part,groups,columns,batch_size):
        p=Path(part['path']);st=p.stat()
        if (st.st_size,st.st_mtime_ns)!=(part['bytes'],part['mtime_ns']):raise ValueError('typed source stat changed')
        with pq.ParquetFile(p,memory_map=False,pre_buffer=False) as f:
            for rg in groups:
                self.io_trace.append({'path':str(p),'row_group':rg,'columns':columns})
                yield from f.iter_batches(row_groups=[rg],columns=columns,batch_size=batch_size,use_threads=False)
        st=p.stat()
        if (st.st_size,st.st_mtime_ns)!=(part['bytes'],part['mtime_ns']):raise ValueError('typed source changed during projection')

    def _logical(self,table,quarantine,fields):
        n=len(table);s=self.spec;original=table['permaticker'].to_pylist();ordinals=table['source_row_id'].to_pylist()
        native=[];candidate=[];states=[];ready=[];reason=[]
        for oid,pid in zip(ordinals,original):
            if not quarantine:
                native.append(pid);candidate.append(None);states.append('EXACT_SNAPSHOT_JOIN');ready.append(None);reason.append(None)
            elif oid in self.overlay:
                native.append(self.overlay[oid]);candidate.append(None);states.append('EXACT_RECONCILED_SNAPSHOT_CLASS');ready.append(True);reason.append(None)
            elif oid in self.candidates:
                native.append(None);candidate.append(self.candidates[oid]);states.append('UNRESOLVED_PREUNIT');ready.append(False);reason.append('PRE_SEPARATION_NOT_COMMON')
            else:raise ValueError('quarantine ordinal not covered by accepted supplement')
        ids=pa.array(native,pa.int64());locations=self.locate(ordinals)
        def repeat(value,typ=pa.string()):return pa.array([value]*n,type=typ)
        constant={'source_snapshot_id':s['source']['source_snapshot_id'],'source_table':'stocks','source_file_id':s['source']['source_file_id'],'source_path':s['source']['source_path'],'availability_model_id':s['availability_model_id'],'entity_kind':'security','cleaning_version':'legacy-stocks-registration-v1','unit_version':s['unit_version'],'purpose_eligibility':s['purpose']}
        arrays={name:table[name] for name in RAW if name in fields and name in table.column_names}
        arrays.update({name:repeat(value) for name,value in constant.items() if name in fields})
        virtual={'parquet_physical_ordinal':locations['parquet_physical_ordinal'],'source_row_group':locations['source_row_group'],'source_row_offset':locations['source_row_offset'],'native_security_id':ids,'candidate_native_security_id':pa.array(candidate,pa.int64()),'native_key_state':pa.array(states),'legacy_permaticker':table['permaticker'],'identity_resolution':pa.array(states),'ordinary_observation_ready':pa.array(ready,pa.bool_()),'quarantine_reason':pa.array(reason,pa.string()),'source_lastupdated_date':table['lastupdated'],'assumed_available_at':table['available_at'],'published_at':pa.nulls(n,pa.timestamp('ns','UTC')),'available_at':pa.nulls(n,pa.timestamp('ns','UTC')),'csv_logical_ordinal':pa.nulls(n,pa.int64()),'ingested_at':repeat(datetime.fromisoformat(s['ingested_at']),pa.timestamp('us','UTC')),'security_id':pa.array([None if v is None else 'SHARADAR:'+str(v) for v in native],pa.string()),'row_issue_mask':pa.array([1|(2 if flag else 0)|(4 if pid is None else 0) for flag,pid in zip(table['field_issue_mask'].to_pylist(),native)],pa.uint32()),'source_product_key':pa.StructArray.from_arrays([table['ticker'].combine_chunks(),table['date'].combine_chunks()],['ticker','date'])}
        arrays.update({name:value for name,value in virtual.items() if name in fields})
        return pa.table({name:arrays[name] for name in fields})

    def iter_batches(self,fields=None,*,start=None,end=None,native_keys=None,product_keys=None,as_of=None,availability_policy='verified_only',model_id=None,batch_size=32768,row_group_selection=None):
        """Full denominator by default. row_group_selection is explicit partial diagnostic scope."""
        fields=RAW+COMMON if fields is None else list(fields)
        if not fields or len(fields)!=len(set(fields)) or set(fields)-set(RAW+COMMON):raise ValueError('nonempty unique known fields required')
        if type(batch_size) is not int or not 0<batch_size<=262144:raise ValueError('batch_size must be 1..262144;not a dataset row limit')
        start=None if start is None else day(start);end=None if end is None else day(end)
        if start and end and start>end:raise ValueError('reversed dates')
        natives=None if native_keys is None else {exact_native(v) for v in native_keys}
        products=None
        if product_keys is not None:
            products=set()
            for key in product_keys:
                if not isinstance(key,(tuple,list)) or len(key)!=2 or type(key[0]) is not str or not key[0]:raise ValueError('product keys are exact (source ticker,date) pairs')
                products.add((key[0],day(key[1])))
        if availability_policy not in ('verified_only','assumed_model'):raise ValueError('unknown availability policy')
        if availability_policy=='assumed_model' and model_id!=self.spec['availability_model_id']:raise ValueError('explicit exact assumption model_id required')
        clock=None
        if as_of is not None:
            clock=datetime.fromisoformat(as_of.replace('Z','+00:00')) if isinstance(as_of,str) else as_of
            if not isinstance(clock,datetime) or clock.tzinfo is None or clock.utcoffset() is None:raise ValueError('as_of requires aware clock')
            clock=pa.scalar(clock.astimezone(timezone.utc),pa.timestamp('ns','UTC'))
        allowed={Path(p['path']).name:p for p in self.spec['parts']}
        if row_group_selection is not None:
            for name,groups in row_group_selection.items():
                if name not in allowed or any(type(g) is not int or not 0<=g<allowed[name]['row_groups'] for g in groups) or len(groups)!=len(set(groups)):raise ValueError('explicit typed row-group selection invalid')
        needed=set(fields)&set(RAW);needed.update(['ticker','date','permaticker','source_row_id','field_issue_mask','lastupdated','available_at'])
        columns=sorted(needed)
        if clock is not None and availability_policy=='verified_only':return
        for name,part in allowed.items():
            if natives is not None and part['kind']=='typed' and part['bucket'] not in {p%64 for p in natives}:continue
            groups=list(range(part['row_groups'])) if row_group_selection is None else row_group_selection.get(name,[])
            for batch in self._read(part,groups,columns,batch_size):
                t=pa.Table.from_batches([batch]);mask=pa.array([True]*len(t))
                if start:mask=pc.and_(mask,pc.greater_equal(t['date'],pa.scalar(start)))
                if end:mask=pc.and_(mask,pc.less_equal(t['date'],pa.scalar(end)))
                if products is not None:mask=pc.and_(mask,pa.array([(x,d) in products for x,d in zip(t['ticker'].to_pylist(),t['date'].to_pylist())]))
                if clock is not None:mask=pc.and_(mask,pc.fill_null(pc.less_equal(t['available_at'],clock),False))
                t=t.filter(mask)
                if not len(t):continue
                extras=[] if natives is None or 'native_security_id' in fields else ['native_security_id']
                result=self._logical(t,part['kind']=='quarantine',fields+extras)
                if natives is not None:result=result.filter(pc.is_in(result['native_security_id'],value_set=pa.array(sorted(natives),pa.int64())))
                result=result.select(fields)
                if len(result):
                    md={b'query_status':b'REFERENCE_OBSERVATIONS_NOT_FILLS_OR_RETURNS',b'query_scope':b'PARTIAL_EXPLICIT_ROW_GROUPS' if row_group_selection is not None else b'ALL_DESCRIPTOR_PARTS_FILTERED',b'availability_policy':availability_policy.encode(),b'actual_available_at':b'NULL',b'global_source_rows':str(self.spec['facts_rows']).encode()}
                    yield from result.replace_schema_metadata(md).to_batches(max_chunksize=batch_size)

    def purpose_field_quality(self,batch,fields):
        """B ordinary_prices_asof bit policy; pure flags only,never tradability."""
        bits={'open':0,'high':1,'low':2,'close':3,'volume':4,'closeadj':5,'closeunadj':6}
        if not fields or set(fields)-set(bits):raise ValueError('unknown price-purpose fields')
        mask=(1<<8)|(1<<9)
        for name in fields:mask|=1<<bits[name]
        if set(fields)&{'open','high','low'}:mask|=1<<7
        return pc.equal(pc.bit_wise_and(batch['field_issue_mask'],pa.scalar(mask,pa.uint16())),0)
