"""Public dispatch actual one typedRG projection; all repeat tests use same cache."""
import copy
from datetime import timedelta,date
from pathlib import Path
import numpy as np
import pyarrow as pa,pyarrow.compute as pc
from legacy import HERE,atomic_json
from public_api import PublicReader

def main():
    reader=PublicReader(HERE/'production');adapter=reader.stocks_adapter();real_read=adapter._read;cache={};actual_IO=[];fixture_mode=False;checks=[]
    def ok(name,v):assert v,name;checks.append({'check':name,'pass':True})
    selected={'bucket_02.parquet':[0]};quarantine=Path(next(p['path'] for p in adapter.spec['parts'] if p['kind']=='quarantine')).name
    def backend(part,groups,columns,batch_size):
        if not groups:return
        key=(Path(part['path']).name,tuple(groups))
        if key not in cache:
            if key!=('bucket_02.parquet',(0,)) or actual_IO:raise RuntimeError('integration typedRG budget exceeded')
            pieces=list(real_read(part,groups,columns,batch_size));cache[key]=pa.Table.from_batches(pieces);actual_IO.append({'file':part['path'],'groups':groups,'columns':columns,'rows':len(cache[key]),'buffer_bytes':cache[key].get_total_buffer_size()})
        yield from cache[key].select(columns).to_batches(max_chunksize=batch_size)
    adapter._read=backend
    fields=['ticker','date','close','closeadj','closeunadj','volume','field_issue_mask','native_security_id','candidate_native_security_id','native_key_state','source_product_key','parquet_physical_ordinal','source_row_group','source_row_offset','published_at','available_at','assumed_available_at','availability_model_id','security_id','ordinary_observation_ready']
    data=reader.materialize_facts('stocks',fields,native_keys=[196290],row_group_selection=selected,max_rows=65536,max_bytes=64*1024**2,max_batch_rows=2048)
    ok('actual_one_typedRG_projection_not_full45m',len(actual_IO)==1 and actual_IO[0]['rows']==65536 and len(data)>0);raw=cache[('bucket_02.parquet',(0,))];idx=pc.index_in(data['parquet_physical_ordinal'],value_set=raw['source_row_id'])
    for f in ['close','closeadj','closeunadj','volume']:
        expected=pc.take(raw[f],idx).to_numpy(zero_copy_only=False);got=data[f].to_numpy(zero_copy_only=False);ok('actual_public_'+f+'_exact_legacy_float_preserved',np.array_equal(expected,got,equal_nan=True))
    ok('actual_published_and_available_NULL_not_legacyassumption',data['published_at'].null_count==len(data) and data['available_at'].null_count==len(data))
    ok('actual_partialRG_scope_metadata_preserved',data.schema.metadata[b'query_scope']==b'PARTIAL_EXPLICIT_ROW_GROUPS')
    row=data.slice(0,1).to_pylist()[0];model=adapter.spec['availability_model_id'];key=(row['ticker'],row['date']);clock=row['assumed_available_at']
    params={'native_keys':[196290],'product_keys':[key],'row_group_selection':selected,'max_rows':65536,'max_bytes':64*1024**2,'max_batch_rows':2048}
    before=reader.materialize_facts('stocks',fields,as_of=clock-timedelta(microseconds=1),availability_policy='assumed_model',model_id=model,**params)
    exact=reader.materialize_facts('stocks',fields,as_of=clock,availability_policy='assumed_model',model_id=model,**params)
    verified=reader.materialize_facts('stocks',fields,as_of=clock,availability_policy='verified_only',**params)
    ok('explicit_assumedclock_boundary_preserved',len(before)==0 and len(exact)==1 and len(verified)==0)
    try:reader.materialize_facts('stocks',fields,as_of=clock,availability_policy='assumed_model',model_id='guess',**params);raise AssertionError('model accepted')
    except ValueError:ok('unregistered_assumed_model_rejected',True)
    loc=reader.locate_raw('stocks',data['parquet_physical_ordinal'].slice(0,3).to_pylist());ok('source_locator_originalParquetnamespace',loc['source_row_group'].to_pylist()==data['source_row_group'].slice(0,3).to_pylist() and loc.schema.metadata[b'status']==b'ORIGINAL_PARQUET_LOCATOR_ONLY_NO_PRICE_SOURCE_READ')
    # Artificial quarantine/context rows; prices fabricated from a cached test row.
    base=raw.slice(0,1).to_pylist()[0];rows=[]
    for oid in [next(iter(adapter.overlay)),next(iter(adapter.candidates))]:
        r=copy.deepcopy(base);r['source_row_id']=oid;r['permaticker']=None;rows.append(r)
    cache[(quarantine,(0,))]=pa.Table.from_pylist(rows,schema=raw.schema)
    qparams={'row_group_selection':{quarantine:[0]},'max_rows':10,'max_bytes':100000,'max_batch_rows':2}
    synthetic=reader.materialize_facts('stocks',['parquet_physical_ordinal','native_security_id','candidate_native_security_id','native_key_state','published_at','available_at'],**qparams)
    ok('fixture_preunit_candidate_not_native',synthetic['native_security_id'][1].as_py() is None and synthetic['candidate_native_security_id'][1].as_py() is not None and synthetic['native_key_state'][1].as_py()=='UNRESOLVED_PREUNIT')
    pid=synthetic['candidate_native_security_id'][1].as_py();filtered=reader.materialize_facts('stocks',['native_security_id'],native_keys=[pid],**qparams);ok('fixture_native_filter_never_matches_candidate',len(filtered)<=1 and all(x is not None for x in filtered['native_security_id'].to_pylist()))
    g1=reader.materialize_facts('metrics',['ticker','date','price'],filters=[('ticker','=','AAPL'),('date','>=',date(2026,1,1))],max_rows=10,max_bytes=10000);ok('frozen_G1_read_via_bounded_stream_dispatch',len(g1)==1 and g1['ticker'][0].as_py()=='AAPL')
    ok('repeat_queries_no_second_typedRG',len(actual_IO)==1 and len(adapter.io_trace)==1)
    atomic_json(HERE/'G2_public_validation.json',{'status':'PASS_PUBLIC_G2_REGISTRATION_WITH_BOUNDED_ACTUAL_PROJECTION','checks':checks,'tests':len(checks),'actual_typed_RG_IO':actual_IO,'actual_public_rows':len(data),'cache_repeat_queries':True,'artificial_quarantine_case_rows':2,'artifact_scope':'actualbucket2RG0 andseparateartificialquarantine fixtures;noactualquarantinepriceRGread','originalstocks_source_RG_reads':0,'all45m_walk':False,'registered_source_rows':adapter.spec['facts_rows'],'prices_copied':False});print('G2 public pass',len(checks),'checks; actualtypedRG=1 originalstocksRG=0')
if __name__=='__main__':main()
