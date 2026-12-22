from common import *
from unified_reader import PublicReader
from bounded_store import checked
from source import ByteSource
from table_store import append_scope
from collections import Counter
from datetime import date
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
import numpy as np

def main():
    result=read_json(HERE/'run_result.json');assert result['source_table_RG_count']==8
    reader=PublicReader();checks=[];reports={}
    def ok(name,value):assert value,name;checks.append({'check':name,'pass':True})
    bindings=[]
    for t in TABLES:
        root=HERE/'production/tables'/t;spec=read_json(root/'spec.json');state=read_json(root/'state.json');n=state['committed_rows'];quality={};cursor=0
        for part in state['committed_parts']:
            for k in ['facts','quality','errors','keys','qc']:
                p=checked(root,part[k],deep=True);bindings.append({'path':str(p),'bytes':p.stat().st_size,'sha256':part[k]['sha256']})
            for span in part['source_ranges']:assert span['rg']==0 and span['offset']==cursor and span['ordinal_start']==cursor;cursor+=span['rows']
            for f,c in read_json(root/part['qc']['path']).items():quality.setdefault(f,Counter()).update(c)
        ok(t+'_all_RG0_rows_columns_and_whitelist_bindings',cursor==spec['row_group_counts'][0] and set(quality)=={f['name'] for f in spec['fields']} and all(q['rows']==n for q in quality.values()))
        try:list(reader.iter_facts(t,['parquet_physical_ordinal'],max_total_rows=n,max_total_bytes=10000000));raise AssertionError('partial default')
        except RuntimeError:ok(t+'_PARTIAL_default_guard',True)
        fields=['parquet_physical_ordinal','row_issue_mask','native_security_id','native_key_state','published_at','available_at','assumed_available_at'];rows=0;identities=Counter();rowbits=Counter()
        for batch in reader.iter_facts(t,fields,purpose='committed_partial_data_qa',max_batch_rows=2048,max_batch_bytes=1024**2,max_total_rows=n,max_total_bytes=128*1024**2):
            assert np.array_equal(batch['parquet_physical_ordinal'].to_numpy(),np.arange(rows,rows+len(batch)));rows+=len(batch)
            assert all(batch[c].null_count==len(batch) for c in ['published_at','available_at','assumed_available_at'])
            assert batch.schema.metadata[b'unit_version']==spec['unit_version'].encode() and batch.schema.metadata[b'entity_kind']==spec['entity_kind'].encode()
            identities.update({str(v['values']):v['counts'] for v in pc.value_counts(batch['native_key_state']).to_pylist()});rowbits.update({str(v['values']):v['counts'] for v in pc.value_counts(batch['row_issue_mask']).to_pylist()})
            if t=='holdings_investor':assert not pc.any(pc.not_equal(pc.bit_wise_and(batch['row_issue_mask'],4),0)).as_py()
        ok(t+'_unified_partial_stream_contiguous_NULL_clocks_units_entities',rows==n)
        # Real same-table column/date predicate proves no broad join; date-only is not a timestamp.
        filt=reader.materialize_facts(t,['date','parquet_physical_ordinal'],purpose='committed_partial_data_qa',filters=[('parquet_physical_ordinal','=',0),('date','>=',date(1900,1,1))],max_rows=1,max_bytes=10000)
        ok(t+'_real_column_and_date_filter',len(filt)==1 and filt.column_names==['date','parquet_physical_ordinal'])
        try:list(reader.iter_facts(t,['date'],purpose='committed_partial_data_qa',as_of='2026-01-01T00:00:00Z',max_total_rows=1,max_total_bytes=1000));raise AssertionError('fakePIT')
        except RuntimeError:ok(t+'_no_unknown_clock_mapping',True)
        before=digest(root/'state.json');fresh=ByteSource();append_scope(root,spec,fresh,{})
        ok(t+'_completed_pilot_resume_zero_original_reads',not fresh.reads and digest(root/'state.json')==before)
        atomic_json(HERE/'table_reports'/t/'field_QC.json',{k:dict(v) for k,v in quality.items()});reports[t]={'rows':rows,'identity_state_counts':dict(identities),'row_issue_mask_counts':dict(rowbits),'source_parse_counts':{k:sum(v.get(k,0) for v in quality.values()) for k in ['VALID','EMPTY_STRING','SOURCE_NULL','INVALID_NUMERIC','NONFINITE','PRECISION_LOSS','INVALID_DATE','INVALID_BOOLEAN','UNKNOWN_CODE_PRESERVED','RANGE_OVERFLOW']},'limitations_are_not_parse_errors':True,'key_QC':read_json(root/state['global_key_qc']['path'])}
    # Read real frozen cleaned data, never original source or price RGs.
    for t in ['descriptions','tickers','metrics','sp500','fundamentals']:
        b=reader.materialize_facts(t,['parquet_physical_ordinal'],filters=[('parquet_physical_ordinal','=',0)],max_rows=1,max_bytes=10000)
        ok(t+'_actual_frozen_route',len(b)==1 and b['parquet_physical_ordinal'][0].as_py()==0)
    # Exact Decimal values through new route vs frozen fact, no double million conversion.
    b=reader.materialize_facts('metrics',['beta1y'],filters=[('parquet_physical_ordinal','=',0)],max_rows=1,max_bytes=10000)
    from storage import read_facts
    direct=read_facts(G1/'production','metrics',fields=['beta1y'],filters=[('parquet_physical_ordinal','=',0)])
    ok('G1_metrics_highprecision_and_unit_not_rescaled',b['beta1y'].to_pylist()==direct['beta1y'].to_pylist() and pa.types.is_decimal256(b['beta1y'].type))
    adapter=reader.external.stocks_adapter();original=adapter._read;calls=[]
    def forbidden(*args,**kwargs):calls.append(True);raise AssertionError('unexpectedpricebodyread')
    adapter._read=forbidden
    b=list(reader.iter_facts('stocks',['ticker','close'],as_of='2026-01-01T00:00:00Z',availability_policy='verified_only',native_keys=[196290],max_total_rows=1,max_total_bytes=10000))
    ok('G2_actual_verified_route_preserves_policy_no_price_RG_reads',not b and not calls)
    try:list(reader.iter_facts('stocks',['close'],availability_policy='assumed_model',model_id='WRONG',max_total_rows=1,max_total_bytes=10000));raise AssertionError('badmodel')
    except ValueError:ok('G2_unregistered_model_rejected_without_body',not calls)
    adapter._read=original
    # Thin-router artificial forwarding proof; old G2 adapter numerical QA remains externalreceipt.
    class Fake:
        def iter_batches(self,**kw):
            self.kw=kw;yield pa.record_batch({'close':pa.array([1.25])}).replace_schema_metadata({b'query_scope':b'FIXTURE_PARTIAL',b'actual_available_at':b'NULL'})
    fake=Fake();reader.external._stocks_adapter=fake
    b=list(reader.iter_facts('stocks',['close'],availability_policy='assumed_model',model_id='explicit-fixture',native_keys=[1],product_keys=[('NA',date(2020,1,1))],row_group_selection={'fixture':[0]},max_total_rows=1,max_total_bytes=10000))
    ok('G2_wrapper_keeps_model_native_product_partial_controls_fixture',fake.kw['model_id']=='explicit-fixture' and fake.kw['native_keys']==[1] and fake.kw['product_keys'][0][0]=='NA' and fake.kw['row_group_selection']=={'fixture':[0]} and b[0].schema.metadata[b'query_scope']==b'FIXTURE_PARTIAL')
    frozen=read_json(HERE/'input_bindings.json')['inputs'];ok('all_external_metadata_and_code_unchanged',all(digest(x['path'])==x['sha256'] for x in frozen))
    atomic_json(HERE/'validation.json',{'status':'PASS_UNIFIED_ROUTES_AND_8_PILOT_DATA_QA_PENDING_CONTROLLER','tests':len(checks),'checks':checks,'table_reports':reports,'production_bindings':bindings,'original_source_RG_reads_in_validation':0,'typed_stocks_RG_reads_in_validation':0,'new_source_reads_only_run_pilots':8,'mechanism_tests':read_json(HERE/'mechanism_checks.json')['tests'],'controller_signoff':None,'stage5_overall_signoff':None});print('PASS',len(checks))
if __name__=='__main__':main()
