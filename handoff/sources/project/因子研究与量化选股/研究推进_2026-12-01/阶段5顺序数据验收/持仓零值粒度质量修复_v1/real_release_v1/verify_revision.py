from common_repair import *
from reader import CorrectedReader
from g6_domain_clean import clean as future_clean
from datetime import datetime,timezone
from decimal import Decimal
from collections import Counter
import numpy as np
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq

def main():
    release=read_json(HERE/'release.json');reader=CorrectedReader();checks=[];totals={'rows':0,'cells_corrected':0,'errors_removed':0,'row_masks_changed':0};bytable={}
    def ok(name,value):assert value,name;checks.append({'check':name,'pass':True})
    for t in TABLES:
        e=release['tables'][t];spec=read_json(e['parent_spec']['path']);fields=spec['fields'];changed=0;rowchanged=0;total=0
        target=[f for f in fields if 'reports1decimal' in f.get('precision_contract','') and f.get('scale_power10',0)>1]
        for p in e['parts']:
            parentfact=pq.ParquetFile(p['facts']['path']);parentroot=V3/'production/tables'/t;state=read_json(parentroot/'state.json');orig=next(x for x in state['committed_parts'] if x['part_id']==p['parent_part_id']);parentq=pq.ParquetFile(parentroot/orig['quality']['path']);newq=pq.ParquetFile(p['quality']['path']);newr=pq.ParquetFile(p['row_masks']['path'])
            # Byte-preserving equality for every unchanged source parse/domain/context column.
            for oldb,newb in zip(parentq.iter_batches(batch_size=2048),newq.iter_batches(batch_size=2048),strict=True):
                old=pa.Table.from_batches([oldb]);new=pa.Table.from_batches([newb]);grain={'context__'+f['name']+'__'+LABEL for f in target}
                for name in old.column_names:
                    if name not in grain:assert old[name].equals(new[name]),(t,name)
                    else:changed+=pc.sum(pc.cast(pc.not_equal(old[name],new[name]),pa.int64())).as_py();assert pc.sum(new[name]).as_py()==0
            for fb,rb in zip(parentfact.iter_batches(batch_size=2048,columns=['parquet_physical_ordinal','row_issue_mask']),newr.iter_batches(batch_size=2048),strict=True):
                old=pa.Table.from_batches([fb]);new=pa.Table.from_batches([rb]);assert old['parquet_physical_ordinal'].equals(new['parquet_physical_ordinal']);assert pc.bit_wise_and(old['row_issue_mask'],0xFFFFFFFF^8192).equals(pc.bit_wise_and(new['row_issue_mask'],0xFFFFFFFF^8192));rowchanged+=pc.sum(pc.cast(pc.not_equal(old['row_issue_mask'],new['row_issue_mask']),pa.int64())).as_py();assert pc.sum(pc.cast(pc.not_equal(pc.bit_wise_and(new['row_issue_mask'],8192),0),pa.int64())).as_py()==0
            assert pq.read_metadata(p['errors']['path']).num_rows==p['errors_other_or_true2007_kept']
            oldqc=read_json(parentroot/orig['qc']['path']);newqc=read_json(p['qc']['path'])
            for f in oldqc:
                for key,value in oldqc[f].items():
                    if key!=LABEL:assert newqc[f][key]==value,(t,f,key)
            assert digest(p['facts']['path'])==p['facts']['sha256']
        ok(t+'_all_nonresolution_quality_bits_and_QC_unchanged',True)
        ok(t+'_context_and_row_counts_match_D',changed==release['reports'][t]['cells_changed'] and rowchanged==release['reports'][t]['row_masks_changed'])
        select=['parquet_physical_ordinal','row_issue_mask','native_security_id','native_key_state','investorid' if t=='holdings_investor' else 'ticker']
        # Include canonical monetary/quantity values; compare each exact batch to original parent route.
        select+=[f['name'] for f in fields if f['kind']=='decimal']
        before=reader.parent.iter_facts(t,select,purpose='committed_partial_data_qa',max_batch_rows=2048,max_batch_bytes=16*1024**2,max_total_rows=122880,max_total_bytes=512*1024**2)
        after=reader.iter_facts(t,select,purpose='committed_partial_data_qa',max_batch_rows=2048,max_batch_bytes=16*1024**2,max_total_rows=122880,max_total_bytes=512*1024**2)
        for a,b in zip(before,after,strict=True):
            for name in select:
                if name!='row_issue_mask':assert a[name].equals(b[name]),(t,name)
            assert pc.bit_wise_and(b['row_issue_mask'],8192).to_pylist()==[0]*len(b)
            assert b.schema.metadata[b'quality_revision']==VERSION.encode();total+=len(b)
        ok(t+'_activated_reader_all_values_identity_locator_unchanged_122880',total==122880)
        try:list(reader.iter_facts(t,['row_issue_mask'],max_total_rows=122880,max_total_bytes=20000000));raise AssertionError('partial default')
        except RuntimeError:ok(t+'_PARTIAL_default_gate_retained',True)
        try:list(reader.iter_facts(t,['row_issue_mask'],purpose='committed_partial_data_qa',filters=[('row_issue_mask','=',0)],max_total_rows=122880,max_total_bytes=20000000));raise AssertionError('unsupported filter silentlyused')
        except ValueError:ok(t+'_postoverlay_filter_explicitly_rejected',True)
        qrows=sum(len(b) for b in reader.iter_sidecar(t,'quality',['parquet_physical_ordinal'],max_total_rows=122880,max_total_bytes=8000000));ok(t+'_corrected_quality_read_interface_complete',qrows==122880)
        qc=reader.qc(t);ok(t+'_corrected_QC_and_errors_interfaces',all(qc[f['name']][LABEL]==0 for f in target) and sum(len(b) for b in reader.iter_sidecar(t,'errors',['code'],max_total_rows=3023012,max_total_bytes=32000000))==0)
        totals['rows']+=total;totals['cells_corrected']+=changed;totals['errors_removed']+=release['reports'][t]['errors2007_removed'];totals['row_masks_changed']+=rowchanged
        # Future kernel uses source-shaped artificial rows only, not originalRG.
        amount='value' if t=='holdings' else 'shrvalue';units='units' if t=='holdings' else 'shrunits';rows=[{amount:'0',units:'0'},{amount:'0E-18',units:'0E-18'},{amount:'1.2',units:'1.2'},{amount:'1.23',units:'1.2'},{amount:'1.2',units:'1.25'}];data={}
        for f in fields:
            default='2020-03-31' if f['kind']=='date' else '0' if f['kind']=='decimal' else '000001' if f['name']=='investorid' else 'SHR' if f['name']=='securitytype' else 'NA'
            data[f['name']]=[r.get(f['name'],default) for r in rows]
        fact,q,err,qc,key=future_clean(pa.table(data),spec,0,0,0,{})
        ok(t+'_future_zero_safe_0_scientific0_validgrain_realviolations',q['context__'+amount+'__'+LABEL].to_pylist()==[0,0,0,1,0] and q['context__'+units+'__'+LABEL].to_pylist()==[0,0,0,0,1] and pc.not_equal(pc.bit_wise_and(fact['row_issue_mask'],8192),0).to_pylist()==[False,False,False,True,True])
        bytable[t]={'rows':total,'changed_context_cells':changed,'changed_row_masks':rowchanged,'errors2007_removed':release['reports'][t]['errors2007_removed']}
    try:future_clean(None,{'table':'daily'},0,0,0,{});raise AssertionError('futureadapterG4allowed')
    except PermissionError:ok('future_G6_adapter_rejects_BC_tables',True)
    ok('D_total_difference_cells_rows_matched',totals['cells_corrected']==3023012 and totals['row_masks_changed']==267303 and totals['errors_removed']==3023012)
    ok('parent_bindings_unchanged_after_validation',all(digest(b['path'])==b['sha256'] for b in read_json(HERE/'input_manifest.json')['parents']))
    atomic_json(HERE/'validation.json',{'status':'PASS_EXECUTOR_QUALITY_REVISION_PENDING_D_INDEPENDENT_RECHECK','at_utc':datetime.now(timezone.utc).isoformat(),'tests':len(checks),'checks':checks,'totals':totals,'by_table':bytable,'actual_scope_nonzero_grain_violations':0,'true_nonzero_retention_evidence':'artificial predicate + full futureG6clean fixtures;notclaim real violations existed','original_source_RG_reads':0,'original_norm_values_rewritten':0,'v3_or_BC_writes':0,'controller_signoff':None});print('PASS',len(checks))
if __name__=='__main__':main()
