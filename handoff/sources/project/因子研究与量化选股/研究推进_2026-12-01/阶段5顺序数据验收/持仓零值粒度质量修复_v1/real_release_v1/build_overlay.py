"""Repair submitted quality only. Never opens original source Parquet."""
from common_repair import *
from datetime import datetime,timezone
from collections import Counter
import resource,time,uuid
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc

def main():
    if (HERE/'release.json').exists():raise RuntimeError('already committed;do not recreate')
    if (HERE/'STARTED.json').exists():raise RuntimeError('existing attempt;inspect failure;no blind retry')
    dm=read_json(D/'manifest.json');req={'affected_zero_flags.parquet','affected_ordinal_manifest.json','precision_zero_flag_diagnosis.json','summary.json','execution_record.json'}
    dbind=[]
    for x in dm['outputs']:
        if Path(x['path']).name in req:checked(x);dbind.append(x);req.remove(Path(x['path']).name)
    assert not req and dm['false_positive_flags']==3023012 and dm['affected_rows']==267303
    parent_manifest=read_json(V3/'delivery_manifest.json');parents=[];states={};specs={}
    oldbound={x['path']:x for x in parent_manifest['files']}
    for t in TABLES:
        tr=V3/'production/tables'/t;states[t]=read_json(tr/'state.json');specs[t]=read_json(tr/'spec.json')
        assert states[t]['committed_rows']==122880 and states[t]['status']=='PARTIAL'
        for name in ['spec.json','state.json','catalog.json']:
            b=binding(tr/name);assert b['sha256']==oldbound[b['path']]['sha256'];parents.append(b)
        for part in states[t]['committed_parts']:
            for k in ['facts','quality','errors','keys','qc']:
                b=binding(tr/part[k]['path']);assert b['sha256']==part[k]['sha256'];parents.append(b)
    input_record={'D_manifest':binding(D/'manifest.json'),'D_bound_outputs':dbind,'parents':parents,'parent_original_v3_manifest':binding(V3/'delivery_manifest.json'),'controller_ruling':binding(M/'G6_首块数值通过与质量退回中控裁定_v1.json'),'scope':'three RG0 committed parts qualityonly;no originalsource','frozen_v3_code':binding(V3/'domain_clean.py')}
    atomic_json(HERE/'input_manifest.json',input_record)
    atomic_json(HERE/'STARTED.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'original_source_reads':0,'phase':'only_committed_outputs'})
    attempt=HERE/'attempts'/uuid.uuid4().hex;attempt.mkdir(parents=True);delta_path=attempt/'changed_cells.parquet';dschema=pa.schema([('table',pa.string()),('field',pa.string()),('parquet_physical_ordinal',pa.int64())]);dw=pq.ParquetWriter(delta_path,dschema,compression='zstd');start=time.monotonic();reports={};part_records={}
    try:
        for t in TABLES:
            tr=V3/'production/tables'/t;spec=specs[t];reports[t]={'cells_changed':0,'row_masks_changed':0,'errors2007_removed':0,'fields':Counter(),'rows':0};part_records[t]=[]
            target=[(i,f) for i,f in enumerate(spec['fields']) if 'reports1decimal' in f.get('precision_contract','') and f.get('scale_power10',0)>1]
            for part in states[t]['committed_parts']:
                folder=attempt/t/part['part_id'];folder.mkdir(parents=True);factpath=tr/part['facts']['path'];qpath=tr/part['quality']['path'];epath=tr/part['errors']['path'];fact= pq.ParquetFile(factpath);quality=pq.ParquetFile(qpath);n=part['rows'];lo=part['ordinal_min'];changed={i:np.zeros(n,dtype=bool) for i,f in target};qc=read_json(tr/part['qc']['path']);changes=Counter();quality_sums=Counter();rowchanged=0;cursor=0;qw=rw=None
                fw=fact.iter_batches(batch_size=2048,columns=['parquet_physical_ordinal','row_issue_mask']+[f['name'] for i,f in target],use_threads=False);qit=quality.iter_batches(batch_size=2048,use_threads=False)
                for fb,qb in zip(fw,qit,strict=True):
                    ft=pa.Table.from_batches([fb]);qt=pa.Table.from_batches([qb]);assert len(ft)==len(qt);ords=ft['parquet_physical_ordinal'];assert ords.to_pylist()==qt['parquet_physical_ordinal'].to_pylist();assert ords[0].as_py()==lo+cursor
                    anybad=np.zeros(len(ft),dtype=bool)
                    for index,f in target:
                        name=f['name'];column='context__'+name+'__'+LABEL;old=qt[column];values=ft[name];new=pc.cast(zero_safe_mismatch(values,f['scale_power10']-1),pa.uint8())
                        # Explicit guard: only independentlyconfirmed oldzero flags may change.
                        removed=pc.and_(pc.equal(old,1),pc.equal(new,0));added=pc.and_(pc.equal(old,0),pc.equal(new,1));assert not pc.any(added).as_py()
                        assert not pc.any(pc.and_(removed,pc.fill_null(pc.not_equal(values,0),True))).as_py()
                        mask=removed.to_numpy(zero_copy_only=False);count=int(mask.sum());changed[index][cursor:cursor+len(ft)]=mask;changes[name]+=count;quality_sums[name]+=pc.sum(new).as_py();anybad|=pc.not_equal(new,0).to_numpy(zero_copy_only=False)
                        qt=qt.set_column(qt.schema.get_field_index(column),column,new)
                        if count:
                            dw.write_table(pa.table({'table':pa.array([t]*count),'field':pa.array([name]*count),'parquet_physical_ordinal':pc.filter(ords,removed)},schema=dschema));reports[t]['fields'][name]+=count
                    oldmask=ft['row_issue_mask'].combine_chunks().to_numpy();newmask=(oldmask&np.uint32(0xFFFFFFFF^8192))|np.where(anybad,8192,0).astype(np.uint32)
                    assert np.array_equal(oldmask&np.uint32(0xFFFFFFFF^8192),newmask&np.uint32(0xFFFFFFFF^8192));rowchanged+=int(np.count_nonzero(oldmask!=newmask))
                    rt=pa.table({'parquet_physical_ordinal':ords,'row_issue_mask':pa.array(newmask)})
                    if qw is None:qw=pq.ParquetWriter(folder/'quality.parquet',qt.schema,compression='zstd');rw=pq.ParquetWriter(folder/'row_masks.parquet',rt.schema,compression='zstd')
                    qw.write_table(qt,row_group_size=8192);rw.write_table(rt,row_group_size=8192);cursor+=len(ft)
                qw.close();rw.close();assert cursor==n
                # Errorledger matches by exact ordinal+field+code; never delete a whole row.
                ef=pq.ParquetFile(epath);ew=pq.ParquetWriter(folder/'errors.parquet',ef.schema_arrow,compression='zstd');removed_count=0;kept_count=0
                for eb in ef.iter_batches(batch_size=8192,use_threads=False):
                    et=pa.Table.from_batches([eb]);ordvals=et['parquet_physical_ordinal'].combine_chunks().to_numpy();fieldvals=et['field_index'].combine_chunks().to_numpy();codes=et['code'].combine_chunks().to_numpy();drop=np.zeros(len(et),dtype=bool)
                    for idx,bitmap in changed.items():
                        selected=(fieldvals==idx)&(codes==2007);positions=ordvals[selected]-lo;assert np.all((positions>=0)&(positions<n));drop[selected]=bitmap[positions]
                    removed_count+=int(drop.sum());kept=et.filter(pa.array(~drop));kept_count+=len(kept)
                    if len(kept):ew.write_table(kept)
                ew.close();assert removed_count==sum(changes.values())
                for name,count in changes.items():
                    assert qc[name][LABEL]-count==quality_sums[name];qc[name][LABEL]=quality_sums[name]
                atomic_json(folder/'qc.json',qc)
                rec={'parent_part_id':part['part_id'],'rows':n,'ordinal_min':lo,'ordinal_max':part['ordinal_max'],'facts':binding(factpath),'quality':binding(folder/'quality.parquet'),'row_masks':binding(folder/'row_masks.parquet'),'errors':binding(folder/'errors.parquet'),'qc':binding(folder/'qc.json'),'changed_cells':sum(changes.values()),'changed_row_masks':rowchanged,'errors2007_removed':removed_count,'errors_other_or_true2007_kept':kept_count}
                part_records[t].append(rec);reports[t]['rows']+=n;reports[t]['cells_changed']+=sum(changes.values());reports[t]['row_masks_changed']+=rowchanged;reports[t]['errors2007_removed']+=removed_count
            print(json.dumps({'table':t,**reports[t]},default=dict),flush=True)
        dw.close()
        # Full multiset equality to D independent locator, using narrow keys only.
        db=connect(attempt/'match_spill',512*1024**2,2*1024**3);db.read_parquet(str(delta_path)).create_view('a');db.read_parquet(str(D/'affected_zero_flags.parquet')).create_view('d')
        total=db.execute('SELECT count(*) FROM a').fetchone()[0];extra=db.execute('SELECT count(*) FROM (SELECT * FROM a EXCEPT ALL SELECT * FROM d)').fetchone()[0];missing=db.execute('SELECT count(*) FROM (SELECT * FROM d EXCEPT ALL SELECT * FROM a)').fetchone()[0];db.close();assert total==3023012 and extra==missing==0
        assert sum(x['row_masks_changed'] for x in reports.values())==267303
        assert all(digest(x['path'])==x['sha256'] for x in parents)
        release={'version':VERSION,'status':'COMMITTED_QUALITY_REVISION_PENDING_CONTROLLER','at_utc':datetime.now(timezone.utc).isoformat(),'input_manifest':binding(HERE/'input_manifest.json'),'tables':{t:{'parent_state':binding(V3/'production/tables'/t/'state.json'),'parent_spec':binding(V3/'production/tables'/t/'spec.json'),'status':'PARTIAL_RG0_ONLY','parts':part_records[t]} for t in TABLES},'changed_cells':binding(delta_path),'D_multiset_comparison':{'rows':total,'extra':extra,'missing':missing},'reports':reports,'original_source_RG_reads':0,'canonical_values_rewritten':0,'parent_parts_changed':0,'v3_code_or_BC_writes':0,'wall_seconds':time.monotonic()-start,'ru_maxrss_bytes_macos':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'controller_signoff':None}
        atomic_json(HERE/'release.json',release)
        print('PASS_COMMITTED',total,flush=True)
    except BaseException:
        import traceback
        try:dw.close()
        except Exception:pass
        atomic_json(HERE/'failure.json',{'traceback':traceback.format_exc(),'original_source_RG_reads':0,'parents_unchanged':all(digest(x['path'])==x['sha256'] for x in parents)});raise
if __name__=='__main__':main()
