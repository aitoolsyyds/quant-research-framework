"""Original C89 frame QA plus independent A73 selected-row/IEEE comparison."""
import copy,gzip
from collections import Counter
import pyarrow.compute as pc
from source_controls import *

def exact_column(a,b):
 assert a.type==b.type and len(a)==len(b)
 aa=a.combine_chunks();bb=b.combine_chunks();valid=aa.is_valid().to_numpy(zero_copy_only=False);assert np.array_equal(valid,bb.is_valid().to_numpy(zero_copy_only=False)),'RAW_NULL_MASK_CHANGED'
 if pa.types.is_floating(aa.type):assert np.array_equal(aa.to_numpy(zero_copy_only=False).view('uint64')[valid],bb.to_numpy(zero_copy_only=False).view('uint64')[valid]),'RAW_IEEE_BITS_CHANGED'
 else:assert aa.equals(bb),'RAW_FIELD_CHANGED'

def source_mask_check(raw,ctx):
 values={f:raw[f].to_numpy(zero_copy_only=False)for f in ['open','high','low','close','volume','closeadj','closeunadj']};flags=np.zeros(len(raw),dtype='uint16')
 for bit,f in enumerate(['open','high','low','close','volume','closeadj','closeunadj']):
  v=values[f];invalid=~np.isfinite(v)|((v<0)if f=='volume'else(v<=0));flags|=invalid.astype('uint16')<<bit
 o,h,l,c=[values[f]for f in ['open','high','low','close']];order=np.isfinite(o)&np.isfinite(h)&np.isfinite(l)&np.isfinite(c)&((h<l)|(h<o)|(h<c)|(l>o)|(l>c));flags|=order.astype('uint16')<<7
 days=raw['date'].cast(pa.int32()).to_numpy().astype('int64');session=np.searchsorted(ctx['sessions'],days);known=np.isin(days,ctx['sessions']);flags|=(~known).astype('uint16')<<8;nextpos=np.searchsorted(ctx['sessions'],days,side='right');flags|=(nextpos>=len(ctx['sessions'])).astype('uint16')<<9
 assert np.array_equal(flags,raw['field_issue_mask'].to_numpy()),'RAW_FIELD_ISSUE_MASK_DERIVATION'
 assert np.array_equal(np.isfinite(values['volume'])&(values['volume']==0),raw['zero_volume'].to_numpy()),'RAW_ZERO_VOLUME_FLAG'
 assert known.all()and np.array_equal(raw['bar_close_at'].cast(pa.int64()).to_numpy(),ctx['closes'][session]),'RAW_OWN_BAR_CLOSE_CLOCK'

def main():
 ctx=setup();prepared=doc(H/'PREPARED.json');binding=doc(checked(prepared['input_binding']));assert binding==input_binding(ctx)
 plans,apps=schedules(ctx);assert doc(checked(prepared['targets']))['years']==plans
 index=doc(checked(prepared['native_index']));assert set(index['observations'])=={str(NATIVE)}and index['blocking_input_issues']is True
 original=ctx['oldidx']['observations'][str(NATIVE)];assert index['observations'][str(NATIVE)]['windows']==original['windows']and index['observations'][str(NATIVE)]['observations']==original['observations']==7044
 desc=ctx['descriptor'];prefix=np.array(desc['source_row_group_prefix'],dtype='int64');sizes=np.diff(prefix);starts=prefix[:-1]
 rawref=ctx['controls']['raw_source'];rawpath=checked(rawref);raw_before=file_stat(rawpath);rawpf=pq.ParquetFile(rawpath,pre_buffer=False);columns=tuple(ctx['projection'].COLUMNS)+('open',);ctx['a73'].schema_for_source(ctx['projection'],rawpf.schema_arrow,columns)
 assert rawpf.metadata.num_row_groups==len(ctx['oldidx']['source_carriers'])
 quality=Counter();phys_rows=0;selected=0;source_events=[];all_rows=[]
 with ExitStack()as stack:
  reader=frame_reader(ctx,index,stack)
  for w in original['windows']:
   cache,partref=reader.readers[w['path']];t=cache.read_row_group(w['cache_row_group'],use_threads=False);assert t.schema.equals(ctx['schema'],check_metadata=True)
   cr=ctx['oldidx']['source_carriers'][f"1:{w['source_group']}"];carrier_range=dict(cr,row_group=w['source_group']);_,q=ctx['qa'].compare_frame(t,15,w,NATIVE,ctx['candidates'],(starts,sizes),carrier_range,ctx['sessions'],ctx['closes']);quality.update(q)
   # Only one physical A73 row group is held; selected offsets were independently
   # verified by C89. Other native rows are never retained or copied.
   source=rawpf.read_row_group(w['source_group'],columns=[*columns,'zero_volume','bar_close_at'],use_threads=False);phys_rows+=len(source);offset=t['carrier_row_offset'].combine_chunks();raw=source.take(offset);assert set(raw['permaticker'].to_pylist())=={NATIVE}and len(raw)==len(t)
   source_mask_check(raw,ctx)
   for field in ['open','high','low','close','closeadj','closeunadj','volume']:exact_column(raw[field],t[field])
   for a,b in [('date','date'),('source_row_id','source_row_id'),('field_issue_mask','field_issue_mask'),('lastupdated','source_lastupdated_date'),('available_at','assumed_available_at'),('ticker','ticker')]:exact_column(raw[a],t[b])
   selected+=len(t);all_rows.extend(t.to_pylist());source_events.append(dict(native=NATIVE,cache_part=partref,cache_row_group=w['cache_row_group'],source_group=w['source_group'],source_rows_physically_decoded=len(source),selected_rows=len(t),logical_frame_sha=ctx['qa'].frame_digest(t),raw_A73_source=rawref));del source,raw,t
 rawpf.close();assert file_stat(rawpath)==raw_before;all_rows.sort(key=lambda r:r['date']);assert selected==len(all_rows)==len({r['date']for r in all_rows})==7044
 # Independently recompute prefix inclusion from source modeled timestamps,
 # not the producer's source-date search method.
 observed={r['date'].isoformat():r for r in all_rows};dates=[r['date'].isoformat()for r in all_rows];seen=set()
 with gzip.open(checked(prepared['prefix_windows']),'rt')as f:
  for app,line in zip(apps,f,strict=True):
   w=json.loads(line);day=app['observation_session'];assert day not in seen;seen.add(day);score=datetime.fromisoformat(app['score_at']);n=sum(r['assumed_available_at']is not None and r['assumed_available_at']<=score for r in all_rows);last=observed[day]
   assert w['native']==NATIVE and w['observation']==day and w['decision']==app['decision_session']and w['qualification_node']==app['qualification_node']and w['score_at']==app['score_at']and w['prefix_end_exclusive']==n==dates.index(day)+1
   assert w['last_source_row_id']==last['source_row_id']and datetime.fromisoformat(w['latest_required_at'])==last['assumed_available_at']<=score and w['source_namespace_id']==1 and w['input_version']==VERSION
 assert len(seen)==4024
 final=copy.deepcopy(index);final.update(blocking_input_issues=False,qa_status='INDEPENDENT_SELECTED_NATIVE_SOURCE_QA_PASS_FLAGS_PRESERVED',independent_qa_scope='7044NS1ROWS_AND4024MODELED_TARGET_PREFIXES_ONLY')
 qa=dict(status='PASS_ORIGINAL_C89_AND_INDEPENDENT_A73_SOURCE_ALIGNMENT',native=NATIVE,input_binding=prepared['input_binding'],native_rows=selected,raw_physical_rows_decoded=phys_rows,raw_native_rows_compared=7044,float_field_cells_compared=7044*7,windows_checked=4024,warmup_rows=3020,source_events=source_events,quality_counts=dict(quality),source_value_flags_preserved=True,raw_issue_mask_independently_rederived=True,raw_own_bar_close_checked=True,NULL_filled=False,signed_zero_and_valid_IEEE_bits_compared=True,actual_publication_and_availability_all_null=True,ordinary_overlay_fields_unchanged=True,fixed_snapshot_conditional_clock_only=True,strict_historical_PIT=False,full_market_QA=False,factor_arithmetic_cases=0,root_adoption_pending=True)
 save(H/'SOURCE_QA.json',qa);save(H/'NATIVE_INDEX.json',final)
 save(H/'INPUT_COMPLETE.json',dict(status='SINGLE_NATIVE_EXISTING_FRAMES_PROJECTED_INDEPENDENT_SOURCE_QA_PASS_WAIT_ROOT',input_version=VERSION,input_binding=prepared['input_binding'],source_fingerprint=binding['source_fingerprint'],native=NATIVE,native_index=pin(H/'NATIVE_INDEX.json'),source_qa=pin(H/'SOURCE_QA.json'),parts=prepared['parts'],calendar=ctx['calendarref'],targets=prepared['targets'],prefix_windows=prepared['prefix_windows'],observed_rows=7044,pre2010_warmup_rows=3020,target_observations=4024,accepted_range=['1997-12-31','2025-12-31'],consumer_certified=False,factor_execution_allowed=False,new_quote_data_bytes_written=0,source_modified=False,formal_credit=0));print('PASS C89+all7044raw rows/49308float cells/4024prefixes;input only')
if __name__=='__main__':main()
