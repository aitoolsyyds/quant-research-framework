"""Read the two linked v2.1 qualification key projections, once each."""
from collections import Counter
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
import csv
import io
import json
import os
import sys
import time
import traceback

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from local_io import BOARD, CTL, HERE, ROOT, MIB, Inputs, RangeFile, chunk, identity, parquet_footer, rss, save

PARENT=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01'
CANON=PARENT/'review_batch_v2_1'
DERIVED=ROOT.parent/'C_程序规则/delayed_universe_v1'
COLUMNS={
    'month_end':('score_month','permaticker','eligible','eligibility_unknown','eligibility_asof_utc',
                 'venue_has_paired_history_events','label_availability_filters_membership',
                 'unconditional_current_exchange_backfill'),
    'next_session':('period_id','permaticker','eligible','eligibility_unknown','decision_at',
                 'venue_has_paired_history_events','label_availability_filters_membership',
                 'unconditional_current_exchange_backfill','strict_known_at_proven',
                 'transition_adjacent_session_uncertainty','paired_subset_eligible')
}
PERIODS=[f'{y:04d}{m:02d}' for y in range(2010,2026) for m in range(1,13)]
DATE_AXIS_LEN=192
MASTER_SIZE=21052
NROWS=DATE_AXIS_LEN*MASTER_SIZE
DECODE_CAP=256*MIB
READ_CAP=64*MIB
BOOLS={'eligible','eligibility_unknown','venue_has_paired_history_events',
       'label_availability_filters_membership','unconditional_current_exchange_backfill',
       'strict_known_at_proven','transition_adjacent_session_uncertainty','paired_subset_eligible'}


def aware(s):
    t=datetime.fromisoformat(s)
    assert t.utcoffset() is not None
    return t


def encode_month(x):
    x=int(x)
    year,m=divmod(x,100)
    if not (2010<=year<=2025 and 1<=m<=12):
        raise ValueError('GRID_MONTH_OUTSIDE_2010_25')
    return (year-2010)*12+m-1


def read_schedule(own,spec,delay):
    historical=list(csv.DictReader(io.StringIO(own.read(spec['path'],spec).decode('utf-8'))))
    scheduled=own.load(delay['schedule']['path'],delay['schedule'])
    a={r['score_month']:r for r in historical}
    b={r['period_id']:r for r in scheduled}
    assert sorted(a)==sorted(b)==PERIODS and len(historical)==len(scheduled)==DATE_AXIS_LEN
    out=[]
    ny=ZoneInfo('America/New_York')
    for p in PERIODS:
        x,z=a[p],b[p]
        assert x['last_month_session']==z['canonical_membership_date']
        assert x['first_following_session']==z['decision_date']
        ce=aware(x['last_month_session_close_utc'])
        nc=aware(z['decision_session_close'])
        ds=aware(z['signal_available_at'])
        assert aware(z['canonical_membership_at'])==ce
        assert (ds-nc).total_seconds()==1
        assert (aware(z['canonical_score_at'])-ce).total_seconds()==1
        assert nc.astimezone(ny).date().isoformat()==z['decision_date']==ds.astimezone(ny).date().isoformat()
        out.append(dict(period=p,month_end_observation=x['last_month_session'],month_end_qualification_at=ce.isoformat(),
                        month_end_plus_one_second=z['canonical_score_at'],
                        next_session_decision_date=z['decision_date'],B53_like_score_at=nc.isoformat(),
                        stored_delayed_key_clock=ds.isoformat()))
    return out


def use_dictionary(arr,fn,dtype):
    if pa.types.is_dictionary(arr.type):
        lookup=np.asarray([fn(a) for a in arr.dictionary.to_pylist()],dtype=dtype)
        return lookup[arr.indices.to_numpy(zero_copy_only=False)]
    return np.fromiter((fn(a) for a in arr.to_pylist()),dtype=dtype,count=len(arr))


def inspect(reader, lane):
    md, body_end=parquet_footer(reader)
    schema=md.schema.to_arrow_schema()
    all_cols=COLUMNS[lane]
    period=all_cols[0]
    clock=all_cols[4]
    assert md.num_rows==NROWS and len(set(schema.names))==len(schema.names)
    assert pa.types.is_int64(schema.field('permaticker').type)
    assert all(pa.types.is_boolean(schema.field(c).type) for c in set(all_cols)&BOOLS)
    assert pa.types.is_string(schema.field(clock).type) or pa.types.is_large_string(schema.field(clock).type)
    if lane=='month_end':
        assert pa.types.is_integer(schema.field(period).type)
    else:
        assert pa.types.is_string(schema.field(period).type) or pa.types.is_large_string(schema.field(period).type)
        assert md.num_row_groups==DATE_AXIS_LEN
    ranges=[]
    groups=[]
    dictionaries=[c for c in (clock,period) if not pa.types.is_integer(schema.field(c).type)]
    for i in range(md.num_row_groups):
        g=md.row_group(i)
        if lane=='next_session':
            stats=g.column(schema.get_field_index(period)).statistics
            assert stats.has_min_max and str(stats.min)==str(stats.max)==PERIODS[i] and g.num_rows==MASTER_SIZE
        cols={}
        for c in all_cols:
            a,b,u=chunk(g,c,schema.get_field_index(c),body_end)
            ranges.append((a,b))
            cols[c]=dict(offset=a,bytes=b-a,parquet_uncompressed_chunk_bytes=u)
        groups.append(dict(row_group=i,rows=g.num_rows,columns=cols))
    compressed=sum(b-a for a,b in ranges)
    return md,ranges,dictionaries,dict(schema={c:str(schema.field(c).type) for c in all_cols},
        groups=groups,compressed_columns_bytes=compressed,rows=md.num_rows,footer_bytes=reader.counts['footer'])


def decode(reader,metadata,dictionaries,lane,schedules,decode_meter):
    all_cols=COLUMNS[lane]
    columns=dict(
        pid=np.empty(NROWS,np.int64),p=np.empty(NROWS,np.uint8),
        eligible=np.empty(NROWS,bool),unknown=np.empty(NROWS,bool),
        paired=np.empty(NROWS,bool),transition=np.empty(NROWS,bool))
    timestamps=np.asarray([int(aware(x['month_end_qualification_at' if lane=='month_end'
                                   else 'stored_delayed_key_clock']).timestamp()) for x in schedules],dtype='int64')
    arrow_rows=0
    pf=pq.ParquetFile(pa.PythonFile(reader,mode='r'),metadata=metadata,pre_buffer=False,read_dictionary=dictionaries)
    peak_batch=0
    for batch in pf.iter_batches(batch_size=32768,columns=list(all_cols),use_threads=False):
        decode_meter['total']+=batch.nbytes
        decode_meter[lane]+=batch.nbytes
        if decode_meter['total']>DECODE_CAP:
            raise ValueError('DECODED_ARROW_CAP')
        peak_batch=max(peak_batch,batch.nbytes)
        get=lambda c:batch.column(batch.schema.get_field_index(c))
        assert all(get(c).null_count==0 for c in all_cols)
        g=use_dictionary(get(all_cols[0]),encode_month,np.uint8)
        clock=use_dictionary(get(all_cols[4]),lambda s:int(aware(s).timestamp()),np.int64)
        assert np.array_equal(clock,timestamps[g])
        lo,hi=arrow_rows,arrow_rows+batch.num_rows
        columns['pid'][lo:hi]=get('permaticker').to_numpy(zero_copy_only=False)
        columns['p'][lo:hi]=g
        for k,src in [('eligible','eligible'),('unknown','eligibility_unknown'),('paired','venue_has_paired_history_events')]:
            columns[k][lo:hi]=get(src).to_numpy(zero_copy_only=False)
        for c in ('label_availability_filters_membership','unconditional_current_exchange_backfill'):
            assert not get(c).to_numpy(zero_copy_only=False).any()
        if lane=='next_session':
            assert not get('strict_known_at_proven').to_numpy(zero_copy_only=False).any()
            assert np.array_equal(get('paired_subset_eligible').to_numpy(zero_copy_only=False),
                                  columns['paired'][lo:hi]&columns['eligible'][lo:hi])
            columns['transition'][lo:hi]=get('transition_adjacent_session_uncertainty').to_numpy(zero_copy_only=False)
        else:
            columns['transition'][lo:hi]=False
        arrow_rows=hi
    assert arrow_rows==NROWS and not (columns['eligible']&columns['unknown']).any()
    ids=np.unique(columns['pid'])
    assert len(ids)==MASTER_SIZE and ids[0]>0
    native_idx=np.searchsorted(ids,columns['pid'])
    offsets=columns['p'].astype(np.int64)*MASTER_SIZE+native_idx
    # Marking all canonical offsets and reading back a full 192 x 21052 grid
    # proves unique keys because both row count and axis size are fixed.
    present=np.zeros(NROWS,bool)
    present[offsets]=True
    assert present.all()
    result={}
    for kind in ('eligible','unknown','paired','transition'):
        values=np.empty(NROWS,bool)
        values[offsets]=columns[kind]
        result[kind]=values.reshape(DATE_AXIS_LEN,MASTER_SIZE)
    return ids,result,dict(rows=arrow_rows,decoded_arrow_bytes=decode_meter[lane],peak_batch_arrow_bytes=peak_batch,
                           observed_clock_strings_verified=True,strict_proven=(0 if lane=='next_session' else None))


def metrics(view):
    a,u,p,t=(view[x] for x in ('eligible','unknown','paired','transition'))
    def per(x):return [int(v) for v in x.sum(axis=1)]
    return dict(eligible=per(a),unknown=per(u),cond_no_paired_history_eligible=per(a&~p),
                cond_paired_history_eligible=per(a&p),transition_uncertain_eligible=per(a&t))


def prepare(inputs):
    man=inputs.load(CANON/'manifest.json','672a613b00d7525dc7e02c35c5384e9b9c1643e7b4ba943b0ad5ba05a9ad5a92')
    entry_pin=next(b for b in man['artifacts'] if Path(b['path'])==CANON/'batch_interface_v2_1.json')
    entry=inputs.load(entry_pin['path'],entry_pin)
    assert entry['canonical_entry']==entry_pin['path']
    base_v2=next(b for b in man['bindings'] if Path(b['path']).name=='manifest.json')
    v2=inputs.load(base_v2['path'],base_v2)
    pins={r['path']:r for r in v2['artifacts']}
    a=pins[entry['datasets']['eligibility']]
    assert Path(a['path'])==Path(man['membership_reference'])
    delay=inputs.load(DERIVED/'manifest.json','b73b981467047e6259678cc53a9d7ab4767495340e9dff68b8a95e9934099a30')
    assert delay['source_entry']==entry_pin and delay['canonical_reproduction'] and delay['no_v1_monthly_qualification_used']
    assert delay['status']=='PASS_DELAYED_UNIVERSE_CONDITIONAL_DATE_STATE_SCOPE'
    inspect_pin=inputs.load(ROOT/'A_试点网格与物理读集_v60/exact_key_readset_prebody.json',
                            '9cd2e35eb8c8ae4b3cf5b9c75e37edd0f1ea126419531b4a0afdb188cee57e9d')
    assert all(delay['data'][k]==inspect_pin['qual_parquet'][k] for k in ('path','bytes','sha256'))
    b=delay['data']
    schedules=read_schedule(inputs,pins[entry['datasets']['schedule']],delay)
    return a,b,schedules,entry_pin,inspect_pin['qual_parquet']['mtime_ns']


def write_grid(ids,canonical,decision,schedules,entry):
    old=metrics(canonical)
    new=metrics(decision)
    assert sum(old['eligible'])==489882
    assert [min(old['eligible']),max(old['eligible'])]==[2267,3299]
    added=decision['eligible']&~canonical['eligible']
    removed=canonical['eligible']&~decision['eligible']
    for i,p in enumerate(schedules):
        p['canonical']={k:v[i] for k,v in old.items() if not k.startswith('transition')}
        p['next_session']={k:v[i] for k,v in new.items()}
        p['membership_changes']=dict(added=int(added[i].sum()),removed=int(removed[i].sum()))
        n=p['next_session']['eligible']
        p['expected_keys']=dict(MONTH56=n*56,REFERENCE5=n*5,first61=n*61)
    anchors={'201001':(2597,2595,210),'201801':(2328,2326,257),
             '202012':(2590,2590,406),'202512':(2634,2631,723)}
    for p in schedules:
        if p['period'] in anchors:
            assert (p['canonical']['eligible'],p['next_session']['eligible'],p['next_session']['unknown'])==anchors[p['period']]
    counts={lane:dict(eligible_security_months=sum(count['eligible']),eligible_unique_id=int(view['eligible'].any(axis=0).sum()),
           unknown_security_months=sum(count['unknown']),unknown_unique_id=int(view['unknown'].any(axis=0).sum()),
           paired_history_eligible=sum(count['cond_paired_history_eligible']),
           no_paired_history_eligible=sum(count['cond_no_paired_history_eligible']),
           eligible_min=min(count['eligible']),eligible_max=max(count['eligible']))
           for lane,count,view in [('month_end',old,canonical),('next_session',new,decision)]}
    counts['next_session']['strict_known_at_security_months']=0
    counts['next_session']['transition_uncertain_eligible']=sum(new['transition_uncertain_eligible'])
    for c in counts.values():
        n=c['eligible_security_months']
        c['expected_keys']=dict(MONTH56=n*56,REFERENCE5=n*5,first61=n*61,all_monthly230_if_same_grid=n*230)
    save('qualification_grid.json',dict(status='ACTUAL_V2_1_192_MONTH_BOTH_CLOCKS_KEY_PROJECTIONS',
         canonical_entry=entry,periods=schedules,counts=counts,global_count=NROWS,native_count=MASTER_SIZE,
         total_membership_changes=dict(added=int(added.sum()),removed=int(removed.sum())),
         equal_count_months_with_different_sets=sum(int(added[i].sum())==int(removed[i].sum()) and bool(added[i].any()) for i in range(DATE_AXIS_LEN)),
         output_scope_model='NEXT_SESSION_NY_EFFECTIVE_DATE_CONDITIONAL_FOR_B53_LIKE_CALCULATION',
         strict_PIT=False,actual_source_publication=None,eligibility_conditioned_on_prices_or_labels=False,
         canonical_source_status_has_strict_known_at_column=False,
         delayed_clock_caution='Source clock close+1s is retained. B53 score close shares this NY effective date only. Distinct actual timestamps remain distinct.',
         unique_exact_period_native_pairs_each_lane=True,fixture_anchors_verified=anchors))
    return counts


def main():
    if any((HERE/x).exists() for x in ('eligibility_axes.npz','qualification_failure.json','qualification_grid.json')):
        raise ValueError('A66_EXISTING_QUALIFICATION_ATTEMPT_USE_OWNED_RECOVERY')
    started=time.monotonic()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    inputs=Inputs(dict(control=64*MIB))
    stats={}
    readrec={}
    decoded=Counter()
    try:
        a,b,schedules,entry,delay_mtime=prepare(inputs)
        for lane,binding in [('month_end',a),('next_session',b)]:
            path=Path(binding['path'])
            before=identity(path)
            assert before[2]==binding['bytes']
            if lane=='next_session':
                assert before[3]==delay_mtime
            with path.open('rb') as f:
                reader=RangeFile(f,before[2],2*MIB,READ_CAP)
                md,ranges,dictionary,proof=inspect(reader,lane)
                proof.update(source=lane,source_pin=binding,stat=list(before),body_started=False,
                             projected_columns=list(COLUMNS[lane]),dictionary_columns=dictionary)
                remaining=READ_CAP-sum(rec['meter']['body'] for rec in readrec.values())
                if proof['compressed_columns_bytes']>remaining:
                    raise ValueError('COMBINED_PROJECTION_CAP_PRE_BODY')
                reader.caps['body']=proof['compressed_columns_bytes']
                save('qualification_'+lane+'_prebody.json',proof)
                print(json.dumps(dict(stage='A66_FOOTER_EXACT_PREBODY',lane=lane,groups=len(proof['groups']),
                    projected_compressed_bytes=proof['compressed_columns_bytes'],pid=os.getpid())),flush=True)
                reader.enable_body(ranges)
                try:
                    ids,view,m=decode(reader,md,dictionary,lane,schedules,decoded)
                finally:
                    readrec[lane]=dict(source=binding,opens=1,meter=reader.counts,physical_ranges=reader.events,
                          frozen_whole_hash_reused=True,source_stat_stable=identity(path)==before)
                assert identity(path)==before
            stats[lane]=(ids,view,m)
            print(json.dumps(dict(stage='A66_QUAL_PROJECTED',lane=lane,rows=m['rows'],arrow=m['decoded_arrow_bytes'],
                                  capped_body_bytes=readrec[lane]['meter']['body'])),flush=True)
        ids,canonical,ca=stats['month_end']
        kd,decision,de=stats['next_session']
        assert np.array_equal(ids,kd)
        with (HERE/'eligibility_axes.npz').open('xb') as f:
            np.savez_compressed(f,ids=ids,periods=np.asarray(PERIODS,dtype='U6'),
                               **{lane+'_'+state:np.packbits(view[state],axis=1,bitorder='little')
                                  for lane,view in [('month_end',canonical),('next_session',decision)]
                                  for state in ('eligible','unknown','paired','transition') if state!='transition' or lane!='month_end'})
        assert sum(x['meter']['body'] for x in readrec.values())<=READ_CAP and decoded['total']<=DECODE_CAP and rss()<=1024*MIB
        counts=write_grid(ids,canonical,decision,schedules,entry)
        save('qualification_run.json',dict(pid=os.getpid(),elapsed_seconds=time.monotonic()-started,
             actual_exit=0,reads=readrec,control=inputs.reads,compressed_body_bytes=sum(x['meter']['body'] for x in readrec.values()),
             compressed_cap=READ_CAP,western_model_known_state='CONDITIONAL_DATE_STATE_RECONSTRUCTION_NOT_STRICT_RELEASE_PIT',
             cumulative_arrow_decode_bytes=decoded,peak_rss_bytes=rss(),decode_details={'month_end':ca,'next_session':de},
             full_source_hash_recomputed=False,removed_other_reads=0,factor_calls=0,labels=0,effects=0))
        print(json.dumps(dict(stage='A66_GRID_COMPLETE',pid=os.getpid(),counts=counts,peak_rss=rss()),ensure_ascii=False),flush=True)
    except BaseException:
        save('qualification_failure.json',dict(pid=os.getpid(),control=inputs.reads,reads=readrec,
              arrow_before_failure=decoded,traceback=traceback.format_exc(),no_auto_repeat=True))
        raise


if __name__=='__main__':
    main()
