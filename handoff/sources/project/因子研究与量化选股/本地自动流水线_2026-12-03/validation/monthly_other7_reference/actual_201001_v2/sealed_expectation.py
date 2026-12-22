"""Consume exactly the author's sealed packet and evidence through the frozen B oracle."""
from collections import Counter
from datetime import date
import gzip
from io import BytesIO
import json
from pathlib import Path
import resource
import sys
import os

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from plan_reference import AUTHOR, read, save, sha
from prepared_expected import expected_from_prepared
from reference import clock, need

A=AUTHOR/'real_prepare_v2'
READINESS='9c765941d071874f51226cfcf9d3dc9d8138fca24db3e90f0c4d5195cffcf1fb'
PRESPEC='c126dfeb98dbffe170234355e225e07d7946422c9a1b10222a69f4f8d1ff3cd2'


def read_audit_packet(pin, ledger):
    path=Path(pin['path'])
    need(path.parent==A and path.resolve()==path and path.name=='monthly_201001_prepared.json.gz'
         and pin['bytes']==5_848_217,'EXACT_NEW_SHARED_PACKET')
    stat=path.stat()
    identity=lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)
    need(stat.st_size==pin['bytes'],'PACKET_SIZE_BEFORE_OPEN')
    with path.open('rb') as stream:
        ledger['open_events']+=1
        need(identity(os.fstat(stream.fileno()))==identity(stat),'PACKET_CHANGED_BEFORE_READ')
        buf=stream.read(pin['bytes']+1)
    ledger['encoded_bytes']=len(buf)
    ledger['encoded_sha256']=sha(buf)
    need(len(buf)==pin['bytes'] and ledger['encoded_sha256']==pin['sha256']
         and identity(path.stat())==identity(stat),'PACKET_SHA_OR_DRIFT')
    return buf


def check_counts(packet, bounds, cutoff):
    need(bounds['period']=='201001' and bounds['actual_ipo_date_inferred'] is False,'AGE_UPPER_TARGET_OR_PROFILE')
    evidence={x['native']:x for x in bounds['records']}
    counts={x['native']:x for x in packet['counts']}
    need(len(evidence)==len(counts)==len(packet['counts'])==len(bounds['records'])==2595
         and counts.keys()==evidence.keys(),'FULL_OBSERVED_MONTH_COUNT_CENSUS')
    states=Counter()
    for native, count in counts.items():
        r=evidence[native]
        first=date.fromisoformat(r['observed_first_source_date']) if r['observed_first_source_date'] else None
        maximum=max(0,(2010-first.year)*12+2-first.month) if first else None
        need(r['upper']==count['upper']==maximum and r['upper_applies_to']==count['month']=='201001'
             and clock(r['upper_modeled_as_of'])==clock(cutoff)
             and count['locator']==r['locator'] and r['lower']==count['lower']
             and clock(r['lower_evidence_model_at'])==clock(count['model_at'])<=clock(cutoff)
             and r['upper_origin_locator'].startswith(bounds['source_index']['sha256']+':native:')
             and r['upper_origin_locator'].endswith(native.split(':')[1]),'OBSERVATION_COUNT_EVIDENCE_DRIFT:'+native)
        if count['lower'] is not None and count['lower']>=24:
            states['lower_24']+=1
        elif maximum is not None and maximum<24:
            states['upper_below_24']+=1
        else:
            states['unresolved_count']+=1
    need(all(states[k]==bounds[k] for k in ('lower_24','upper_below_24','unresolved_count')),'EXACT_COUNT_BOUND_CENSUS')
    return dict(states)


def main():
    pre_raw, pre_ref=read(HERE.parent/'PRESPECIFIED_READY.json')
    rraw,rpin=read(A/'B_SHARED_INPUT_READY.json')
    need(pre_ref['sha256']==PRESPEC and rpin['sha256']==READINESS, 'EXACT_PRESPEC_AND_SHARED_READY')
    pre,ready=json.loads(pre_raw),json.loads(rraw)
    ppin=ready['preparation_ready']
    producer,_=read(ppin['path'], ppin)
    pstatus=json.loads(producer)
    need(ready['status']=='MOM2_JAN2010_REAL_SHARED_PACKET_READY_FOR_INDEPENDENT_EXPECTATIONS'
         and ready['effect_stage_started'] is False and ready['source_factor_calls']==0
         and ready['actual_published_at'] is None and ready['key_count']==pre['full_output_keys']==5190
         and ready['cutoff']==pre['signal_model_at']
         and ready['full_reference']['hash']==pre['reference_native_id_sha256']
         and ready['output']['hash']==pre['output_native_id_sha256']
         and ready['full_reference']['conditional_unknown_excluded']==210
         and pstatus['prepared_input']['sha256']==ready['decoded_sha256']
         and pstatus['prepared_input']['bytes']==ready['decoded_bytes']==80_544_595,'PREPARED_INPUT_HANDOFF')
    bounds_pin=ready['observed_month_bounds']
    ages,_=read(bounds_pin['path'],bounds_pin,cap=2<<20)
    evidence=json.loads(ages)
    pin=ready['source_packet']
    save(HERE/'READ_STARTED.json',dict(pid=os.getpid(),source_packet=pin,ready=rpin,effects=False))
    ledger=dict(pid=os.getpid(),open_events=0,encoded_bytes=0,decoded_bytes=0,raw_source_opens=0,
                real_producer_output_opens=0,frozen_ready=rpin,observation_bound_evidence=bounds_pin,
                prespecified=pre_ref,manifest=ppin,effects=False)
    try:
        raw=read_audit_packet(pin,ledger)
        with gzip.GzipFile(fileobj=BytesIO(raw)) as stream:
            plain=stream.read(128*(1<<20)+1)
        ledger.update(decoded_bytes=len(plain),decoded_sha256=sha(plain))
        need((ledger['decoded_bytes'],ledger['decoded_sha256'])==(ready['decoded_bytes'],ready['decoded_sha256']),
             'EXACT_DECODED_PACKET_SHA')
        packet=json.loads(plain)
        del plain,raw
        cells=packet['cells']
        zero=sum(c['field']=='monthly_volume' and c['state']=='VALID' and c['value']==0 for c in cells)
        locators=sum(len(c['leaves']) for c in cells if c['field']=='monthly_volume')
        need(len(cells)==ready['source_cells']==96015 and zero==ready['valid_zero_volume_months']==20
             and locators==ready['vol_daily_locators']==322163, 'PREPARED_CELL_LOCATOR_CENSUS')
        age=check_counts(packet,evidence,ready['cutoff'])
        result=expected_from_prepared(pre,packet)
        need(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<2**30,'EXPECTED_RSS_CAP')
    finally:
        ledger['peak_rss_bytes']=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        save(HERE/'REAL_READ_LEDGER.json',ledger)
    out=dict(status='FROZEN_REAL_MOM2_INDEPENDENT_EXPECTATIONS',prespecified=pre_ref,real_source_packet=pin,
             sealed_ready=rpin,full_keys=5190,samples=48,cell_count=len(cells),zero_volume_months=zero,
             volume_leaf_locators=locators,age_bounds=age,effects=False,**result)
    save(HERE/'EXPECTED_READY.json',out)
    print(json.dumps(dict(pid=os.getpid(),sample_keys=48,keys=5190,encoded_bytes=ledger['encoded_bytes'],
          decoded_bytes=ledger['decoded_bytes'],status_counts=result['status_counts'],
          ages=age,ranked={k:v['valid'] for k,v in result['ranks'].items()},
          peak_rss_bytes=ledger['peak_rss_bytes'])))
if __name__=='__main__':
    main()
