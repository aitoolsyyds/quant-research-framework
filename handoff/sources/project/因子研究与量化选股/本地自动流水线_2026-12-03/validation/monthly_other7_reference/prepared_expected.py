"""Run the frozen Mom2 oracle once on an exact adopted prepared JSON packet."""
import argparse
from collections import Counter
import gzip
from io import BytesIO
import json
import os
from pathlib import Path
import resource

from plan_reference import AUTHOR, HERE, read, save, sha, wire
from reference import SOURCES, clock, evaluate, need

MIB = 1<<20
ORACLE_READ_CAP = 64*MIB
DECODE_CAP = 128*MIB


def bound_scope(pre, packet):
    need(packet['origin']=='REAL_PREPARED','ACTUAL_EXPECTED_REQUIRES_REAL_PREPARED')
    schedule,reference=packet['schedule'],packet['reference']
    need(schedule['month']==reference['month']==pre['period']
         and all(clock(t)==clock(pre['signal_model_at']) for t in
                 (schedule['signal_model_at'],schedule['eligibility_model_at'],reference['known_at'])),
         'EXACT_JAN_DELAYED_RANK_AND_OUTPUT_CLOCK')
    need(reference['complete'] is True and reference['unknown_candidates']==[],
         'COMPLETE_NAMED_CONDITIONAL_REFERENCE_DOMAIN')
    def native_axis(field, rows, count):
        n=sorted(int(s.removeprefix('SHARADAR:')) for s in rows)
        need(rows and all(s.startswith('SHARADAR:') for s in rows)
             and len(n)==len(set(n))==count and sha(wire(n))==pre[field], 'NATIVE_AXIS_DRIFT')
        return n
    output=native_axis('output_native_id_sha256',schedule['output_ids'],pre['output_count'])
    for k in ('members','expected_members'):
        native_axis('reference_native_id_sha256',reference[k],pre['reference_count'])
    need([c['month'] for c in packet['calendar']]==pre['months'],'FROZEN_MONTHS')
    for c in packet['calendar']:
        month=c['month']
        if month in pre['price_terminal_sessions']:
            need(c['sessions'][-1]==pre['price_terminal_sessions'][month],'STRICT_TERMINAL_SESSION_DRIFT')
        if month in pre['volume_sessions']:
            need(c['sessions']==pre['volume_sessions'][month],'STRICT_VOLUME_SESSION_DRIFT')
    return [[s,f'SHARADAR:{n}',pre['period']] for s in SOURCES for n in output]


def coordinates(row, period):
    return row['source'],row['native'],period


def expected_from_prepared(pre, packet):
    declared = bound_scope(pre, packet)
    need(sha(wire(declared))==pre['full_output_key_sha256'],'COMPLETE_OUTPUT_KEY_HASH')
    rows,nodes=evaluate(packet)
    full={coordinates(r,pre['period']):r for r in rows}
    need(set(full)==set(map(tuple,declared)) and len(rows)==len(full)==pre['full_output_keys'],
         'EXACT_SCOPE_KEYS_AFTER_INDEPENDENT_CALCULATION')
    keys=pre['expected_sample_keys']
    need(len(keys)==48 and len(set(map(tuple,keys)))==48
         and sha(wire(keys))==pre['expected_sample_key_sha256'],'ORIGINAL_SAMPLE_SELECTION')
    sample=[full[tuple(k)]|{'period_id':pre['period']} for k in keys]
    ranks={key:dict(valid=v.valid,cut_edges_binary64=[x.hex() for x in v.cuts],
        candidates=pre['reference_count'],held_reasons=sorted(v.held),leaf_keys_requested=v.support,
        used_clock=v.at.isoformat() if v.at else None) for key,v in nodes.items()}
    status_counts={s:dict(Counter(row['status'] for row in rows if row['source']==s)) for s in SOURCES}
    return dict(sample=sample,ranks=ranks,status_counts=status_counts,
                ordered_full_state_and_value_sha256=sha(wire([[*k,full[tuple(k)]['status'],
                    full[tuple(k)]['raw']] for k in declared])))


def main():
    arg=argparse.ArgumentParser(description=__doc__)
    arg.add_argument('packet',type=Path,help='exact same-version prepared JSON/JSON.gz, no raw archives')
    arg.add_argument('bytes',type=int)
    arg.add_argument('sha256')
    arg.add_argument('prespec_sha256')
    args=arg.parse_args()
    pre_bytes,pre_pin=read(HERE/'PRESPECIFIED_READY.json')
    need(pre_pin['sha256']==args.prespec_sha256,'FROZEN_PRESPEC_SHA')
    need(args.packet.is_relative_to(AUTHOR) and
         (args.packet.suffix=='.json' or args.packet.suffixes[-2:]==['.json','.gz']), 'ADOPTED_PREPARED_PACKET_PATH')
    need(0<args.bytes<=ORACLE_READ_CAP and args.packet.stat().st_size==args.bytes,'PREPARED_ENCODED_READ_CAP')
    need(not (HERE/'PREPARED_READ_STARTED.json').exists(),'EXACT_ONE_READ_ATTEMPT')
    pin={'path':str(args.packet),'bytes':args.bytes,'sha256':args.sha256}
    save(HERE/'PREPARED_READ_STARTED.json',dict(allowed_pin=pin,prespecified=pre_pin,pid=os.getpid(),effects=False))
    read_bytes=decoded=opens=0
    observed=None
    try:
        need(args.packet.is_absolute() and args.packet.resolve()==args.packet, 'CANONICAL_PREPARED_PATH')
        before=args.packet.stat()
        identity=lambda st:(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns)
        with args.packet.open('rb') as source:
            opens=1
            during=os.fstat(source.fileno())
            need(identity(before)==identity(during) and during.st_size==args.bytes,'PREPARED_PRE_READ_DRIFT')
            raw=source.read(args.bytes+1)
        read_bytes=len(raw)
        observed=dict(path=str(args.packet),bytes=read_bytes,sha256=sha(raw))
        need(observed==pin and identity(args.packet.stat())==identity(before),'PREPARED_PIN_OR_DRIFT')
        if args.packet.suffix=='.gz':
            with gzip.GzipFile(fileobj=BytesIO(raw)) as gz:
                plain=gz.read(DECODE_CAP+1)
        else:
            plain=raw
        decoded=len(plain)
        need(0<decoded<=DECODE_CAP,'PREPARED_DECODE_CAP')
        proof=expected_from_prepared(json.loads(pre_bytes),json.loads(plain))
        need(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<2**30,'INDEPENDENT_RSS_LIMIT')
    finally:
        save(HERE/'REAL_READ_LEDGER.json',dict(source_packet=pin,encoded_bytes=read_bytes,decoded_json_bytes=decoded,
             body_open_events=opens,observed_packet=observed,source_quote_or_filing_bodies=0,production_formula_calls=0,
             peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,pid=os.getpid(),effects=False))
    save(HERE/'EXPECTED_READY.json',dict(status='REAL_FROZEN_MOM2_REFERENCE_V1',
         source_packet=pin,prespecified=pre_pin,expected_sample_keys=48,official_structure_keys=5190,
         effects=False,**proof))
    print(json.dumps(dict(pid=os.getpid(),sample_keys=len(proof['sample']),full_keys=5190,
         status_counts=proof['status_counts'],encoded_bytes=read_bytes,decoded_bytes=decoded),ensure_ascii=False))


if __name__=='__main__':
    main()
