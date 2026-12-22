"""Replay the exact persisted expected-value and dependency-wire contract."""
from collections import Counter
from fractions import Fraction
from hashlib import sha256
from io import BytesIO
import gzip
import json
import math
import os
from pathlib import Path
import re
import resource
import struct
import time

from input_qa import H,C,C_SHA,canon,pin,save,stamp

FORMAT='C76_EXACT_RATIONAL_HEX_NUMERATOR_DENOMINATOR_V1'
FIELDS=('high','low','close','closeadj','closeunadj','volume')


def exact_value(x):
    if isinstance(x,str):
        return Fraction(x)
    if type(x) is not dict or set(x)!={'numerator_hex','denominator_hex'}:
        raise ValueError('EXACT_RATIONAL_WIRE')
    a,b=(x[k] for k in ('numerator_hex','denominator_hex'))
    if not all(type(v)is str and re.fullmatch(r'-?0x[0-9a-f]+',v) for v in (a,b)):
        raise ValueError('EXACT_RATIONAL_HEX_SYNTAX')
    n,d=int(a,16),int(b,16)
    if hex(n)!=a or hex(d)!=b or d<=0 or math.gcd(n,d)!=1:
        raise ValueError('EXACT_RATIONAL_CANONICAL')
    return Fraction(n,d)


def literal_tests():
    n=(1<<16000)+11
    d=(1<<15000)+29
    q=Fraction(n,d)
    assert len(str(1<<14000))<4300
    assert q.numerator.bit_length()>15000 and q.denominator.bit_length()>14500
    for x in (q,-q,Fraction(0)):
        row=dict(numerator_hex=hex(x.numerator),denominator_hex=hex(x.denominator))
        assert exact_value(row)==x
    for x in (0.0,-0.0,1.0,math.nextafter(0.0,1.0)):
        b=struct.pack('>d',x)
        assert struct.pack('>d',struct.unpack('>d',b)[0])==b
    assert struct.pack('>d',0.0)!=struct.pack('>d',-0.0)
    assert exact_value('0')==exact_value('0/1')==exact_value('0.0')==0
    for n,d in [('0x1','0x0'),('0x1','-0x2'),('0x2','0x4'),('0x02','0x3')]:
        try:exact_value(dict(numerator_hex=n,denominator_hex=d))
        except ValueError:pass
        else:raise AssertionError('Invalid exact rational accepted')
    return 16


def read(p,checks,pin_entry=None):
    b=p.read_bytes()
    rec=pin(p,b)
    assert pin_entry is None or all(rec[k]==pin_entry[k] for k in ('bytes','sha256'))
    checks.append(rec)
    return b


def main():
    start=time.monotonic()
    seen=[]
    first=literal_tests()
    receipt=json.loads(read(H/'expectations_receipt.json',seen))
    assert receipt['exit_code']==0 and receipt['keys']==16287 and receipt['A69_bodies']==0
    c75=json.loads(read(C/'delivery_manifest.json',seen))
    assert seen[-1]['sha256']==C_SHA
    cpin={p['relative_path']:p for p in c75['members']}
    wanted={tuple(x) for x in json.loads(read(C/'expected_keys.json',seen,cpin['expected_keys.json']))}
    scope=json.loads(read(C/'expected_scope.json',seen,cpin['expected_scope.json']))
    actual={}
    expected_uses=set()
    states=Counter()
    large=0
    exact_count=0
    phase_keys=Counter()
    nodes={}
    namespaces=Counter()
    nodes_count=0
    for section in ('dependency_nodes','expected_rows'):
        for p,expected in receipt['digests'].items():
            if not Path(p).name.startswith(section):continue
            raw=read(H/p,seen,expected)
            with gzip.GzipFile(fileobj=BytesIO(raw)) as f:
                for b in f:
                    q=json.loads(b)
                    if section=='dependency_nodes':
                        h,packed,literals=q
                        assert h not in nodes and packed==sorted(set(packed)) and literals==sorted(set(literals))
                        locs=[]
                        for code in packed:
                            atom,field=divmod(code,8)
                            ns,co=divmod(atom,1<<40)
                            assert ns in (0,1) and field<len(FIELDS)
                            namespaces[ns+1]+=1
                            locs.append(f'Q:{ns+1}:{co}:{FIELDS[field]}')
                        assert h==sha256(canon(sorted(locs+literals))).hexdigest()
                        nodes[h]=len(locs)+len(literals)
                        nodes_count+=1
                    else:
                        k=tuple(q['key'])
                        assert k not in actual and k in wanted
                        actual[k]=q['state']
                        phase_keys['retained' if '/' in p else 'new']+=1
                        assert q['actual_published_at'] is q['actual_available_at'] is q['actual_qualification_published_at'] is None
                        assert q['origin']=='REAL' and q['conditional_qualification'] and q['raw_kind']=='float64'
                        score=scope['clocks'][k[0]]['score_at']
                        assert q['signal_available_at']==q['qualification_model_at']==score
                        if q['latest_input_available_at'] is not None:assert stamp(q['latest_input_available_at'])<=stamp(score)
                        assert q['state'] in ('FINITE','SOURCE_NULL','HELD')
                        if q['state']=='FINITE':
                            raw=q['raw_value']
                            assert type(raw) is float and math.isfinite(raw) and struct.pack('>d',raw).hex()==q['raw_float64_bits']
                            if q['raw_exact'] is not None:
                                want=exact_value(q['raw_exact'])
                                assert struct.pack('>d',float(want)).hex()==q['raw_float64_bits']
                                exact_count+=1
                                large+=type(q['raw_exact']) is dict
                        else:assert q['raw_value'] is q['raw_float64_bits'] is None
                        for n in [q['direct_node'],*q['month_nodes'].values()]:
                            h=n['sha256']
                            assert nodes[h]==n['count']
                            expected_uses.add(h)
                        states[q['state']]+=1
    assert set(actual)==wanted and states==receipt['states'] and phase_keys=={'retained':3797,'new':12490}
    assert nodes_count==len(expected_uses)==receipt['nodes'] and set(nodes)==expected_uses
    assert namespaces[1]>0 and namespaces[2]>0 and large>0
    result=dict(status='C76_EXPECTATION_AND_LOSSLESS_ATOM_SET_READBACK_MATCH',pid=os.getpid(),exit_code=0,
        elapsed=time.monotonic()-start,peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        rows=len(actual),raw_exact_roundtrips=exact_count,long_rational_hex_roundtrips=large,
        literal_checks=first,key_layers=dict(phase_keys),states=dict(states),dependency_sets=nodes_count,
        physical_atom_mentions_by_namespace=namespaces,read_bytes=sum(r['bytes'] for r in seen),reads=seen,
        format=FORMAT,original_source_opens=0,A68_payload_reopens=0,A69_bodies=0,effect_runs=0)
    save('readback_receipt.json',result)
    print(json.dumps({k:result[k] for k in ('status','pid','rows','raw_exact_roundtrips','long_rational_hex_roundtrips','literal_checks','dependency_sets','read_bytes','peak_rss_bytes')}),flush=True)


if __name__=='__main__':
    main()
