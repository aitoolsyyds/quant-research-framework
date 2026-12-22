"""Artificial byte and resume expectations for the future candidate adapter."""
from ast import Module, parse
from bisect import bisect_right
from copy import deepcopy
from datetime import datetime, timedelta
from fractions import Fraction
from hashlib import sha256
import json
import math
import re
import struct

FIELDS = ('high','low','close','closeadj','closeunadj','volume')
NS = {'TYPED': (0,2,5), 'OVERLAY': (0,1,4)}
LAYOUT = 'C75_ARTIFICIAL_TWO_NAMESPACE_ORACLE_V1'


def wire(x):
    return json.dumps(x,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def sha(b):
    return sha256(b).hexdigest()


def bits(value):
    if type(value) is not float or not math.isfinite(value):
        raise ValueError('FINITE_FLOAT64_REQUIRED')
    return struct.pack('>d',value).hex()


def restore_bits(x):
    if not isinstance(x,str) or not re.fullmatch('[0-9a-f]{16}',x):
        raise ValueError('EXACT64_PAYLOAD')
    v = struct.unpack('>d',bytes.fromhex(x))[0]
    bits(v)
    return v


def atom(namespace, file_ordinal, field):
    if namespace not in NS or field not in FIELDS or type(file_ordinal) is not int:
        raise ValueError('EXACT_ATOM_IDENTITY')
    axis = NS[namespace]
    if not 0 <= file_ordinal < axis[-1]:
        raise ValueError('SOURCE_ORDINAL_OUT_OF_RANGE')
    group = bisect_right(axis,file_ordinal)-1
    return namespace,group,file_ordinal-axis[group],file_ordinal,field


def envelope(parts):
    payload = wire(parts)
    return payload,sha(payload)


def fixture_decode(payload,pin):
    if sha(payload)!=pin:
        raise ValueError('DIGEST_DRIFT')
    d=json.loads(payload)
    if d['layout']!=LAYOUT or d['axes']!={k:list(v) for k,v in NS.items()}:
        raise ValueError('NAMESPACE_OR_VERSION_DRIFT')
    locators=[]
    for item in d['atoms']:
        if isinstance(item,list) and len(item)==3:
            locators.append(atom(*item))
        elif isinstance(item,dict) and set(item)=={'literal'} and item['literal'] in ('CALENDAR_SLOT:2019-12-31','SOURCE_GAP:2020-01-31'):
            locators.append(item['literal'])
        else:
            raise ValueError('UNSUPPORTED_ATOM')
    rows=[]
    for key,state,reason,raw,path in d['rows']:
        if (state not in ('FINITE','SOURCE_NULL','HELD') or (raw is None)!=(state!='FINITE')
            or any(type(i) is not int or i<0 or i>=len(locators) for i in path)):
            raise ValueError('INVALID_STATE_OR_LEAF_REFERENCE')
        rows.append(dict(key=key,state=state,reason=reason,raw=None if raw is None else restore_bits(raw),
                         locators=[locators[i] for i in path]))
    return rows


def accept_commit(commits, scope, pin, keys, intended):
    if len(keys)!=len(set(keys)) or set(keys)!=intended[scope]:
        raise ValueError('INEXACT_SHARD_KEYS')
    if scope in commits:
        if commits[scope]!=(pin,set(keys)):
            raise ValueError('CONFLICTING_REPLAY')
        return 'ALREADY_COMMITTED'
    if any(set(keys)&old for _,old in commits.values()):
        raise ValueError('DUPLICATE_KEY_ACROSS_SHARDS')
    commits[scope]=(pin,set(keys))
    return 'COMMITTED'


def v4_narrow_probe(codec_bytes, v4_axis_bytes):
    """Use only the inherited A66 pure atom expansion, no A66 data or imports."""
    assert 'expand_atoms(raw,pref,limit)' in v4_axis_bytes.decode()
    tree = parse(codec_bytes)
    funcs = [node for node in tree.body if getattr(node,'name',None) in ('compressed_atoms','expand_atoms')]
    assert len(funcs)==2
    ns = dict(bisect_right=bisect_right,FIELDS=FIELDS,
              PAT=re.compile(r'A61_REAL:P:([0-9]+):([0-9]+):([0-9]+):([a-z]+)'))
    exec(compile(Module(body=funcs,type_ignores=[]),'<pinned-A66-pure-atoms>','exec'),ns)
    ordinary = {'locator':'A61_REAL:P:1:0:2:close'}
    other = {'locator':'OVERLAY:P:1:1:2:close'}
    encoded=ns['compressed_atoms']({'atoms':[ordinary,other]},(0,2),5)
    actual=ns['expand_atoms'](encoded,(0,2),5)
    assert actual==[ordinary,other] and encoded[1]['packed_quote_leaf'] is None
    return 'V4 preserves foreign text as literal; it does not validate other physical namespace ranges or carry their typed identity.'


def regressions(codec_bytes, v4_axis_bytes):
    out = {}
    p2019 = ('201912',12,'Price','raw')
    p2020 = ('202001',12,'Price','raw')
    held = ('202001',15,'Price','raw')
    wire_value = dict(layout=LAYOUT,axes=NS,
        atoms=[['TYPED',2,'close'],['OVERLAY',2,'close'],{'literal':'CALENDAR_SLOT:2019-12-31'}],
        rows=[[p2019,'FINITE','',bits(-0.0),[1,0,1,2]],
            [p2020,'SOURCE_NULL','FIXED_ENDPOINT_NULL',None,[2]],
            [held,'HELD','UNKNOWN_INPUT',None,[0]]])
    payload,pin=envelope(wire_value)
    rebuilt = fixture_decode(payload,pin)
    lhs, rhs = rebuilt[0]['locators'][:2]
    assert lhs==('OVERLAY',1,1,2,'close') and rhs==('TYPED',1,0,2,'close') and lhs!=rhs
    out['same_ordinal_distinct_physical_namespace']='exact source and group-offset kept'
    assert atom('TYPED',1,'close')[1:3]==(0,1) and atom('TYPED',2,'close')[1:3]==(1,0)
    assert atom('OVERLAY',0,'close')[1:3]==(0,0) and atom('OVERLAY',1,'close')[1:3]==(1,0)
    out['row_group_boundary']='last old group and first new group for both axes'
    assert rebuilt[0]['locators']==[lhs,rhs,lhs,'CALENDAR_SLOT:2019-12-31']
    out['full_ordered_leaf_multiset']='repeat and reversed role references remain'
    out['intentional_literal_qual_calendar']=rebuilt[0]['locators'][-1]
    assert bits(rebuilt[0]['raw'])=='8000000000000000'
    assert bits(restore_bits('0000000000000001'))=='0000000000000001'
    out['binary64']='signed zero and smallest positive subnormal'
    assert [(r['raw'],r['state'],r['reason']) for r in rebuilt[1:]]==[(None,'SOURCE_NULL','FIXED_ENDPOINT_NULL'),(None,'HELD','UNKNOWN_INPUT')]
    out['null_vs_held']='distinct state and reason at identical empty raw'
    for name, change, reason in [
        ('foreign_namespace',lambda d:d['atoms'][0].__setitem__(0,'UNKNOWN'),'EXACT_ATOM_IDENTITY'),
        ('last_sentinel',lambda d:d['atoms'][0].__setitem__(1,5),'SOURCE_ORDINAL_OUT_OF_RANGE'),
        ('out_of_range_reference',lambda d:d['rows'][0][4].append(3),'INVALID_STATE_OR_LEAF_REFERENCE'),
        ('short_scalar_payload',lambda d:d['rows'][0].__setitem__(3,'8000'),'EXACT64_PAYLOAD'),
        ('nan_payload',lambda d:d['rows'][0].__setitem__(3,'7ff8000000000000'),'FINITE_FLOAT64_REQUIRED'),
        ('scope_schema_change',lambda d:d.__setitem__('layout','OTHER'),'NAMESPACE_OR_VERSION_DRIFT'),
    ]:
        mutant=deepcopy(wire_value);change(mutant)
        expect_exception(lambda:fixture_decode(*envelope(mutant)),reason)
        out[name]=reason
    expect_exception(lambda:fixture_decode(payload+b' ',pin),'DIGEST_DRIFT')
    out['damaged_wire']='DIGEST_DRIFT'
    out['actual_frozen_A66_single_namespace_probe']=v4_narrow_probe(codec_bytes,v4_axis_bytes)

    owned = {2019:{p2019},2020:{p2020,held}}
    commits = {}
    assert accept_commit(commits,2019,'sha-first',[p2019],owned)=='COMMITTED'
    saved = deepcopy(commits)
    assert accept_commit(saved,2019,'sha-first',[p2019],owned)=='ALREADY_COMMITTED'
    expect_exception(lambda:accept_commit(saved,2019,'changed',[p2019],owned),'CONFLICTING_REPLAY')
    expect_exception(lambda:accept_commit(saved,2020,'sha-next',[p2020,p2020,held],owned),'INEXACT_SHARD_KEYS')
    expect_exception(lambda:accept_commit(saved,2020,'sha-next',[p2020,held,p2019],owned),'INEXACT_SHARD_KEYS')
    assert accept_commit(saved,2020,'sha-next',[p2020,held],owned)=='COMMITTED'
    assert set().union(*(v[1] for v in saved.values()))=={p2019,p2020,held}
    out['cross_year_resume']='partial, repeated, conflicting and wrong-scope commits checked; exactly-once union'

    close=datetime.fromisoformat('2020-02-03T21:00:00+00:00')
    qual=close+timedelta(seconds=1)
    def ready(score, dependencies):
        return all(x is not None and x<=score for x in [qual,*dependencies])
    assert not ready(close,[close]) and ready(qual,[close])
    assert not ready(qual,[None]) and not ready(qual,[qual+timedelta(microseconds=1)])
    out['necessary_model_clock']='no actual timestamp imputation; B53 close one second too early'

    # Literal fixture values deliberately use different role series and no market observations.
    assert Fraction(80,100)==Fraction(4,5)
    assert Fraction(54,48)-1==Fraction(1,8)
    assert Fraction('0.42')/2100==Fraction(1,5000)
    assert max(r for r,accepted in [(Fraction(1,100),True),(Fraction(20,100),False)] if accepted)==Fraction(1,100)
    out['independent_literal_examples']='High52 ratio, calendar endpoint return, RF percentage scaling and Boolean date membership'
    return out


def expect_exception(check,reason):
    try:
        check()
    except ValueError as error:
        assert str(error)==reason,(reason,str(error))
    else:
        raise AssertionError(reason)
