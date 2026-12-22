"""Artificial Parquet fixture for the independent validation primitives."""
import hashlib
import json
import os
import resource
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from reader_core import (KEYS, OrderedGraph, compare_bucket, difference, finite_decimal_fraction,
                         read_wire, row_from_fixture, wire)

H=Path(__file__).resolve().parent
F=H/'artificial_v1'
F.mkdir()
pa.set_cpu_count(2)
pa.set_io_thread_count(2)
facts_schema=pa.schema([(x,pa.string()) for x in KEYS]+[('state',pa.string()),('head',pa.binary()),('root',pa.int64())])
node_schema=pa.schema([('id',pa.int64()),('kind',pa.string()),('atom',pa.binary())])
edge_schema=pa.schema([('parent',pa.int64()),('position',pa.int64()),('name',pa.string()),('child',pa.int64())])
ledger={}
def fixture_table(name, rows, schema):
    table=pa.Table.from_pylist(rows,schema=schema)
    path=F/(name+'.parquet')
    pq.write_table(table,path,row_group_size=1)
    raw=path.read_bytes()
    ledger[name]=dict(bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest(),path=str(path))
    return raw

physical={'snapshot':'public-artificial','part':'pB','group':2,'offset':5,'ordinal':102,
          'reportperiod':'2019-06-30','filing_day':'2019-07-17','native':'SHARADAR:700001',
          'parse':0,'domain':0,'actual_available_at':None,'actual_published_at':None,
          'modeled_version_clock':'2019-07-18T20:00:00+00:00','float_literal':-0.0}
unused={'ordinal':103,'state':'HELD','notice_locators':['notice1'],'parse':4,'domain':3}
decimal80='0.14142135623730950488016887242096980785696718753769480731766797379907324784621070'
exact=str(Fraction(Decimal(decimal80)))
source_a='JKP153:ART_FIXED_RATIO'
source_b='JKP153:ART_DECIMAL80'
source_c='JKP153:ART_NULL'

def whole(n,source,state,raw,**more):
    return dict(period_id='202012',security_id=f'SHARADAR:{n}',source_id=source,component_id='raw_exact',
                state=state,raw_exact=raw,raw_value=raw,raw_kind='rational_exact',
                source_version='source-a',project_version='project-b',parameters={'x':False},
                unit_basis='RATIO' if source!=source_c else 'DAYS',
                signal_available_at='2021-01-04T21:00:01+00:00',
                latest_input_available_at='2020-11-15T21:00:00+00:00',
                actual_available_at=None,actual_published_at=None,**more)

a=whole(700001,source_a,'FINITE','-7/13',raw_numerator='-7',raw_denominator='13',
        dependency={'used':[physical,physical],'not_selected':{'used':[unused], 'state':'HELD'},'status':[]})
b=whole(700002,source_b,'FINITE',exact,scalar_provenance='decimal80_finite',dependency=None)
c=whole(700003,source_c,'SOURCE_NULL',None,dependency=[])
d=whole(700004,source_c,'HELD',None)
baseline=[a,b,c,d]
facts=[{**{k:row[k] for k in (*KEYS,'state')},'head':wire({k:v for k,v in row.items() if k!='dependency'}),'root':ref}
       for row,ref in zip(baseline,(1,7,8,None),strict=True)]
node_rows=[dict(id=i,kind=t,atom=None if t!='atom' else wire(body)) for i,t,body in (
    (1,'dict',None),(2,'list',None),(3,'atom',physical),(4,'dict',None),(5,'list',None),(6,'atom',unused),
    (7,'atom',None),(8,'list',None),(9,'atom','HELD'))]
edge_rows=[dict(parent=p,position=i,name=name,child=c) for p,i,name,c in (
    (1,0,'used',2),(1,1,'not_selected',4),(1,2,'status',8),(2,0,None,3),(2,1,None,3),
    (4,0,'used',5),(4,1,'state',9),(5,0,None,6))]
rawfacts=fixture_table('facts',facts,facts_schema)
rawnodes=fixture_table('nodes',node_rows,node_schema)
rawedges=fixture_table('edges',edge_rows,edge_schema)
def table(raw):
    return pq.ParquetFile(pa.BufferReader(raw)).read(use_threads=False).to_pylist()
def batch(raw):
    pf=pq.ParquetFile(pa.BufferReader(raw))
    for chunk in pf.iter_batches(batch_size=2,use_threads=False):
        yield from chunk.to_pylist()
graph=OrderedGraph(table(rawnodes),table(rawedges))
decoded=[row_from_fixture(row,graph) for row in batch(rawfacts)]

checks=[]
def check(name,cond):
    assert cond,name
    checks.append(name)
def reject(name,func,code):
    try:
        func()
    except ValueError as exc:
        check(name,str(exc).startswith(code))
    else:
        raise AssertionError(name)

check('reversed_partition_order_joins_by_exact_key',compare_bucket(baseline,reversed(decoded))==4)
check('full_recursive_typed_diff_zero',all(not list(difference(x,y)) for x,y in zip(baseline,decoded,strict=True)))
check('explicit_null_empty_array_missing_key',decoded[1]['dependency'] is None and decoded[2]['dependency']==[] and 'dependency' not in decoded[3])
check('repeated_ordered_physical_ref',decoded[0]['dependency']['used']==[physical,physical])
check('unselected_branch_and_locator_provenance',decoded[0]['dependency']['not_selected']['used']==[unused])
check('decimal80_exact_finite_fraction',finite_decimal_fraction(decimal80)==Fraction(decoded[1]['raw_exact']))
check('negative_zero_bit_difference',list(difference(-0.0,0.0))==[((),'FLOAT_BITS')])
check('int_and_boolean_not_interchangeable',list(difference(0,False))==[((),'TYPE')])
check('nested_null_and_missing_not_interchangeable',list(difference({'dependency':None},{}))==[(('dependency',),'MISSING_KEY')])
reject('json_duplicate_dictionary_key',lambda:read_wire(b'{"key":1,"key":2}'),'DUPLICATE_DICTIONARY_KEY')
reject('unknown_or_dangling_leaf',lambda:OrderedGraph(node_rows,[*edge_rows,dict(parent=8,position=0,name=None,child=123)]),'DANGLING_REFERENCE')
reject('edge_gap_or_duplicate',lambda:OrderedGraph(node_rows,[*edge_rows,dict(parent=2,position=0,name=None,child=3)]),'EDGE_POSITION')
bad=[*edge_rows,dict(parent=8,position=0,name=None,child=1)]
reject('cyclic_graph',lambda:OrderedGraph(node_rows,bad).expand(1),'DEPENDENCY_CYCLE')
bad=[dict(r,name='used') if r['parent']==1 and r['position']==2 else r for r in edge_rows]
reject('duplicate_dag_dict_field',lambda:OrderedGraph(node_rows,bad).expand(1),'DUPLICATE_DICTIONARY_KEY')
reject('missing_key_rejected',lambda:compare_bucket(baseline,decoded[:-1]),'MISSING_CANDIDATE_KEY')
bad=[*decoded,dict(decoded[2],security_id='SHARADAR:700005')]
reject('extra_key_rejected',lambda:compare_bucket(baseline,bad),'EXTRA_CANDIDATE_KEY')
reject('duplicate_key_rejected',lambda:compare_bucket(baseline,[*decoded,decoded[-1]]),'DUPLICATE_CANDIDATE_KEY')
bad=deepcopy(decoded); bad[0]['dependency']['used'].pop()
reject('deduplication_of_ordered_ref_rejected',lambda:compare_bucket(baseline,bad),'KEYED_FULL_WIRE_DIFFERENCE')
bad=deepcopy(decoded); bad[0]['dependency']['used'][0]['float_literal']=0.0
reject('nested_negative_zero_not_normalized',lambda:compare_bucket(baseline,bad),'KEYED_FULL_WIRE_DIFFERENCE')
bad=deepcopy(decoded); bad[0]['dependency']['not_selected']['used'][0]['ordinal']=999
reject('wrong_unselected_source_ordinal_rejected',lambda:compare_bucket(baseline,bad),'KEYED_FULL_WIRE_DIFFERENCE')
for row_filter in (
    [('period_id','=','202012'),('state','=','HELD')],
    [('source_id','=',source_c)],
    [('security_id','=','SHARADAR:700001'),('state','=','FINITE')],
    [('period_id','=','202011')],
):
    expect=[r for r in baseline if all(r[k]==v for k,_,v in row_filter)]
    narrow=pq.read_table(pa.BufferReader(rawfacts),columns=[*KEYS,'state'],filters=row_filter,use_threads=False)
    check('arrow_filtered_projection_'+repr(row_filter),
          narrow.to_pylist()==[{k:r[k] for k in (*KEYS,'state')} for r in expect])
result=dict(status='PUBLIC_ARTIFICIAL_READER_CORE_PASS_NOT_D107_FORMAT_ACCEPTANCE',checks=checks,
            check_count=len(checks),artificial_keys=4,pins=ledger,pid=os.getpid(),
            rss_peak_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            accepted_financial_output_body_reads=0,real_candidate_body_reads=0,original_prepared_opens=0)
with (F/'result.json').open('x') as f:
    json.dump(result,f,ensure_ascii=False,indent=2)
    f.write('\n')
print(f'C107_PUBLIC_PASS checks={len(checks)} pid={os.getpid()} rss={result["rss_peak_bytes"]}',flush=True)
