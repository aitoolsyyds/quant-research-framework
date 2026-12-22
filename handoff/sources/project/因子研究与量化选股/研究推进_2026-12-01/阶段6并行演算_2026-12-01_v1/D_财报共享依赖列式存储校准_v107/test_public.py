"""Literal public checks for the exact scalar and ordered dependency codec."""
from copy import deepcopy
from decimal import Decimal,localcontext
from fractions import Fraction
import os
from pathlib import Path
import sys

from fiscal_codec import H,Decoder,Encoder,Intern,wire,read_tables,write_tables
from inventory import write


class Collision(bytes):
    def __hash__(self):
        return 1


def main(out):
    out.mkdir()
    checks=[]
    def check(v,n):
        assert v,n
        checks.append(n)
    p=Intern()
    same,different=Collision(b'a'),Collision(b'b')
    check(hash(same)==hash(different) and p.add(same)==0 and p.add(different)==1 and p.add(Collision(b'a'))==0,
          'FULL_VALUE_COMPARISON_ON_FORCED_HASH_COLLISION')
    with localcontext() as ctx:
        ctx.prec=80
        rational=Fraction(Decimal(2).sqrt())
    v=dict(parquet_physical_ordinal=1234567890123,filing_day='2018-01-03',parse=0,domain=8192,
           data={'raw_decimal':'123456789012345678901234567890.000000000000000018','empty':[], 'null':None})
    x=dict(path='A:2',source_ref=dict(used_versions=[v,deepcopy(v)],clock='2021-01-04T21:00:00+00:00'))
    y=dict(path='B:2',source_ref=dict(used_versions=[dict(v,domain=0),v]))
    r=dict(security_id='ARTIFICIAL:41',source_id='FAKE:pilot',period_id='202012',component_id='raw_exact',
         source_version='abc',project_version='xy',state='FINITE',raw_kind='rational_exact',
         unit_basis='DIMENSIONLESS',actual_published_at=None,raw_value=str(rational),raw_exact=str(rational),
         raw_numerator=str(rational.numerator),raw_denominator=str(rational.denominator),used=[x,y,x],
         details=dict(branches={'ARY':{'used':[]},'ARQ':{'used':[y,x,y]}},
            extra=[{'same_label':False},{'same_label':0},{'same_label':0.0},
                   {'signed_zero':-0.0},{'negative_int':-2**63}, {'unicode':'分支'}]))
    a=deepcopy(r);a['state']='HELD';a['source_id']='FAKE:held';a['used']=None
    a['raw_exact']=None
    del a['raw_numerator']
    a['details']['branches']['ARQ']['used']=None
    b=deepcopy(a);b['source_id']='FAKE:missing';del b['used'];del b['details']['branches']['ARY']['used']
    c=deepcopy(r);c['source_id']='FAKE:reverse';c['used']=[y,x,x]
    for j,z in enumerate([None,[],{}]):
        r['details']['extra'].append({'variants':z,'order':j})
    frozen=deepcopy([r,a,b,c])
    e=Encoder()
    for x in frozen:
        e.add(x)
    check(len(e.books['versions'].rows)==2,'VERSION_RECORDS_INTERNED')
    check(len(e.books['leaf_paths'].rows)==4,'ORDERED_SEQUENCE_ID_DIFFERS_ON_REORDER')
    write_tables(out/'bucket=00',e)
    decoder=Decoder(read_tables(out/'bucket=00'))
    got=list(decoder.rows())
    check([wire(x) for x in got]==[wire(x) for x in frozen],'EVERY_CANONICAL_FIELD_ROUNDTRIPS')
    check(got[0]['used'][0]==got[0]['used'][2] and got[0]['used'][1]!=got[0]['used'][0],'REPEATED_ORDER_EXACT')
    check(got[0]['details']['branches']['ARY']['used']==[] and got[1]['details']['branches']['ARQ']['used'] is None
          and 'used' not in got[2]['details']['branches']['ARY'],'EMPTY_NULL_MISSING_UNSELECTED_BRANCH')
    check(got[1]['used'] is None and 'used' not in got[2] and 'raw_numerator' not in got[1],
          'EMPTY_NULL_MISSING_ROOT_PRESENCE')
    check(len(got[0]['raw_denominator'])>=78 and Fraction(got[0]['raw_exact'])==rational,'DECIMAL80_FULL_INTEGER_PAIR')
    check([type(got[0]['details']['extra'][i]['same_label']) for i in range(3)]==[bool,int,float],
          'BOOLEAN_INT_DOUBLE_NOT_CONFLATED')
    write(out/'result.json',dict(status='D107_ARTIFICIAL_CODEC_PUBLIC_PASS',pid=os.getpid(),checks=checks,keys=len(got),
       actual_baseline_body_reads=0,prepared_reads=0))
    print('D107_ARTIFICIAL',os.getpid(),len(checks),flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]).resolve())
