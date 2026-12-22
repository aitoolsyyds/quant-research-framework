"""Synthetic Decimal256 Parquets, physical row carriage, and cutoff checks."""
import gzip
import importlib.util
import json
import sqlite3
import sys
from datetime import date,timedelta
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

import carrier as C

H=C.HERE
F=H/'artificial_v1'
F.mkdir()
inputs=F/'inputs'
inputs.mkdir()
p=C.frozen_prepare(C.P_PATH.read_bytes())
one,two,foreign='SHARADAR:5101','SHARADAR:5102','SHARADAR:5199'
targets={one,two}
all_days=[date(2008,1,1)+timedelta(days=i) for i in range(1000)]
calendar=[(d.isoformat(),d.isoformat()+'T21:00:00+00:00') for d in all_days if d.weekday()<5]

# C102's pure selector is an existing independently reviewed consumer of this row shape.
sys.path.insert(0,str(C.P_PATH.parent))
try:
    import oracle as T
finally:
    sys.path.pop(0)
ref=T.Reference(dict(calendar=calendar,notices=[]))

def row(part,id_,native,pe,fi,dim,label,revenue,claims=None,null=False):
    reporting,date_filing=map(date.fromisoformat,(pe,fi))
    fact=dict(ticker='ART'+native.split(':')[1],dimension=dim,date=fi,reportperiod=pe,fiscalperiod=label,
              public_date=fi,revision_state='AR',history_use_restriction=0,row_issue_mask=0,
              native_security_id=int(native.split(':')[1]),native_key_state='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',
              source_row_group=0,source_row_offset=id_)
    fact[C.ORD]=id_
    for i,field in enumerate(p.ALL_MONEY):fact[field]=None if field=='rnd' and null else Decimal(i+10)
    fact['revenue']=Decimal(revenue)
    lex={k:fact[v] for k,v in zip(p.KEYS,p.BASE[:4],strict=True)}
    quality={k:0 for f in (*p.BASE,*p.ALL_MONEY) for k in (f,'domain__'+f)}
    quality[C.ORD]=id_
    quality['rnd']=1 if null else 0
    evid={C.ORD:id_,'selection_state':'PRESERVED_'+dim,'report_origin':'ARTIFICIAL_TYPED_PREPARED_ONLY',
          'actual_available_at':None,'actual_published_at':None,'qualification_asserted':False,'report_catalog_complete':False,
          'source_key_context_equal':True,'source_key_locator':dict(part_id=part,**lex),'decoded_native_id':native,
          'candidate_native_states':[dict(requested_native_id=sid,relation_state=T.DIRECT,current_snapshot_ticker_match=True,snapshot_currency='USD')
                                     for sid in (claims or (native,))],
          'availability_model_status':T.MODEL,'research_assumed_available_at':T.iso(ref.following(date_filing))}
    keys={C.ORD:id_,**lex,'d90_selection_state':'PRESERVED_'+dim,'source_key_context_equal':True}
    return keys,fact,quality,evid

def save_part(part,rows):
    path=inputs/part
    path.mkdir()
    keys=list(x[0] for x in rows)
    facts=list(x[1] for x in rows)
    qas=list(x[2] for x in rows)
    evs=list(x[3] for x in rows)
    files={}
    for role,payload in (('keys',keys),('facts',facts),('quality',qas)):
        table=pa.Table.from_pylist(payload)
        if role=='facts':
            for field in p.ALL_MONEY:
                i=table.column_names.index(field)
                table=table.set_column(i,field,pa.array([r[field] for r in facts],type=pa.decimal256(76,18)))
        dst=path/(role+'.parquet')
        pq.write_table(table,dst)
        files[role]=C.manifest_pin(dst)
    dst=path/'context.ndjson.gz'
    with gzip.open(dst,'wb') as out:
        for e in evs:out.write(C.wire(e)+b'\n')
    files['report_context']=C.manifest_pin(dst)
    return dict(part_id=part,rows=len(rows),physical_ordinal_range=[rows[0][0][C.ORD],rows[-1][0][C.ORD]],files=files)

a=save_part('part-a',[
    row('part-a',10,one,'2008-12-31','2009-02-25','ARY','2008-FY','110.000000000000000018'),
    row('part-a',11,one,'2009-09-30','2009-11-05','ARQ','2009-Q3','91.000000000000000018',claims=(one,two),null=True),
    row('part-a',12,foreign,'2009-09-30','2009-11-09','ARQ','2009-Q3','777'),
])
b=save_part('part-b',[
    row('part-b',20,two,'2009-09-30','2009-11-10','ARQ','2009-Q3','35'),
    row('part-b',21,one,'2009-09-30','2010-02-12','ARQ','2009-Q3','215'),
])
qfile=inputs/'reference.json.gz'
with gzip.open(qfile,'wb') as f:f.write(C.wire(dict(calendar=calendar,notices={'selected':[]},
                     origin='REFERENCE_SNAPSHOT_ONLY',report_catalog_complete=False,qualification_asserted=False)))
r=C.manifest_pin(qfile)
parts=[a,b]
pins=C.all_pins(r,parts)
caps=C.LIMITS|{'reserve_bytes':0,'output_bytes':8<<20}
total=sum(x['bytes'] for x in pins)
out=F/'carrier'
cp=C.build(out,'ARTIFICIAL',targets,parts,r,pins,caps,p,total,{'public_fixture':True})
checks=[]
def ck(label,ok):
    assert ok,label
    checks.append(label)

ck('exact_once_open_count_and_bytes',cp['prepared_objects']==9 and cp['prepared_bytes']==total)
ck('two_native_union_and_four_physical_rows',cp['physical_rows']==4 and cp['represented_natives']==2 and len(cp['fields'])==30)
carrier=C.Carrier(C.manifest_pin(out/'CARRIER_READY.json'),'ARTIFICIAL')
raw1=list(carrier.records(one));raw2=list(carrier.records(two))
ck('shared_claim_posts_same_row_without_duplication',len(raw1)==3 and len(raw2)==2 and
   [i['fact'][C.ORD] for i in raw1]==[10,11,21] and [i['fact'][C.ORD] for i in raw2]==[11,20])
ck('excluded_native_no_carriage',all(x['fact'][C.ORD]!=12 for x in raw1+raw2))
ck('decimal_ordinal_null_and_domain_roundtrip',
   Decimal(raw1[0]['fact']['revenue'])==Decimal('110.000000000000000018') and
   raw1[1]['fact']['rnd'] is None and raw1[1]['quality']['rnd']==1 and raw1[1]['quality']['domain__rnd']==0)
ck('all_version_physical_ordinals_distinct',
   carrier.db.execute('SELECT count(*) FROM physical').fetchone()==(4,))
# Read-only mode, rather than SQLite query_only's mutable connection flag, is the write boundary.
try:
    carrier.db.execute("INSERT INTO part_receipts VALUES('corrupt',0,0)")
except sqlite3.OperationalError as e:
    ck('read_only_write_rejected','readonly' in str(e))
else:
    raise AssertionError('read only boundary failed')

v=[x for rec in raw1 for _,x in T.bind(rec,{one},ref)]
scope_period=date(2009,9,30)
def value(at,records):
    axes,issue=T.catalog(records,T.instant(at));assert issue is None
    projected=axes['ARQ'][T.month(scope_period)][1]
    return T.chosen(projected,'revenue','ARQ',scope_period,T.instant(at),ref,one)
early='2010-02-01T21:00:01+00:00'
later='2010-03-01T21:00:01+00:00'
x=value(early,v); y=value(later,v)
ck('early_cutoff_selects_early_vintage',x.value==Fraction('91.000000000000000018') and x.leaves[0]['source_ordinals']==[11])
ck('late_cutoff_selects_preserved_later_vintage',y.value==215 and y.leaves[0]['source_ordinals']==[21])
ck('late_row_deletion_equivalent_to_early_cutoff',x==value(early,[row for row in v if row.ordinal!=21]))
carrier.close()

def fail(label,action,reason):
    try:
        action()
    except ValueError as err:
        ck(label,str(err).startswith(reason))
    else:
        raise AssertionError(label)
fail('wrong_origin_cannot_use_fixture_as_REAL',lambda:C.Carrier(C.manifest_pin(out/'CARRIER_READY.json'),'REAL'),
     'READER_ORIGIN_OR_VERSION')
fail('overlapping_or_repeated_part_plan',lambda:C.build(F/'duplicate','ARTIFICIAL',targets,[a,a],r,pins,caps,p,total,{}),
     'PART_AXES_OVERLAP_OR_DUPLICATE')
fail('too_small_output_does_not_start_source_read',
     lambda:C.build(F/'over_cap','ARTIFICIAL',targets,parts,r,pins,caps|{'output_bytes':1<<20},p,total,{}),
     'OUTPUT_CAP_CANNOT_FIT_METADATA')
fail('no_storage_cap_silent_growth',lambda:C.check_resources(out,caps|{'output_bytes':1}),'CARRIER_OUTPUT_CAP')
template=H/'release_template.json'
fail('nonexecuting_release_template_cannot_open_payload',
     lambda:C.load_release(template,C.manifest_pin(template)['sha256']),'C111_SCOPE_NOT_ADOPTED')
bad=F/'digest_error'
badpins=[dict(r,sha256='0'*64),*pins[1:]]
fail('digest_error_keeps_failed_run_no_ready',
     lambda:C.build(bad,'ARTIFICIAL',targets,parts,badpins[0],badpins,caps,p,total,{}),'SOURCE_PIN_DRIFT')
ck('failure_evidence_and_ledger_preserved',
   (bad/'FAILURE.json').is_file() and (bad/'prepared_read_ledger.jsonl').is_file() and not (bad/'CARRIER_READY.json').exists())
with (F/'result.json').open('x') as fd:
    json.dump(dict(status='C111_ARTIFICIAL_PUBLIC_PASS',pid=C.os.getpid(),checks=checks,ordinary_objects=9,
                   ordinary_read_bytes=total,real_prepared_opens=0,production_values_opened=0,effects=False),fd,indent=2)
    fd.write('\n')
print(f'C111_PUBLIC_PASS pid={C.os.getpid()} tests={len(checks)} prepared_real=0',flush=True)
