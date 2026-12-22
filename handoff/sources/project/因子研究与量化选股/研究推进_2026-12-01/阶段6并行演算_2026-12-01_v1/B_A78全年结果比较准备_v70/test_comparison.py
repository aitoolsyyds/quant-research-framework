"""Public artificial acceptance of exact equality and narrow protocol exclusions."""
from copy import deepcopy
import json
import os

from compare_year import *

def model(value=-0.0):
    return dict(period_id='201001',native_security_id=8,security_id='SHARADAR:8',source_id='ART:one',
       component_id='raw',typed_supply_manifest_hash='b'*64,commit_schema_version=PROFILES['A75']['commit_schema_version'],
       raw_value=value,raw=value,state='FINITE',unit_basis='U',project_version='P',source_version='S',
       parameters={'n':7},latest_input_available_at='2010-02-01T21:00:00+00:00',
       dependency_locators={'b':'p2','a':'p1','again':'p2'},physical_month_dependencies={},
       dependency_states=['same','same'],input_manifest_hash='a'*64,prepared_context_hash='e'*64)

def main():
    base,refs,req=setup_control()
    _,b66,_,core,_,_=base.bootstrap(base.Reader())
    axes=year_axes()
    assert len(axes['full'])==36844 and len(axes['sample'])==1464
    old=model()
    migrated=dict(old,typed_supply_manifest_hash='c'*64,commit_schema_version=PROFILES['A78']['commit_schema_version'])
    assert not compare_unchanged(old,migrated,base,b66,'b'*64,'c'*64)
    for fld,v,detect in [
         ('raw_value',0.,'raw_value_binary64_bits'),('state','HELD','state'),
         ('state','SOURCE_NULL','state'),('project_version','P2','project_version'),
         ('source_version','S2','source_version'),('unit_basis','F','unit_basis'),
         ('parameters',{'n':8},'parameters'),('latest_input_available_at','2010-02-01T21:00:01+00:00','latest_input_available_at'),
         ('prepared_context_hash','f'*64,'prepared_context_hash'),('input_manifest_hash','z'*64,'input_manifest_hash'),
         ('dependency_states',['same'],'dependency_states'),
         ('dependency_locators',{'a':'p1','b':'p2','again':'p2'},'ordered_dependency_wire'),
         ('dependency_locators',{'b':'p2','a':'p1'},'ordered_dependency_wire')]:
        bad=dict(migrated)
        bad[fld]=v
        assert detect in compare_unchanged(old,bad,base,b66,'b'*64,'c'*64),fld
    need(pair_h1([old],[migrated],base,b66,'b'*64,'c'*64)==(1,{}),'EXACT_ARTIFICIAL_PAIR')
    node=dict(keys=1,expected_canonical_key_sha256='4'*64)
    fake=dict(PROFILES['A78'],identity='c'*64,part='H2_01',phase='H2',codec_schema_version='code',
      no_intermediate_gzip=True,complete_wire_match=True,result_origin='REAL',keys=1,key_sha256='4'*64)
    # Metadata DTO only. No real row or payload is created.
    check_commit(fake,'A78','H2',1,'c'*64,'code',node)
    for field in ('checkpoint_runtime_config_sha256','checkpoint_launcher_sha256','commit_verifier_sha256'):
        try:check_commit(dict(fake,**{field:'0'*64}),'A78','H2',1,'c'*64,'code',node)
        except ValueError:pass
        else:raise AssertionError(field)
    print(json.dumps(dict(status='B70_PROTOTYPE_ARTIFICIAL_COMPARISON_READY',pid=os.getpid(),checks=19,
         real_result_opens=0,year_keys=36844,numerical_keys=1464,old_h1_keys=18666,
         resource_binding=req['a78_peak_rss_cap_bytes'],year_sha256=YEAR_SHA,numeric_sha256=SAMPLE_SHA)),flush=True)
if __name__=='__main__':main()
