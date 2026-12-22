"""Reuse frozen B49 math and integrity checks under an explicit native typed lane."""
import ast
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import re

H=Path(__file__).resolve().parent
VERSION='B50_A61_TYPED_NATIVE_MONTH_REFERENCE_61_CANDIDATE_V1'
REAL='REAL'
FIXTURE='ARTIFICIAL_NATIVE_SHAPE'


def module(name,pin,raw,namespace=None):
    m=ModuleType(name)
    m.__file__=pin['path']
    vars(m).update(namespace or {})
    exec(compile(raw,m.__file__,'exec'),vars(m))
    return m


def replace(text,old,new,count=None):
    n=text.count(old)
    if n==0 or count is not None and n!=count:
        raise ValueError('FROZEN_BOUNDARY_PATCH_DRIFT:'+old)
    return text.replace(old,new)


def bootstrap(pins,buffers,origin,max_sessions):
    prefix='A61_REAL:' if origin==REAL else 'SYNTHETIC_A61:'
    provenance='A61_REAL_' if origin==REAL else 'SYNTHETIC_A61_'
    constants=dict(NATIVE_ORIGIN=origin,LOCATOR_PREFIX=prefix,PROVENANCE_PREFIX=provenance,
                   NATIVE_SESSION_LIMIT=max_sessions)
    reuse_key='b49_component_reuse.py'
    reuse_src=buffers[reuse_key].decode()
    # Only the C45 emission literals are specialized. No expressions from
    # the selected equations, state repairs, or calculation code are replaced.
    reuse_src=replace(reuse_src,"ast.Constant('ARTIFICIAL')","ast.Constant(NATIVE_ORIGIN)",2)
    reuse=module('_b50_b49_components',pins[reuse_key],reuse_src,constants)
    engine=reuse.Components()

    def native_security(sid):
        if type(sid)is not str or re.fullmatch(r'SHARADAR:[1-9][0-9]*',sid) is None:
            raise ValueError('EXACT_SHARADAR_NATIVE_IDENTIFIER')
        return sid

    engine.month.security=native_security
    engine.month_methods['security']=native_security
    rf=engine.rf
    rf_src=engine.buffers['rf_context'].decode()
    rf_src=replace(rf_src,"'ARTIFICIAL'",'NATIVE_ORIGIN',3)
    rf_src=replace(rf_src,"'ARTIFICIAL_'","PROVENANCE_PREFIX",2)
    rf_src=replace(rf_src,".startswith('ARTIFICIAL:')",".startswith(LOCATOR_PREFIX)",2)
    rf_src=replace(rf_src,"r'ARTIFICIAL:[A-Za-z0-9_]+'","r'SHARADAR:[1-9][0-9]*'",1)
    rf_src=replace(rf_src,'>4096','>NATIVE_SESSION_LIMIT',1)
    # Keep B49's already initialized and pinned native-kernel state. Bind just
    # the C37 native type/metadata boundary functions into that same module.
    names={'ids','request','Context','calculate'}
    nodes=[n for n in ast.parse(rf_src).body if getattr(n,'name',None) in names]
    if len(nodes)!=4:
        raise ValueError('C37_COMPONENT_SHAPE')
    vars(rf).update(constants)
    vars(rf).update(EXECUTION=VERSION+'_REFERENCE5',PURPOSE='stage6_scoped_native_computation_correctness')
    engine.execute('rf_context',nodes,vars(rf))

    key='b49_scoped.py'
    src=buffers[key].decode()
    src=replace(src,'from component_reuse import Components, aware','',1)
    src=replace(src,"'B49_SCOPED_MONTH_REFERENCE_61_INTEGRITY_V1'",repr(VERSION),1)
    src=replace(src,"r'ARTIFICIAL:[A-Za-z0-9_]+'","r'SHARADAR:[1-9][0-9]*'",1)
    src=replace(src,"'ARTIFICIAL'",'NATIVE_ORIGIN')
    src=replace(src,"'ARTIFICIAL_'","PROVENANCE_PREFIX",2)
    src=replace(src,"'ARTIFICIAL:'","LOCATOR_PREFIX",2)
    src=replace(src,'>4096','>NATIVE_SESSION_LIMIT',1)
    src=replace(src,'_locator=f\'{self.packet["snapshot"]}:{sid}:{d}\'','_locator=row["locator"]',1)
    src=replace(src,"'ARTIFICIAL_EXPLICIT_SOURCE_NULL'","'A61_ARROW_NULL_AND_ONLY_MISSING_P_FLAG'",1)
    src=replace(src,"'actual_available_at','locator'}","'actual_available_at','locator','observed_null'}",1)
    src=replace(src,"proof=v is None and mask&8","proof='close' in r['observed_null'] and v is None and mask&8",1)
    src=replace(src,'self.test_only=True',"self.test_only=(NATIVE_ORIGIN!='REAL')",1)
    mod=module('_b50_b49_scoped',pins[key],src,
               dict(constants,Components=lambda:engine,aware=reuse.aware))
    return mod,mod.API()
