"""Independent synthetic boundaries for the B76 comparison adapter and A86 input guard."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
import ast
import gzip
import json
import os

from annual_compare import H,N,YEARS,canonical,need,rss,load_b72,source_controls,check_product,choose_expected_rows,expected_output_paths

A86=N/'A_MONTH61输入状态守卫与批次调度_v86'
A86_PIN='469ea5069489663713a67bcd18813315d0b3cf9c57c892b9e30ef5f97430de69'


def a86_cases(c):
    m=c.json(A86/'delivery_manifest.json',A86_PIN)
    members={v.get('relative_path') or Path(v['path']).name:v for v in m['files']}
    raw=c.get(A86/'thinrunner.py',members['thinrunner.py'])
    target={'require_d74_usable_metadata','prepared_metadata'}
    t=ast.parse(raw)
    selected=[x for x in t.body if isinstance(x,ast.FunctionDef) and x.name in target]
    need({x.name for x in selected}==target,'EXACT_A86_GUARD_AND_REAL_METADATA_ENTRY')
    assigned={x.targets[0].id:ast.literal_eval(x.value) for x in t.body if isinstance(x,ast.Assign) and len(x.targets)==1 and
              isinstance(x.targets[0],ast.Name) and x.targets[0].id in {'D74_CLEAN_STATUS','D74_CONTRACT','D74_SCHEMA'}}
    anchor='/ARTIFICIAL/B76/complete.json';opening='/ARTIFICIAL/B76/manifest.json';idxp='/ARTIFICIAL/B76/native_index.json'
    m=dict(contract=assigned['D74_CONTRACT'],schema=assigned['D74_SCHEMA'],status=assigned['D74_CLEAN_STATUS'],bucket=0,
           source_body_read_once=True,no_fallback_to_source=True,input_complete={'path':anchor},run_id='SYNTHETIC',prepared_observation_rows=1)
    complete=dict(status=assigned['D74_CLEAN_STATUS'],bucket=0,run_id='SYNTHETIC',observations=1,controls=[{'path':idxp}],
                  native_coverage_unresolved=[],natives_without_observations=[])
    idx=dict(run_id='SYNTHETIC',blocking_input_issues=False,base_clock_inconsistency_rows=0,duplicate_native_date_rows=0,
             native_coverage_unresolved=[],natives_without_observations=[],source_carriers={'1:0':{'start':0,'rows':1}})
    seen=[];bound=[]
    def invoke(mm,cp,ix):
        docs={opening:mm,anchor:cp,idxp:ix};seen.clear();bound.clear()
        def read(_rx,ref):seen.append(ref['path']);return docs[ref['path']]
        env=dict(need=need,Path=Path,INPUT_SHA='legacy',OVERLAY_IDS=set(),verified_small=read,
                 require_prepared_scope=lambda *args:bound.append(args),**assigned)
        exec(compile(ast.Module(selected,type_ignores=[]),'<frozen A86 public metadata methods>','exec'),env)
        return env['prepared_metadata'](None,dict(path=opening,sha256='a'*64),dict(bucket=0,native_ids=[64]),'base','rich',set())
    tests={}
    good=invoke(m,complete,idx);need(good[-1]=='rich' and len(bound)==1 and len(seen)==3,'CLEAN_RICH_METADATA_MAY_BIND')
    tests['clean_rich_metadata']='accepted'
    for name,patch,token in (
      ('manifest_bad',{'m':{'status':'D74_BUCKET_PREPARED_WITH_INPUT_ISSUES'}},'D74_INPUT_STATUS'),
      ('receipt_bad',{'complete':{'status':'D74_BUCKET_PREPARED_WITH_INPUT_ISSUES'}},'D74_INPUT_STATUS'),
      ('manifest_status_missing',{'m':{'status':None}},'D74_INPUT_STATUS'),
      ('blocking_true',{'idx':{'blocking_input_issues':True}},'D74_BLOCKING_INPUT_ISSUES'),
      ('blocking_null',{'idx':{'blocking_input_issues':None}},'D74_BLOCKING_INPUT_ISSUES'),
      ('blocking_int_zero',{'idx':{'blocking_input_issues':0}},'D74_BLOCKING_INPUT_ISSUES'),
      ('nonzero_clock_counter',{'idx':{'base_clock_inconsistency_rows':1}},'D74_INPUT_COUNTER'),
      ('nonzero_duplicate_counter',{'idx':{'duplicate_native_date_rows':1}},'D74_INPUT_COUNTER'),
      ('bool_false_counter',{'idx':{'duplicate_native_date_rows':False}},'D74_INPUT_COUNTER'),
      ('float_zero_counter',{'idx':{'base_clock_inconsistency_rows':0.0}},'D74_INPUT_COUNTER'),
      ('null_counter',{'idx':{'duplicate_native_date_rows':None}},'D74_INPUT_COUNTER')):
        contexts=dict(m=deepcopy(m),complete=deepcopy(complete),idx=deepcopy(idx))
        for k,v in patch.items():contexts[k].update(v)
        try:invoke(contexts['m'],contexts['complete'],contexts['idx'])
        except ValueError as exc:need(token in str(exc) and not bound and len(seen)==3,'A86_WONT_BIND_ANY_BODY_ON_DIRTY_META')
        else:raise AssertionError(name)
        tests[name]='rejected before binding prepared body'
    # The producer separately exposes modeled-clock field-level unknowns.
    # They remain a distinct input-quality condition, never treated as actual time.
    accepted=invoke(m,complete,dict(idx,unknown_assumed_clocks=5))
    need(accepted[1]['unknown_assumed_clocks']==5,'RETAINED_UNKNOWN_FIELDS')
    tests['field_unknowns_preserved']='kept distinct from blocking counters'
    return tests


def synthetic_comparator(core):
    k1=('201101',8,'ART','raw');k2=('201202',72,'ART','raw')
    rows=[dict(key=k1,raw_value=0.25,state='FINITE'),dict(key=k2,raw_value=None,state='HELD')]
    # Use the frozen C78 gzip/JSON reader; structural expected-row validation
    # is bypassed only in this fixture for the intentionally minimal row text.
    from types import SimpleNamespace
    proxy=SimpleNamespace(lines=core.lines,check_expected=lambda _:None)
    packed=lambda rs:gzip.compress(b''.join(canonical(v)+b'\n' for v in rs),mtime=0)
    req={'2011':{'sample':{k1}}}
    need(choose_expected_rows(proxy,packed(rows),req).keys()=={k1},'SELECT_1_YEAR_WITHOUT_ADJUSTING_KEYS')
    need(choose_expected_rows(proxy,packed(rows),dict(req,**{'2012':{'sample':{k2}}})).keys()=={k1,k2},'SELECT_2_RELEASED_YEARS')
    passed=['one_year','two_years','finite_and_null_preserved']
    for name,art in [('missing_sample',rows[1:]),('duplicated_sample',[rows[0],*rows]),
                    ('unexpected_same_year',[dict(rows[0],key=('201101',64,'ART','raw')),*rows])]:
        try:choose_expected_rows(proxy,packed(art),req)
        except ValueError:passed.append(name)
        else:raise AssertionError(name)
    need(core.numeric_equal(.25,.25+1e-13) and not core.numeric_equal(.25,.25+1e-6) and
         not core.numeric_equal(None,0.) and core.numeric_equal(None,None),'HISTORICAL_TOLERANCE_UNCHANGED')
    return passed


def main():
    x,ax,boot=load_b72(); c=ax.Control()
    refs,bld,summary,records=source_controls(c,ax)
    modules=x.bootstrap(c);core=modules[3]
    ad=a86_cases(c);cases=synthetic_comparator(core)
    # Validate a fabricated commit descriptor against one frozen official
    # plan. No producer result or actual file open occurs.
    y=2011;r=records[y];p=r['plan'];rr=r['release_ref'];root=Path(r['release']['run_path']);parts=[];states=0
    for phase,value in p['phase_keys'].items():
        for node in value['microbatches']:
            tag=f'{phase}_{node["sequence"]:02d}';states+=node['keys']
            parts.append(dict(part=tag,phase=phase,keys=node['keys'],key_sha256=node['expected_canonical_key_sha256'],
               commit=dict(path=str(root/'baseline'/tag/'commit.json'),bytes=1,sha256='a'*64),states={'SOURCE_NULL':node['keys']}))
    pinned_inventory=[v['commit'] for v in parts]+[dict(path=pp,bytes=1,sha256='b'*64) for pp in sorted(expected_output_paths(root,p))]
    b=dict(year=y,bucket=8,run_path=str(root),native_exit=0,pid=7,identity='0'*64,key_sha256=summary[y]['full_sha'],
       actual_keys=states,expected_keys=states,exact_planned_keys=True,plan=r['release']['batch_plan'],
       prepared_input=r['release']['prepared_manifest'],release=rr,output_pins=pinned_inventory,output_pinned_bytes=len(pinned_inventory),
       commits=parts,phase_keys={n:v['keys'] for n,v in p['phase_keys'].items()},states={'SOURCE_NULL':states})
    need(len(check_product(b,r,summary[y],y)[2])==summary[y]['parts'],'SYNTHETIC_PIN_JOIN')
    for key,value in [('native_exit',1),('year',2012),('run_path',str(root)+'_wrong'),('plan',{'sha256':'a'*64}),
                      ('exact_planned_keys',False),('output_pinned_bytes',0),('states',{'FINITE':states})]:
        try:check_product(dict(b,**{key:value}),r,summary[y],y)
        except ValueError:cases.append('product_negative_'+key)
        else:raise AssertionError(key)
    for x,lab in [(dict(b,output_pins=b['output_pins']+b['output_pins'][:1]),'duplicate_product_pin'),
                  (dict(b,commits=b['commits'][:-1]),'omitted_commit_pin'),
                  (dict(b,output_pins=b['output_pins'][:-1],output_pinned_bytes=b['output_pinned_bytes']-1),'omitted_required_output_pin')]:
        try:check_product(x,r,summary[y],y)
        except ValueError:cases.append(lab)
        else:raise AssertionError(lab)
    result=dict(status='PUBLIC_READY_NO_REAL_OUTPUT_READ',pid=os.getpid(),A86_negative_and_positive=ad,
        independent_year_pin_cases=cases,annual_metadata=summary,source_build_pins=bld,control_bytes=c.bytes+boot,
        peak_rss_bytes=rss(),read_inventory=c.events,real_B75_value_body_opens=0,A87_result_opens=0,A73_market_cache_reads=0,efficacy=0)
    with (H/'public_result.json').open('xb') as f:f.write(canonical(result)+b'\n')
    print(json.dumps({k:result[k] for k in ('status','pid','A86_negative_and_positive','independent_year_pin_cases','control_bytes','peak_rss_bytes')},ensure_ascii=False),flush=True)


if __name__=='__main__':main()
