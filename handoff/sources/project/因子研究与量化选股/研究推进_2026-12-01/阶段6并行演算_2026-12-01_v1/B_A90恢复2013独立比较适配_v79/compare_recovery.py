"""Narrow latest A89 runner binding over the unchanged B76 calculation audit."""
from collections import Counter
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import ast
import json
import os
import sys

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
A89=N/'A_MONTH61空历史单位修复_v89'
A90=N/'A_MONTH61桶08_2013恢复核算_v90'
B76=N/'B_A87逐年独立比较准备_v76'
B76_MAN='4d09f9ee4b0638c03dd68b281447cba82d11eaf068803cdcdb88f70adc3e9ad4'
A89_MAN='b7984749e460a1c249874670af36ff0fe21ff00c2c3644da7722818c4c509013'
READSET=CTL/'B79_A90恢复2013实际结果准读_v1.json'
READSET_SHA='9072e80df490d6a8c0c61bf90c3724eb49df4e666e491d054b5b0142ccc8600b'
NEW_REL='b9cef12bba4d7bd38d5ddab4fea089fd0a330a70a28ec6cf35efd090967d975e'
PRODUCT='83f791cd9f9642ca3169c526d21e4f23f394583ba149a769a77d91d438e6f8ba'
PACKAGE='666a3d135a8f0ca57d65a4d4a70184c9ad50adc951c86a9d148a8cf1212524d3'
TARGET=('201304',165896)
THIN='45889e184283d752360c3f891362c90b93756a88884fb56338297e9f4f154080'


def need(ok,reason):
    if not ok:raise ValueError(reason)


def read(path,hs):
    b=path.read_bytes();need(sha256(b).hexdigest()==hs,'VERSION_SHA:'+str(path));return b


def bootstrap():
    m=json.loads(read(B76/'delivery_manifest.json',B76_MAN))
    r=next(x for x in m['files'] if x['relative_path']=='annual_compare.py');p=B76/'annual_compare.py'
    b=read(p,r['sha256']);need(len(b)==r['bytes'],'B76_FROZEN_BYTES')
    v=ModuleType('_b79_reused_b76');v.__file__=str(p);sys.modules[v.__name__]=v
    exec(compile(b,str(p),'exec'),vars(v));return v


def controller_readset(c):
    d=c.json(READSET,READSET_SHA);item,=d['years'];rec=d['new_source_release']
    need(d['status']=='ROOT_APPROVED_EXACT_A90_A89_RECOVERY_YEAR_RESULT_READSET' and d['efficacy'] is False and
        item['year']==2013 and item['manifest']['path']==str(A90/'delivery_manifest.json') and item['manifest']['sha256']==PACKAGE and
        item['production_result']['path']==str(A90/'production_result.json') and item['production_result']['sha256']==PRODUCT and
        rec['path']==str(CTL/'A89桶08_2013空历史单位修复实际恢复放行_v1.json') and rec['sha256']==NEW_REL,'ONLY_PINNED_ONE_YEAR_READSET')
    return d,item,rec


def verify_release(v,orig,r,refs,launcher):
    need(r['year']==2013 and r['run_path']==str(A89/'run_bucket08_2013_a89') and r['launcher_sha256']==launcher==THIN and
         set(r['a89_unit_patch_members'])=={'supply_a89.py','scoped_a89.py'},'SPECIFIC_NEW_2013_RUN_AND_PATCH_PINS')
    for name,p in r['a89_unit_patch_members'].items():
        need({k:refs[name][k] for k in ('bytes','sha256','path')}==p and p['path']==str(A89/name),'A89_PATCH_MEMBER_PIN:'+name)
    old=orig['release']
    same=['batch_axis_code_sha256','batch_key_sha256','batch_plan','bucket','checkpoint_schema_version','expected_keys',
          'independent_expectations_sha256','independent_input_acceptance_sha256','prepared_manifest','profile',
          'released_phases','runtime_config_sha256','verifier_sha256','peak_rss_cap_bytes']
    need(all(r[k]==old[k] for k in same) and r['status']=='A89_FIXED_UNIT_EMPTY_HISTORY_2013_REAL_RETRY_RELEASED' and
        r['independent_expectations_ready']['sha256']==v.B75_READY and r['real_factor_execution_released'] is True and
        r['raw_original_price_reads']==0 and r['efficacy_started'] is False and r['stop_before_efficacy'] is True and
        r['failed_A87_run_preserved'] is True,'UNCHANGED_A85_B75_AND_RESOURCE_SCOPE')


def bind_source(v,original,c,ax):
    d,item,rr=controller_readset(c)
    declared,builds,summary,records=original(c,ax)
    refs=v.listed(c.json(A89/'delivery_manifest.json',A89_MAN),A89)
    r=c.json(Path(rr['path']),rr);orig=records[2013];launch=refs['thinrunner.py']['sha256']
    verify_release(v,orig,r,refs,launch)
    for name in ('thinrunner.py','supply_a89.py','scoped_a89.py','commit_guard.py','runtime_config.json','batch_axis.py'):
        c.get(A89/name,refs[name])
    need(all(refs[k]['sha256']==r[field] for k,field in [('commit_guard.py','verifier_sha256'),
         ('runtime_config.json','runtime_config_sha256'),('batch_axis.py','batch_axis_code_sha256')]),'FROZEN_A89_UNCHANGED_SUPPORT_BYTES')
    code=c.get(A89/'scoped_a89.py',refs['scoped_a89.py'])
    oldpin='8fc8f0a1ad98d45f60f19fec29d8ca42fb5de61511447ec0a98942c2f4752f8d'
    old=c.get(N/'B_准备上下文完整性修复_v49/scoped.py',oldpin)
    old_lines=old.decode().splitlines();new_lines=code.decode().splitlines()
    oldline="            return self.emit(sid,p,None,'SOURCE_NULL','NO_OBSERVED_INPUT_HISTORY',[],{})"
    new_lines[new_lines.index("            unit=self.prepared.api.code.month_units.sources[sid]['native_unit']"):
              new_lines.index("            unit=self.prepared.api.code.month_units.sources[sid]['native_unit']")+2]=[oldline]
    need(new_lines==old_lines and old_lines.count(oldline)==1,'A89_SCOPED_ONLY_EMPTY_HISTORY_UNIT_CHANGED')
    records[2013]=dict(orig,release=r,release_ref=rr)
    builds=dict(builds,checkpoint_launcher_sha256=launch)
    return declared,builds,summary,records,(orig,refs,item,rr)


def verify_product(v,original,c,item,record,summary,year):
    need(year==2013 and item['production_result']['sha256']==PRODUCT,'ONE_A90_RECOVERY_PRODUCT')
    p,bound=original(c,item,record,summary,year)
    need(p['runner_version_pins']['launcher_sha256']==record['release']['launcher_sha256'] and
         p['runner_version_pins']['patch_members']==record['release']['a89_unit_patch_members'] and p['pid']==32278 and
         len(bound[1])+len(bound[2])==248 and len(bound[2])==19,'A90_RESULT_EXACT_A89_ENGINE_AND_PATCH_PINS')
    return p,bound


def preflight(v,orig,origp):
    x,ax,boot=v.load_b72();c=ax.Control();refs,bld,summaries,records,extra=bind_source(v,orig,c,ax)
    previous,code,item,rr=extra;r=records[2013]['release'];t=records[2013]
    positives=verify_product(v,origp,c,item,t,summaries[2013],2013)
    want={k for k in t['profile']['sample'] if k[:2]==TARGET}
    need(len(want)==61 and len(positives[1][2])==19 and summaries[2013]['sample_keys']==1525,'FROZEN_B75_ALL_61_TARGETS_WITHOUT_RESELECT')
    cases=[]
    for name,changes in (('old_launcher',{'launcher_sha256':previous['release']['launcher_sha256']}),
                         ('old_output_root',{'run_path':previous['release']['run_path']}),('other_year',{'year':2014}),
                         ('old_oracle',{'independent_expectations_ready':{'sha256':'a'*64}}),
                         ('changed_plan',{'batch_plan':{'sha256':'f'*64}}),('missing_supply_patch',{'a89_unit_patch_members':{}}),
                         ('bad_scoped_patch',{'a89_unit_patch_members':dict(r['a89_unit_patch_members'],
                            **{'scoped_a89.py':dict(r['a89_unit_patch_members']['scoped_a89.py'],sha256='a'*64)})} )):
        try:verify_release(v,previous,dict(r,**changes),code,THIN)
        except ValueError:cases.append(name)
        else:raise AssertionError(name)
    out=dict(status='A89_NEW_VERSION_BINDING_PREFLIGHT_PASS',pid=os.getpid(),native_producer=positives[0]['pid'],
        new_release_sha256=rr['sha256'],A89_builds=bld,static_code_unit_change_only=True,
        structural_keys=summaries[2013]['full_keys'],independent_samples=1525,original_branch_targets_in_existing_sample=61,
        exact_output_pins=248,negative_cases=cases,typed_payload_opens=0,oracle_payload_opens=0,source_cache_opens=0,
        metered_controls=c.bytes+boot,inventory=c.events,efficacy=0)
    with (H/'preflight_result.json').open('xb') as f:f.write(v.canonical(out)+b'\n')
    print(json.dumps({k:v for k,v in out.items() if k!='inventory'}),flush=True)


def observe(v,bootstrap_original,target_rows):
    def boot():
        x,ax,b=bootstrap_original(); old_boot=x.bootstrap; old_audit=x.audit_batch
        def audit(year,plan,output,clock,geo,contracts,expected,nodes,index,modules,bld,profile):
            cmp=modules[0]; old=cmp.decode_bound
            def decoded(*a,**k):
                c,rows=old(*a,**k)
                for row in rows:
                    if (row['period_id'],row['native_security_id'])!=TARGET:continue
                    key=modules[2].key(row);e=expected[key]
                    target_rows.append(dict(key=key,state=row['state'],original_expected_state=e['state'],raw_value=row['raw_value'],
                       expected_raw_value=e['raw_value'],unit=row['unit_basis'],expected_unit=e['unit_basis'],reason=row.get('reason'),
                       expected_reason=e['reason'],latest_input_available_at=row['latest_input_available_at'],
                       expected_input_available_at=e['latest_input_available_at'],signal_at=row['signal_available_at'],
                       expected_signal_at=e['signal_available_at']))
                return c,rows
            cmp.decode_bound=decoded
            try:return old_audit(year,plan,output,clock,geo,contracts,expected,nodes,index,modules,bld,profile)
            finally:cmp.decode_bound=old
        x.audit_batch=audit
        return x,ax,b
    v.load_b72=boot


def main():
    v=bootstrap();source=v.source_controls;product=v.approved_product
    if sys.argv[1:] == ['--control-only']:
        preflight(v,source,product);return 0
    need(len(sys.argv)==2,'OUTDIR_FOR_RELEASED_2013')
    out=Path(sys.argv[1]);target=[]
    v.source_controls=lambda c,ax:bind_source(v,source,c,ax)[:4]
    v.approved_product=lambda *args:verify_product(v,product,*args)
    observe(v,v.load_b72,target)
    status=v.compare_released(READSET,READSET_SHA,out)
    why=Counter(t['reason'] for t in target);want=Counter(t['expected_reason'] for t in target)
    problems=[t['key'] for t in target if t['state']!=t['original_expected_state'] or t['state']!='SOURCE_NULL' or
              t['raw_value'] is not None or t['expected_raw_value'] is not None or t['unit']!=t['expected_unit'] or
              t['latest_input_available_at']!=t['expected_input_available_at'] or t['signal_at']!=t['expected_signal_at']]
    patched={tuple(t['key']) for t in target if t['reason']=='NO_OBSERVED_INPUT_HISTORY'}
    expected_patched={tuple(t['key']) for t in target if t['expected_reason']=='NO_OBSERVED_INPUT_HISTORY'}
    passed=status==0 and len(target)==len({tuple(t['key']) for t in target})==61 and not problems and len(patched)==47 and patched==expected_patched
    d=dict(status='PASS_EXISTING_B75_ALL_61_NULL_AND_47_UNIT_PATCH_ROWS' if passed else 'B79_A90_COMPARISON_FAILURE',
        targets=len(target),target=TARGET,within_existing_1525_B75_sample=True,exact_affected_unit_label_count=len(patched),
        raw_null_unit_time_mismatch_keys=problems,reason_count={str(k):v for k,v in why.items()},
        expected_reason_count={str(k):v for k,v in want.items()},target_observations=target,
        same_decode_buffer_observer=True,payload_reopens_for_target=0,base_comparator_exit=status)
    with (out/'original_no_history_independent.json').open('xb') as f:f.write(v.canonical(d)+b'\n')
    print(json.dumps({k:v for k,v in d.items() if k!='target_observations'}),flush=True)
    return 0 if passed else 1


if __name__=='__main__':raise SystemExit(main())
