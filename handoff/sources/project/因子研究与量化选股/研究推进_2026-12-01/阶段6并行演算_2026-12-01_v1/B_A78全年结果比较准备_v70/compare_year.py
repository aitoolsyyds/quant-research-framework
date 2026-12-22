"""Bounded A78 full-year comparison over frozen B69/B66 and B65 methods."""
from collections import Counter
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
import ast
import json
import sys

H=Path(__file__).resolve().parent
N=H.parent
B69=N/'B_A76上半年真实结果独立验收_v69'
B65=N/'B_首完整桶年独立核验准备_v65'
A78=N/'A_首桶核算资源修复_v78'
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
B69_PIN='3e4901ed7eaa78a88c02ad9a6f299635809dfa564f926c7cdc9c41b6a46a6040'
A78_PIN='4a5e7242ea8ee77625af346901475ff5c240e1efa3e9fc17121314e46186b3da'
EXPECT_PIN='73b36bad75f1ae05efb67845c0d9574bcd91c41d18996099483d9c66912fff11'
RELEASE='977b77aaf668a40d818b1b429a20b25f70d1dab8a30ed1ceaa8d181d4f0ee40d'
YEAR_SHA='6f5a2483e235ad46cf80c3ebe983491adcedb0ef541beac56355cdc1633d1cb6'
H1_SHA='be831d98c0c1f74ced8b9eab7b038e06290511869dede3c845aa17654c90776b'
SAMPLE_SHA='18b0c29796deef0c5d75e31042695b71d0579c565c36a115a897e044eeba56c3'
PROFILES={
    'A75':dict(commit_schema_version='A75_COMPLETE_NATIVE_MICROBATCH_CHECKPOINT_V2',
               commit_verifier_sha256='74db390804b63ea87801abf18edb460c1de1b9b060500960d82b7671b19b0696',
               checkpoint_launcher_sha256='e8c63db6cdd9bddde2cee4a516db67bf9f3503de5176b08bf48f95009af5bafa'),
    'A78':dict(commit_schema_version='A78_COMPLETE_NATIVE_MICROBATCH_CHECKPOINT_V3',
               commit_verifier_sha256='2e3b8bdf4fc4449c2f92c680eb082bd42f451f5ce3976fc204c1d5bd63853683',
               checkpoint_launcher_sha256='28bdf3a7c919fc6def6664fcbe854022537fd40fb061965ea7968329f8cd254f',
               checkpoint_runtime_config_sha256='fa6c68f4f342cea9a78778be010b9b19596e9daaaae07ad542398f06892b65fa')
}
ALLOWED_CHANGE=frozenset(('typed_supply_manifest_hash','commit_schema_version'))
PHASES={'H1':{f'2010{x:02d}' for x in range(1,7)},'H2':{f'2010{x:02d}' for x in range(7,13)}}


def need(ok,reason):
    if not ok:raise ValueError(reason)


def digest(b):return sha256(b).hexdigest()


def wire(x):return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def pin(p,sha,n=None):
    b=p.read_bytes()
    need((n is None or len(b)==n) and digest(b)==sha,'EXACT_CONTROL_PIN:'+str(p))
    return b


def member_list(m):
    group=m.get('files') or m['members']
    return group.values() if isinstance(group,dict) else group


def exact_module(label,p,b):
    spec=spec_from_file_location(label,p)
    mod=module_from_spec(spec)
    sys.modules[spec.name]=mod
    exec(compile(b,str(p),'exec'),vars(mod))
    return mod


def setup_control():
    m=json.loads(pin(B69/'delivery_manifest.json',B69_PIN))
    f=next(x for x in m['files'] if x['relative_path']=='compare_h1.py')
    p=B69/'compare_h1.py'
    body=pin(p,f['sha256'],f['bytes'])
    base=exact_module('_b70_frozen_b69',p,body)
    tree=ast.parse(body)
    ref,=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='reference_models']
    # Only extend the named date boundary in B69's frozen pure parser; the
    # calendar clocks, public CSV line semantics and FF3/RF roles are unchanged.
    bound=[n for n in ast.walk(ref) if isinstance(n,ast.Constant) and n.value=='2010-06']
    need(len(bound)==1,'SOLE_CALENDAR_MONTH_CAP_DIFF')
    bound[0].value='2010-12'
    env=vars(base).copy()
    exec(compile(ast.Module([ref],type_ignores=[]),str(p)+':reference_models_YEAR', 'exec'),env)
    a=json.loads(pin(A78/'delivery_manifest.json',A78_PIN,22952))
    pins={row['relative_path']:row for row in member_list(a)}
    cp=pins['A78_EXECUTION_CONTRACT.json']
    doc=json.loads(pin(A78/cp['relative_path'],cp['sha256'],cp['bytes']))
    req=doc['required_release_fields']
    control=json.loads(pin(CTL/'A78首完整桶年2GiB因子值实际核算放行_v1.json',RELEASE))
    need(all(control[k]==v for k,v in req.items()) and control['stop_before_efficacy'] is True
         and control['efficacy_started'] is False and doc['scope']['output_subdir']=='baseline'
         and req['a78_peak_rss_cap_bytes']==2147483648,'A78_EXACT_ADOPTED_RESOURCE_SCOPE')
    model=PROFILES['A78']
    need(req['a78_launcher_sha256']==model['checkpoint_launcher_sha256'] and
         req['a78_runtime_config_sha256']==model['checkpoint_runtime_config_sha256'] and
         req['a78_commit_verifier_sha256']==model['commit_verifier_sha256'] and
         req['a78_checkpoint_schema_version']==model['commit_schema_version'],'A78_COMMIT_CODE_BINDING')
    for name,key in [('thinrunner.py','checkpoint_launcher_sha256'),('commit_guard.py','commit_verifier_sha256'),
                     ('runtime_config.json','checkpoint_runtime_config_sha256')]:
        pin(A78/name,model[key],pins[name]['bytes'])
    return base,env['reference_models'],req


def year_axes():
    d=json.loads(pin(B65/'EXPECTED_READY.json',EXPECT_PIN))
    refs={x['relative_path']:x for x in d['files']}
    def pick(n):
        q=refs[n]
        return json.loads(pin(B65/n,q['sha256'],q['bytes']))
    keys=pick('expected_keys36844.json')
    sample=pick('prespecified_sample1464.json')['keys']
    frame=pick('benchmark_axes.json')
    full=set(map(tuple,keys))
    test=set(map(tuple,sample))
    h1={k for k in full if k[0] in PHASES['H1']}
    need(len(full)==len(keys)==36844 and digest(wire(keys))==YEAR_SHA and len(h1)==18666
         and digest(wire(sorted(h1)))==H1_SHA and len(test)==len(sample)==1464 and test<=full
         and digest(wire(sample))==SAMPLE_SHA and len({k for k in test if k[0] in PHASES['H1']})==732,
         'EXACT_B65_FULL_AND_NUMERIC_AXES')
    return dict(full=full,sample=test,h1=h1,axes=frame['monthly_axis'])


def check_commit(c,label,phase,sequence,identity,codec_version,node):
    expected_name=f'{phase}_{sequence:02d}'
    v=PROFILES[label]
    need(all(c.get(k)==value for k,value in v.items()) and c['identity']==identity
         and c['part']==expected_name and c['phase']==phase and c['codec_schema_version']==codec_version and
         c['no_intermediate_gzip'] is c['complete_wire_match'] is True and c['result_origin']=='REAL' and
         (c['keys'],c['key_sha256'])==(node['keys'],node['expected_canonical_key_sha256']),
         'EXACT_ADOPTED_RUNTIME_AND_MICROBATCH:'+expected_name)
    if label=='A75':
        need('checkpoint_runtime_config_sha256' not in c,'NO_A78_CKPT_IN_OLD_H1')


def compare_unchanged(old,new,base,b66,old_identity,new_identity):
    need(b66.key(old)==b66.key(new),'H1_REGRESSION_KEY')
    need(old['typed_supply_manifest_hash']==old_identity!=new_identity==new['typed_supply_manifest_hash']
         and old['commit_schema_version']==PROFILES['A75']['commit_schema_version']
         and new['commit_schema_version']==PROFILES['A78']['commit_schema_version'],
         'EXACT_MIGRATION_IDENTITY_BEFORE_EXCLUDING')
    before={k:v for k,v in old.items() if k not in ALLOWED_CHANGE}
    after={k:v for k,v in new.items() if k not in ALLOWED_CHANGE}
    fields=sorted(k for k in before.keys()|after.keys()
                  if k not in before or k not in after or base.wire(before[k])!=base.wire(after[k]))
    if b66.bits(old['raw_value'])!=b66.bits(new['raw_value']):
        fields.append('raw_value_binary64_bits')
    if base.wire(b66.ordered_wire(old))!=base.wire(b66.ordered_wire(new)):
        fields.append('ordered_dependency_wire')
    return fields


def pair_h1(old,new,base,b66,old_identity,new_identity):
    x={b66.key(r):r for r in old}
    y={b66.key(r):r for r in new}
    need(len(x)==len(old)==len(y)==len(new) and set(x)==set(y),'EXACT_FULL_PAIR_PART_KEYS')
    differences={}
    for k in sorted(x):
        fields=compare_unchanged(x[k],y[k],base,b66,old_identity,new_identity)
        if fields:
            differences[k]=dict(fields=fields,before_bits=b66.bits(x[k]['raw_value']),after_bits=b66.bits(y[k]['raw_value']),
                before_state=x[k]['state'],after_state=y[k]['state'],
                before_max_clock=x[k]['latest_input_available_at'],after_max_clock=y[k]['latest_input_available_at'])
    return len(x),differences


class Branch:
    """Only controller-bound evaluated parts, never a search under the run tree."""
    def __init__(self,root,layout,identity,members,commits,budget):
        self.root=Path(root)
        self.layout=layout
        self.identity=identity
        self.budget=budget
        self.approved={Path(x['path']):x for x in members}
        self.commits={Path(x['path']):x for x in commits}
        n=11 if layout=='committed' else 21
        need(layout in {'baseline','committed'} and len(members)==len(self.approved) and
             len(commits)==len(self.commits)==n,'EXACT_DELIVERY_DECLARATIONS')
        for p in self.approved:
            need(p.is_relative_to(self.root) and (p.parent==self.root/'native_coordinates'
                 or (p.parent.parent==self.root/layout and p.suffix=='.parquet')),'NO_UNAPPROVED_RESULT_BRANCH')
        for p in self.commits:
            need(p.parent.parent==self.root/layout and p.name=='commit.json','COMMIT_BRANCH_SCOPE')
        self.read=set()

    def get(self,p,role):
        p=Path(p)
        need(p not in self.read,'EXACT_PART_MEMBER_ONCE')
        if role=='control':
            ref=self.commits[p]
        else:
            ref=self.approved[p]
        self.read.add(p)
        return self.budget.get(p,ref,role)

    def arrow(self,n):
        self.budget.arrow(n)

    def check_all_used(self):
        need(self.read==self.approved.keys()|self.commits.keys(),'EXACT_NO_EXTRA_OR_OMITTED_APPROVED_MEMBER')


def decode_bound(branch,label,phase,node,keys,b66,codec,geometry,sidecars):
    part=f'{phase}_{node["sequence"]:02d}'
    folder=branch.root/branch.layout/part
    c=json.loads(branch.get(folder/'commit.json','control'))
    check_commit(c,label,phase,node['sequence'],branch.identity,codec.VERSION,node)
    need(len(keys)==node['keys'] and digest(wire(sorted(keys)))==node['expected_canonical_key_sha256'],
         'INDEPENDENT_POINTED_SCOPE:'+part)
    rows=b66.decode_part(c,folder,branch.root,codec,geometry,branch,sidecars,keys,'REAL')
    for entry in c['coordinate_pins']:
        path=Path(entry['path']).with_suffix('.json')
        if path not in branch.read:
            need(json.loads(branch.get(path,'current_payload'))==entry,'COORDINATE_PIN_MARKER:'+path.name)
    counts=Counter(r['state'] for r in rows)
    need(dict(counts)==c['states'],'ACTUAL_CODEC_PER_PART_STATE_COUNTS')
    return c,rows


def audit_bound_year(base,b66,core,codec,geometry,scope,axes,current,old,contracts,clock_models,
                     expected,nodes,index):
    """Call with exact inventories after the specific A78 result comparison release."""
    need(current.layout=='baseline' and old.layout=='committed' and current.identity!=old.identity,
         'EXACT_A78_VS_A76_RUN_LAYOUT')
    keys=axes['full']
    need(expected.keys()==axes['sample'],'1464_FROZEN_SAMPLE_KEYS_REQUIRED')
    need(len(scope['phase_keys']['H1']['microbatches'])==11 and
         len(scope['phase_keys']['H2']['microbatches'])==10,'EXACT_21_POINTED_BATCHES')
    limits={n:max(scope['exact_scope']['scheduled_clocks'][p]['observation_endpoint']
               for p,ns in scope['exact_scope']['membership'].items() if n in ns)
            for n in scope['exact_scope']['native_ids']}
    evaluator=b66.ResultComparison(keys,axes['axes'],contracts,origin='REAL',run_identity=current.identity)
    wire_counts=Counter()
    independent=base.independent_codec(codec,wire_counts)
    clocks=base.LeafClock(geometry,clock_models,b66)
    added_coordinates=set()
    new_sidecars={}
    old_sidecars={}
    states,expected_status,actual_sample_status=Counter(),Counter(),Counter()
    structural_diff={}
    sample_diff={}
    old_h1_diff={}
    tested=set()
    observed=set()
    matched_h1=0
    max_error=0.
    exact_bits=0
    receipts=[]
    for phase,periods in PHASES.items():
        prior_owners=set()
        for nd in scope['phase_keys'][phase]['microbatches']:
            natives=set(nd['native_ids'])
            need(not prior_owners.intersection(natives),'NATIVE_MICROBATCH_DISJOINT_WITHIN_PHASE')
            prior_owners.update(natives)
            wanted={k for k in keys if k[0] in periods and k[1] in natives}
            c,new=decode_bound(current,'A78',phase,nd,wanted,b66,independent,geometry,new_sidecars)
            if phase=='H1':
                _,original=decode_bound(old,'A75',phase,nd,wanted,b66,codec,geometry,old_sidecars)
                count,delta=pair_h1(original,new,base,b66,old.identity,current.identity)
                matched_h1+=count
                old_h1_diff.update(delta)
                old_sidecars.clear()
                del original
            for binding in c['coordinate_pins']:
                pp=Path(binding['path'])
                if pp not in added_coordinates:
                    n=int(pp.stem)
                    clocks.add(new_sidecars[pp][2],n,limits[n])
                    added_coordinates.add(pp)
            for row in new:
                k=b66.key(row)
                need(k not in observed,'NO_DUPLICATE_FULL_YEAR_KEYS')
                observed.add(k)
                states[row['state']]+=1
                issues=[]
                try:
                    evaluator.add(row)
                    need(row['source_file_id']==base.RTC['source_file_id']
                         and row['source_snapshot_id']==base.RTC['source_snapshot_id']
                         and row['scope_profile']==core.SCOPE and row['physical_locator_convention']==core.SUFFIX
                         and row['assumed_model_id']==core.MODE and row['qualification_model_id']==core.QUAL
                         and row['commit_schema_version']==PROFILES['A78']['commit_schema_version']
                         and all(row.get(f) is None for f in ('actual_published_available_at',
                             'actual_qualification_published_at','actual_historical_publication_at',
                             'actual_historical_available_at')),'EXACT_SCOPE_SNAPSHOT_ROLE')
                    if k[2] in core.RF_NAMES:
                        need(row.get('FF3_is_boolean_only') is True
                             and row.get('RF_role')=='JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609',
                             'BOUND_RF_FF3_REFERENCE_ROLES')
                    else:
                        need(row.get('input_role_units')==contracts[k[2]]['input_fields'],'FROZEN_INPUT_ROLE_UNITS')
                except (ValueError,KeyError,TypeError) as error:
                    issues.append(dict(kind='structure',detail=str(error)))
                try:
                    t=clocks.audit(row)
                    if t!=b66.clock(row['latest_input_available_at']):
                        issues.append(dict(kind='max_modeled_clock',expected=t.isoformat() if t else None,
                                           emitted=row['latest_input_available_at']))
                except (ValueError,KeyError,TypeError) as error:
                    issues.append(dict(kind='leaf_clock',detail=str(error)))
                if issues:
                    structural_diff[k]=issues
                if k in expected:
                    e=expected[k]
                    need(k not in tested,'SAMPLE_DUPLICATE')
                    tested.add(k)
                    expected_status[e['state']]+=1
                    actual_sample_status[row['state']]+=1
                    if e['state']==row['state']=='FINITE':
                        max_error=max(max_error,abs(row['raw_value']-e['raw_value']))
                        exact_bits+=b66.bits(row['raw_value'])==e['raw_float64_bits']
                    try:
                        bad,details=core.compare_row(row,e,index,nodes,base.RTC,current.identity)
                    except (ValueError,KeyError,TypeError) as error:
                        bad=['LOW_LEVEL_EXPECTED_COMPARISON_ERROR']
                        details={'error':str(error),'raw_tolerance_match':core.numeric_equal(row['raw_value'],e['raw_value'])}
                    if bad:
                        sample_diff[k]=dict(fields=bad,details=details,actual=row['raw_value'],expected=e['raw_value'],
                             actual_state=row['state'],expected_state=e['state'])
            receipts.append(dict(part=c['part'],keys=len(new),plain_wire_sha=c['plain_sha256'],states=c['states']))
            del new
            print(f'B70 {c["part"]}: full={len(observed)} numeric={len(tested)} old_H1={matched_h1}',flush=True)
    need(observed==keys and len(observed)==36844 and tested==axes['sample'] and len(tested)==1464
         and matched_h1==18666 and wire_counts['typed_rows']==36844,'COMPLETE_FULL_SCOPE_VALIDATION')
    old.check_all_used()
    current.check_all_used()
    # JSON-safe, report exact differences and keep B65 untouched.
    pack=lambda m:[dict(key=k,comparison=v) for k,v in sorted(m.items())]
    return dict(keys=len(observed),numerical_keys=len(tested),A76_H1_paired_keys=matched_h1,
      state_counts=dict(states),sample_expected_states=dict(expected_status),sample_actual_states=dict(actual_sample_status),
      maximum_sample_absolute_error=max_error,sample_binary64_exact_count=exact_bits,
      structural=pack(structural_diff),sample=pack(sample_diff),A76_H1_differences=pack(old_h1_diff),
      independent_typed_ordered_wire=dict(wire_counts),independent_model_clocks=dict(clocks.counts),
      part_receipts=receipts)


class OutputReadBudget:
    def __init__(self,encoded_cap,arrow_cap,rss_cap,rss):
        self.caps={'current_payload':encoded_cap,'control':64*2**20,'arrow':arrow_cap}
        self.rss_cap=rss_cap
        self.rss=rss
        self.counts=Counter()
        self.events=[]
        self.opened=set()

    def get(self,p,ref,role):
        need(role in {'current_payload','control'} and p.is_absolute() and p.resolve()==p
             and p not in self.opened and str(p)==ref['path'],'EXACT_RESULT_READ_DECLARATION')
        before=p.stat()
        n=ref['bytes']
        need(n==before.st_size and self.counts[role]+n<=self.caps[role]
             and self.rss()<self.rss_cap,'OUTPUT_ENCODED_READ_BUDGET')
        self.opened.add(p)
        raw=p.read_bytes()
        self.counts[role]+=len(raw)
        h=digest(raw)
        self.events.append(dict(path=str(p),bytes=len(raw),sha256=h,role=role,opens=1))
        after=p.stat()
        imm=lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)
        need(len(raw)==n and h==ref['sha256'] and imm(before)==imm(after),'RESULT_BUFFER_PIN_OR_DRIFT')
        return raw

    def arrow(self,n):
        self.counts['arrow']+=n
        need(self.counts['arrow']<=self.caps['arrow'] and self.rss()<self.rss_cap,'RESULT_ARROW_OR_RSS_LIMIT')
