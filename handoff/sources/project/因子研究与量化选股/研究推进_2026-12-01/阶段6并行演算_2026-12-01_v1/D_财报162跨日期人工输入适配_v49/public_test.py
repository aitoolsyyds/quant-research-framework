"""New artificial inputs, literal reference values, boundary tests and bounded read audit."""
from collections import Counter
from copy import deepcopy
from datetime import datetime
from fractions import Fraction as F
from pathlib import Path
import gzip
import hashlib
import json
import os
import resource
import sys

sys.dont_write_bytecode = True
H = Path(__file__).resolve().parent
B = H.parent
ROOT = H.parents[3]
CONTROL = ROOT/'因子研究与量化选股/中控/新中控接手_2026-12-01'
AUDIT = B/'B_正式范围八类最小适配审计_v47'
D31 = B/'D_财报155上下文缺失与合并修复_v31'
D32 = B/'D_有符号角色七项共享上下文_v32'
B36 = B/'B_REAL财报162共享接入_v36'
B43 = B/'B_财报162输出单位边界_v43'
read_ledger = {}
allowed = set()
CAP = 64*1024**2
used = 0
denied = []
def hook(event, args):
    global used
    if event != 'open' or not isinstance(args[0], (str, os.PathLike)):
        return
    path = Path(args[0]).resolve()
    if not path.is_relative_to(ROOT) or path.is_relative_to(H):
        return
    if path not in allowed:
        # Python may probe bytecode siblings before reading approved modules.
        if path.suffix == '.pyc' and not path.exists():
            return
        # Packages from the already installed project environment are not input contracts.
        if path.is_relative_to(ROOT/'.venv-qlib'):
            return
        denied.append(str(path))
        raise PermissionError('UNDECLARED_LOCAL_READ:'+str(path))
    size = path.stat().st_size
    if used+size > CAP:
        raise ValueError('CONTROL_READ_CAP_BEFORE_OPEN')
    used += size
    count, previous = read_ledger.get(str(path), (0,0))
    read_ledger[str(path)] = (count+1, previous+size)
def permit(*paths):
    allowed.update(Path(p).resolve() for p in paths)
permit(CONTROL/'正式样本计算共用规则_v1.json', CONTROL/'正式样本计算范围_v1.json',
       CONTROL/'当前计算验收版本.json', AUDIT/'family_audit.json', AUDIT/'source_index527.json',
       B36/'bridge.py', B36/'public_metadata_checkpoint/index.json',
       D31/'fiscal_context.py', D31/'specs.json', D31/'input_manifest.json',
       D32/'specs.json', D32/'input_manifest.json', B43/'unit_mapping.json')
sys.addaudithook(hook)
pins={}
def control(path):
    raw=path.read_bytes()
    pins[str(path)]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}
    return json.loads(raw)

common=control(CONTROL/'正式样本计算共用规则_v1.json')
scope=control(CONTROL/'正式样本计算范围_v1.json')
current=control(CONTROL/'当前计算验收版本.json')
fixed_api=Path(current['api']);permit(fixed_api)
assert hashlib.sha256(fixed_api.read_bytes()).hexdigest()==current['api_sha256']
audit=control(AUDIT/'family_audit.json')
fiscal=next(x for x in audit['families'] if x['family']=='FISCAL162')
source_index=control(AUDIT/'source_index527.json')
index=[r for r in source_index['rows'] if r['family']=='FISCAL162']
source_manifest={}
for folder in (D31,D32):
    source_manifest.update({x['path']:x for x in control(folder/'input_manifest.json')['files']})
permit(*source_manifest)
checkpoints=control(B36/'public_metadata_checkpoint/index.json')
permit(*(x['local_path'] for x in checkpoints))
spec32=control(D32/'specs.json')
permit(*(spec32[k]['path'] for k in ['source_contract','adoption','base_entry']))
import adapter as a
import fixture as f
assert set(a.SOURCES)=={r['source_id'] for r in index}==set(fiscal['source_ids'])
assert len(index)==162 and scope['native_definitions']==527 and not scope['fullproduction_released']
assert common['effect_tests_started'] is False
checks=[]
def ck(label, condition):
    assert condition,label
    checks.append(label)
def rejects(label, call, word):
    try:call()
    except ValueError as exc:ck(label,word in str(exc))
    else:raise AssertionError(label)
def key(r):return r['source_id'],r['security_id'],r['period_id']
def bykey(rows):return {key(r):r for r in rows}
doc=f.panel()
qs=f.requests()
body=a.digest(doc)
rows,receipt=a.calculate(doc,qs,expected_input_sha256=body)
ref=bykey(rows)
ck('two new dates x two native-scoped artificial entities x exact162', len(rows)==len(ref)==648 and set(ref)=={key(q) for q in qs})
ck('stable types and actual publication null',all(
 r['origin']=='ARTIFICIAL' and r['actual_published_at']is None and r['actual_available_at']is None
 and 'score'not in r and (type(r['raw_value'])is F if r['state']=='FINITE' else r['raw_value']is None)
 for r in rows))
ck('native currencies and actual publication kept distinct', {r['native_reporting_currency']for r in rows}=={'USD','CAD'})
ck('dependency clocks gate finite',all(r['latest_input_available_at'] is None or
    a.D31.aware(r['latest_input_available_at'])<=a.D31.aware(r['signal_available_at'])
    for r in rows if r['state']=='FINITE'))
ck('true NULL and held kept', {'FINITE','SOURCE_NULL','HELD'} <= {r['state'] for r in rows})
ck('B43 accepted output contract',all(r['unit_basis']==a.UNITS[r['source_id']]['output_unit']
    and r['raw_kind']=='rational_exact' for r in rows))
ck('four shared contexts reuse dependency cells',receipt['contexts']==4 and receipt['field_projection_memos']<648)
literals={
 (f.CASH,f.IDS[0],'202112'):F(24,160), (f.CASH,f.IDS[0],'202212'):F(25,169),
 (f.CASH,f.IDS[1],'202212'):F(27,179), (f.OP,f.IDS[0],'202112'):F(17+20+11+14,160),
 (f.OP,f.IDS[0],'202212'):F(62,169), (f.GROSS,f.IDS[0],'202112'):F(92-47,148),
 (f.GROSS,f.IDS[1],'202212'):F(96-47,167), (f.QGROSS,f.IDS[0],'202112'):F(45,160),
 (f.GROWTH,f.IDS[0],'202112'):F(157,148)-1, (f.GROWTH,f.IDS[0],'202212'):F(166,157)-1,
}
for k,expected in literals.items():ck('literal '+str(k),ref[k]['raw_value']==expected)
ck('independent 4Q missing physical quarter is held', ref[f.OP,f.IDS[1],'202212']['state']=='HELD'
   and 'STRICT_FOUR_QUARTER' in ref[f.OP,f.IDS[1],'202212']['reason'])
ck('unknown RD cannot be the true source NULL zero branch', 'HELD_UNKNOWN:rnd' in ref[f.OP,f.IDS[1],'202112']['reason'])
ck('membership clock evidenced separately from numeric fields', any(
 r['requested_field']=='ROW_MEMBERSHIP_ONLY' and r['field'] is None
    for x in rows for r in x['used'] if r.get('requested_field')=='ROW_MEMBERSHIP_ONLY'))

def get(doc, name=f.CASH, period='202212', signal='2023-01-04T21:00:00+00:00'):
    return a.calculate(doc,f.requests(((period,signal),),f.IDS[:1],(name,)))[0][0]
changed=deepcopy(doc)
cell=f.cell(changed,f.IDS[0],'ARQ','2022-06-30','cashneq')
bad=f.revise(changed,cell,'2022-11-01','bad','REJECTED_QUALITY',None)
res=get(changed)
ck('latest bad filing keeps tombstone and source locator',res['state']=='HELD' and res['raw_value']is None and
   any(bad['locator'] in rr['source_ref']['version_locators'] for rr in res['used'] if rr['field']=='cashneq'))
ck('revision not visible before its availability', get(changed,signal='2022-11-01T21:00:00+00:00',
       period='202211')['raw_value']==F(25,169))
f.revise(changed,cell,'2022-11-01','conflict','VALID','99')
res=get(changed)
ck('same filing day conflict cannot pick a good or older vintage', res['state']=='HELD' and any(
  rr['source_ref'].get('selection_reason')=='AMBIGUOUS_LATEST_FILING' for rr in res['used']))
unclock=deepcopy(doc)
f.revise(unclock,f.cell(unclock,f.IDS[0],'ARQ','2022-06-30','cashneq'),'2022-11-07',
         'unknown_stamp','HELD_UNKNOWN',None,unclocked=True)
ck('known clockless latest cannot roll back',get(unclock)['state']=='HELD')
weekend=deepcopy(doc)
q=f.cell(weekend,f.IDS[0],'ARQ','2022-06-30','cashneq')
early=f.revise(weekend,q,'2022-10-20','older_filing_later_arrival','VALID','98')
early['available_at']='2022-12-05T21:00:00+00:00'
f.revise(weekend,q,'2022-11-07','later_filing','VALID','34')
ck('eligible revisions ordered by filing date not arrival timestamp',get(weekend)['raw_value']==F(34,169))

noticed=deepcopy(doc)
q=f.cell(noticed,f.IDS[0],'ARQ','2022-06-30','cashneq')
fix=f.revise(noticed,q,'2023-01-03','correction','VALID','41')
n={k:q[k] for k in ('security_id','dimension','reportperiod','field')}
noticed['notices'].append(dict(n,available_at='2022-11-10T21:00:00+00:00',
       locator='ARTIFICIAL:NOTICE_CASH',resolution_locator=fix['locator']))
affected=get(noticed,signal='2023-01-03T21:00:00+00:00')
ck('active field notice isolates affected use', affected['state']=='HELD' and any(
 'ARTIFICIAL:NOTICE_CASH' in rr['source_ref'].get('notice_locators',[]) for rr in affected['used']))
ck('notice does not spill into unrelated source',get(noticed,f.OP)==ref[f.OP,f.IDS[0],'202212'])
ck('pinned correction first usable on clock and after notice',get(noticed)['raw_value']==F(41,169))
broken=deepcopy(noticed);broken['notices'][0]['resolution_locator']='alien'
rejects('notice correction must link one exact field vintage',lambda:get(broken),'EXACT_LATER_CORRECTION')

mixed=deepcopy(doc)
# Remove the newer Q3 report only in this isolated field-carry fixture. In the
# complete main panel the Q3 report validly supersedes Q2 in the December grid.
for name in ('reports','vintages'):
    mixed[name]=[x for x in mixed[name] if not
        (x['security_id']==f.IDS[0] and x['dimension']=='ARQ' and x['reportperiod']=='2022-09-30')]
v=f.cell(mixed,f.IDS[0],'ARQ','2022-06-30','assets')
f.revise(mixed,v,'2022-10-17','later_field','VALID','179')
# B36 assigns each field's carry from its own filing. The later assets cell is in Dec.
p=a._prepare(mixed,None);ctx=a.Context(p,f.IDS[0],a.D31.aware(f.PERIODS[1][1]))
s=a.B36.SPECS[f.QGROSS];mod,_=a.D31.components(s)
selected=ctx.select(s['source_entry']['numeric_fields'])
target=a.D31.target_month('202212')
grid=ctx._osap_grids(s,mod,selected,ctx.sid,target)['ARQ']
ck('actual B36 mixed filing cell clocks stay field-local',grid[target-3]['revenue'].value==F(86)
    and grid[target-3]['assets'].status=='CACHE_GAP' and grid[target]['assets'].value==F(179))
q=selected['ARQ','2022-06-30']['field_cells']
ck('mixed cell native clocks remain different',q['assets']['knowledge_at']!=q['revenue']['knowledge_at'])

badunit=deepcopy(doc);badunit['field_units']['ebitda']['consumer_scale_power10']=6
ck('irrelevant field unit has no effect', get(badunit)==ref[f.CASH,f.IDS[0],'202212'])
ck('required unit mismatch local rejected', get(badunit,f.OP)['state']=='REJECTED')
latest=deepcopy(doc)
q=f.cell(latest,f.IDS[0],'ARQ','2022-06-30','ebitda')
f.revise(latest,q,'2023-01-02','irrelevant','VALID','999')
ck('irrelevant late field cannot move membership clock', get(latest)==ref[f.CASH,f.IDS[0],'202212'])

def truncate_at(panel, cut):
    cut=a.D31.aware(cut)
    return dict(panel, reports=[x for x in panel['reports'] if a.D31.aware(x['known_at'])<=cut],
       vintages=[x for x in panel['vintages'] if a.D31.aware(x['known_at'])<=cut])
earlier=truncate_at(doc,f.PERIODS[0][1])
old=a.calculate(earlier,f.requests(f.PERIODS[:1]))[0]
ck('all 324 first-date keys identical when future reports and vintages appended',
    all(ref[key(x)]==x for x in old) and len(old)==324)
ck('future append changes immutable packet hash only at evidence level',a.digest(earlier)!=body)
pieces=[]
for i in range(0,len(qs),147):
    pieces += a.calculate(doc,qs[i:i+147],expected_input_sha256=body)[0]
ck('all 648 rows exact invariant under request partition',pieces==rows)
shuffled=deepcopy(doc);shuffled['reports'].reverse();shuffled['vintages'].reverse()
ck('order of supplied vintage rows does not choose a value', a.calculate(shuffled,qs)[0]==rows)
replaced=deepcopy(doc);f.cell(replaced,f.IDS[0],'ARQ','2022-06-30','cashneq')['value']='91'
rejects('replacement input rejected under original digest before reuse',
        lambda:a.calculate(replaced,qs[:1],expected_input_sha256=body),'SUPPLIED_INPUT_DIGEST_MISMATCH')
ck('unpinned new packet rederives cache instead of returning stale result',get(replaced)['raw_value']==F(91,169))
forged=dict(doc,prepared_index={'invented':True})
rejects('caller cannot inject prepared index',lambda:a.calculate(forged,qs[:1]),'EXACT_SUPPLIED_SCHEMA')
try:p.vintages[(f.IDS[0],'ARQ','2022-06-30','assets')]=()
except TypeError:checks.append('derived vintage index cannot be replaced')
else:raise AssertionError('mutable index')
bad_entity=deepcopy(doc);bad_entity['vintages'][0]['currency']='EUR'
rejects('mixed currency invalid within same entity',lambda:a.calculate(bad_entity,qs[:1]),'CROSS_ENTITY_CURRENCY')
rejects('exact duplicate outputs rejected',lambda:a.calculate(doc,[qs[0],qs[0]]),'EXACT_UNIQUE')
rejects('no fake REAL origin',lambda:a.calculate(dict(doc,origin='REAL'),qs[:1]),'ARTIFICIAL_NATIVE')

def write(name,obj):
    with (H/name).open('x',encoding='utf-8') as out:
        json.dump(obj,out,ensure_ascii=False,indent=2,default=str)
        out.write('\n')
def zipped(name,obj):
    raw=json.dumps(obj,ensure_ascii=False,separators=(',',':'),default=str).encode()
    with (H/name).open('xb') as out:out.write(gzip.compress(raw,mtime=0))
zipped('artificial_fixture.json.gz', doc)
zipped('artificial_result_rows.json.gz', rows)
write('literal_expectations.json',[dict(source_id=k[0],security_id=k[1],period_id=k[2],
      numerator=v.numerator,denominator=v.denominator) for k,v in literals.items()])
write('input_code_evidence.json',dict(control_pins=pins, B36_public_verified=a.B36.PUBLIC_READS,
    B36_fiscal_audit=fiscal, audited_sources=index, covered_fixed_B46_sha256=current['api_sha256']))
write('public_result.json',dict(status='PASS_ARTIFICIAL_162_MULTIDATE_ONLY',PID=os.getpid(), terminal_exit_required=True,
  source_count=162,rows=len(rows),states=dict(Counter(r['state']for r in rows)),checks=checks,
  receipt=receipt,read_definition='Logical full-file project control opens during final test, not OS physical I/O',
  logical_read_bytes=used,read_ledger=read_ledger,unlisted_reads=denied,real_payload_reads=0,
  old_value_reads=0,efficacy_calls=0,RSS_peak_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
  runtime=datetime.now().astimezone().isoformat()))
print(json.dumps(dict(PID=os.getpid(),checks=len(checks),rows=len(rows),states=dict(Counter(r['state']for r in rows)),
  final_test_control_bytes=used,real_payload_reads=0)))
