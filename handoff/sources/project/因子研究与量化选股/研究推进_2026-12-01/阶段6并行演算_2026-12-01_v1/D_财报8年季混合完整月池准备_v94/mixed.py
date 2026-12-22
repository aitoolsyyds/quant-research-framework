"""D94 public adapter to the same prepared loader and eight existing V9.2 operators."""
import ast
from collections import Counter,defaultdict
import hashlib
import json
from pathlib import Path
from types import ModuleType,SimpleNamespace

H=Path(__file__).resolve().parent
B=H.parent
D92=B/'D_财报28完整月池演算准备_v92'
D93=B/'D_财报28完整月池原生执行包装_v93'
D89=B/'D_财报162正式计算扩展排程_v89'
V9=B/'D_OSAP季度混合算子_v9'


def need(ok,why):
    if not ok:
        raise ValueError(why)


def pin(p,sha=None):
    raw=p.read_bytes()
    out=dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    need(sha is None or out['sha256']==sha,'D94_PIN_DRIFT')
    return out,raw


def bound(p):
    now,raw=pin(Path(p['path']),p['sha256'])
    need(now==p,'D94_EXACT_PIN')
    return raw


def imports():
    a,raw=pin(D92/'delivery_manifest.json','b346a1a1abaf1471547da6b7e07fa7682c8f3bebd6ce8cb42a1b601f9aa7788f')
    m=json.loads(raw)['members']
    p=m['runner.py'];src=bound(p).decode()
    frozen=ModuleType('_d94_D92')
    frozen.__file__=p['path']
    exec(compile(src,p['path'],'exec'),frozen.__dict__)
    v,raw=pin(D93/'delivery_manifest.json','0260463a2323e7d14bacf538acf1c788fdf0ca8f41d1e792611b5c7e5663e465')
    pp=json.loads(raw)['members']['run_buckets.py']
    bucket=ModuleType('_d94_D93')
    bucket.__file__=pp['path']
    exec(compile(bound(pp),pp['path'],'exec'),bucket.__dict__)
    ns=dict(frozen.__dict__)
    tree=ast.parse(src)
    edits={
      'stack':{"list(s['dimensions'])==['ARY']":"list(s['dimensions'])==card['dimensions']"},
      'load_part':{
        """        if k['d90_selection_state']=='PRESERVED_ARQ':
            continue
""":"",
        "('PRESERVED_ARY','PRESERVED_KEY_CONFLICT','PRESERVED_UNKNOWN_DIMENSION')":
        "('PRESERVED_ARY','PRESERVED_ARQ','PRESERVED_KEY_CONFLICT','PRESERVED_UNKNOWN_DIMENSION')"},
      'load_pool':{"if dim=='ARY':":"if dim in ('ARY','ARQ'):",
                   "if not any(d=='ARY' for d,p in keys):":"if not keys:"}}
    for name,changes in edits.items():
        node,=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name==name]
        text=ast.get_source_segment(src,node)
        for old,new in changes.items():
            need(text.count(old)==1,'D94_FROZEN_D92_EXACT_REPLACEMENT')
            text=text.replace(old,new)
        exec(compile(text,p['path']+':D94_DIMENSION_BINDING','exec'),ns)
    return frozen,bucket,ns,a,v


def setup():
    frozen,bucket,ns,d92,d93=imports()
    _,raw=pin(D89/'delivery_manifest.json','57f054f90446f8c654d6f11fcab0ab2a3dd1dda309695da76666e20e4a9342e5')
    d89=json.loads(raw)['members']
    _,raw=pin(D92/'delivery_manifest.json',d92['sha256'])
    old=json.loads(raw)['members']['execution_plan.json']
    plan=json.loads(bound(old))
    x=json.loads(bound(d89['fiscal162_sources.json']))['all_162_individual_rows']
    cards=[z for z in x if z['group']=='B_OSAP_MIXED_QUARTER']
    need(len(cards)==8 and all(z['dimensions']==['ARY','ARQ'] and not z['strict_four_quarters'] for z in cards),
         'D94_TRACE_EXACT_8_FULL_DEFINITIONS')
    ids=[z['source_id'] for z in cards]
    nums=sorted({f for z in cards for f in z['effective_numeric_fields']+z['additional_validated_preparation_fields']})
    need(nums==['assets','cor','revenue','rnd','sgna','taxexp'],'D94_EXACT_6_NUMERIC_FIELDS')
    plan=dict(plan,sources=ids,operator_cards=cards,numeric_fields=nums,expected_keys=20720,
              status='D94_PUBLIC_PLAN_PREPARED_BODY_NOT_RELEASED')
    need(len(plan['targets'])==2590 and plan['period']=='202012' and
        plan['decision_at']=='2021-01-04T21:00:01+00:00' and
        plan['prepared_reads']['max_files']==709 and plan['prepared_reads']['full_prepared_file_bytes']==350760923,
        'D94_SAME_FULL_POOL_SCOPE')
    contract,raw=pin(V9/'batch_contract_v9_2.json','ce599d8ce9553a21d2bc3f88027dc1e1e39f65fdfce9dbe6cf10a2bcd03a8155')
    old9=json.loads(raw)
    source9={r['source_id']:r for r in old9['sources']}
    need(set(source9)==set(ids),'D94_V9_SOURCE_SET')
    need(old9['operator']==cards[0]['formula_operator_pin'] and
         old9['panel']==cards[0]['formula_context_pin'],'D94_EXACT_V9_SOURCE_COMPONENTS')
    pins=dict(D92_manifest=d92,D93_manifest=d93,D92_plan=old,D89_source_inventory=d89['fiscal162_sources.json'],
              V9_exact_contract=contract,operator=old9['operator'],panel=old9['panel'])
    return SimpleNamespace(d92=frozen,bucket=bucket,ns=ns,plan=plan,pins=pins)


def quarter_context(native,d51,original):
    Base=original(native,d51)
    month=d51.base.D31.month
    class Context(Base):
        def _osap(self,spec,mod,op,entry,selected,sid,t):
            if entry['name']!='ChTax':
                return super()._osap(spec,mod,op,entry,selected,sid,t)
            native_ctx=self
            class MembershipPanel(mod.QuarterPanel):
                def require_row(self,dimension):
                    if dimension!='ARY':
                        return super().require_row(dimension)
                    current=[m for m in native_ctx.catalog if m['dimension']=='ARY'
                             and month(m['reportperiod'])+6<=t<=month(m['reportperiod'])+17]
                    if not current or t not in self.ygrid:
                        raise mod.Issue('MISSING_CURRENT_ARY_MODEL_ROW')
                    r=max(current,key=lambda m:m['reportperiod'])
                    if not r['clock_bound']:
                        raise mod.Issue('HELD_UNPROVED_CURRENT_ARY_REPORT_MEMBERSHIP_CLOCK')
                    rp=r['reportperiod']
                    at=month(rp)+6
                    self.used.append(dict(source_ref=dict(namespace='D94_CURRENT_ARY_REPORT_MEMBERSHIP',
                         input_origin=native_ctx.origin,locator=r['locator'],version_ordinals=r['report_evidence_ordinals']),
                         reportperiod=rp,dimension='ARY',requested_field='ROW_MEMBERSHIP_ONLY',field=None,
                         requested_dimension='ARY',requested_calendar_lag=0,native_assumed_available_at=r['known_at'],
                         model_anchor_next_session_close=native_ctx.model(at,'MONTH_START')))
                    self.branches.append('CURRENT_ARY_ROW_MEMBERSHIP_REQUIRED')
            scoped=SimpleNamespace(**(vars(mod)|{'QuarterPanel':MembershipPanel}))
            return super()._osap(spec,scoped,op,entry,selected,sid,t)
    return Context


def adapt_stack(b,plan):
    k=b.ns['stack'](plan)
    original=k.bridge.context_class
    context=lambda native,d51:quarter_context(native,d51,original)
    calculate=b.d92.clone(k.bridge.calculate,context_class=context)
    return SimpleNamespace(**(vars(k)|{'bridge':SimpleNamespace(**(vars(k.bridge)|{'calculate':calculate}))}))


def quarter_candidates(d):
    row=d['source_evidence']
    key=row['source_key_locator']['k1']
    return (d['dim']!='ARY' or key!='ARY')


def subdomain(d,targets,single_quarter):
    if not single_quarter:
        return d
    reports={s:{(dim,rp):rows for (dim,rp),rows in d.reports.get(s,{}).items() if dim=='ARQ'}
             for s in targets}
    diag={s:[r for r in d.diagnostics.get(s,()) if quarter_candidates(r)] for s in targets}
    uncertain={}
    for s in targets:
        src=set(d.uncertain_report_axis.get(s,()))
        hit=src&{r['ordinal'] for r in diag[s]}
        if hit:uncertain[s]=sorted(hit)
    return SimpleNamespace(**(vars(d)|{'reports':reports,'diagnostics':diag,'uncertain_report_axis':uncertain}))


def calculate_mixed(plan,k,d,origin,commit,d92):
    mixed='OSAP:2026.10:ChTax'
    need(mixed in plan['sources'],'D94_EXACT_MIXED_CH_TAX')
    rows=defaultdict(list)
    states=Counter()
    for sources,qonly in (([s for s in plan['sources'] if s!=mixed],True),([mixed],False)):
        args=dict(plan,sources=sources)
        status=d92.calculate_pool(args,k,subdomain(d,plan['targets'],qonly),origin,
                                  lambda native,result:rows[native].extend(result))
        states.update(status)
    for n in plan['targets']:
        records=rows[n]
        need(len(records)==8 and {r['source_id'] for r in records}==set(plan['sources']),'D94_NATIVE8_KEYS')
        for r in records:
            for ref in r['used']:
                need(ref.get('dimension') in ('ARY','ARQ',None),'D94_NO_TTM_AS_QUARTER')
            if r['state']=='SOURCE_NULL':
                r['physical_report_absence_proven']=False
                branches=r['details'].get('operator_branches',())
                if any(x.startswith(('DECLARED_ARQ_CALENDAR_MODEL_GAP_NULL:',
                                     'DECLARED_ARY_CALENDAR_MODEL_GAP_NULL:')) for x in branches):
                    r['state']='HELD'
                    r['reason']='NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED:'+r['reason']
                    states['SOURCE_NULL']-=1
                    states['HELD']+=1
        commit(n,records)
    return dict(+states)
