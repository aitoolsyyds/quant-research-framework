"""Metadata-only factor-use guard; no reader, conversion engine or sandbox."""
from dataclasses import dataclass,asdict
from pathlib import Path
from collections import Counter
from copy import deepcopy
import hashlib,json

VERSION='stage5-use-consumption-guard.1'
REGISTRY_VERSION='stage5-unified14-use-candidate.1'
READY='PROPOSED_DATA_READY_FOR_SCOPED_NUMERIC_VALIDATION_AFTER_STAGE5_SIGNOFF'
NUMERIC_PURPOSE='stage6_numeric_validation'
APPROVAL_STATUS='CONTROLLER_STAGE5_ACCEPTED_FOR_SCOPED_NUMERIC_VALIDATION'
DEFAULT_BINDINGS=Path(__file__).with_name('release_bindings.json')

class GateError(ValueError):
    def __init__(self,code,message):
        self.code=code
        super().__init__(code+': '+message)

@dataclass(frozen=True)
class Decision:
    allowed: bool
    code: str
    source_id: str | None
    role: str | None
    details: dict

def _sha(data):return hashlib.sha256(data).hexdigest()
def _read_bound(ref):
    p=Path(ref['path'])
    if p.suffix!='.json':raise GateError('METADATA_JSON_REQUIRED','guard never opens data bodies')
    data=p.read_bytes()
    if _sha(data)!=ref['sha256']:raise GateError('ARTIFACT_HASH_MISMATCH',str(p))
    return json.loads(data),p.stat()

def _fields(binding):
    if not isinstance(binding,dict):raise GateError('INVALID_BINDING','mapping required')
    if 'field' in binding and 'fields' in binding:raise GateError('AMBIGUOUS_FIELDS','use field or fields')
    fields=[binding['field']] if 'field' in binding else binding.get('fields',[])
    if not isinstance(fields,(list,tuple)) or not fields or any(not isinstance(f,str) or not f for f in fields) or len(set(fields))!=len(fields):
        raise GateError('EXPLICIT_FIELDS_REQUIRED','unique nonempty field names required')
    return tuple(fields)

class UseGuard:
    def __init__(self,binding_path=DEFAULT_BINDINGS):
        self._binding_path=Path(binding_path)
        self._bindings=json.loads(self._binding_path.read_text())
        if self._bindings.get('schema_version')!='stage5-use-guard-release.1':
            raise GateError('WRONG_RELEASE_SCHEMA','explicit release binding required')
        self._documents={};self._stats={}
        for name,ref in self._bindings['inputs'].items():
            doc,stat=_read_bound(ref);self._documents[name]=doc
            self._stats[name]=(stat.st_size,stat.st_mtime_ns)
        rows=self._documents['registry']
        if not isinstance(rows,list) or len(rows)!=1153 or len({r['source_id'] for r in rows})!=1153:
            raise GateError('REGISTRY_SHAPE','1153 unique source IDs required')
        if {r['effective_registry_version'] for r in rows}!={REGISTRY_VERSION}:
            raise GateError('WRONG_REGISTRY_VERSION','candidate version mismatch')
        counts=Counter(r['numerical_validation_data_readiness_proposal']['status'] for r in rows)
        if dict(counts)!=self._bindings['readiness_counts']:raise GateError('REGISTRY_STATUS_COUNTS','new release required')
        self._rows={r['source_id']:r for r in rows}
        self._money=self._documents['money']
        if len(self._money['125_reference_ids'])!=125:raise GateError('MONEY_INDEX_SHAPE','125 references required')
        patches=self._documents['roles']['entries']
        if len(patches)!=23:raise GateError('ROLE_INDEX_SHAPE','23 role overrides required')
        for p in patches:
            row=self._rows[p['source_id']].get('price_role_patch',{})
            if row.get('disposition')!=p['disposition'] or row.get('role_bindings')!=p['role_bindings']:
                raise GateError('ROLE_OVERLAY_MISMATCH',p['source_id'])
        self._gates={g['id']:g for g in self._documents['gates']}
        self._binding_stat=(self._binding_path.stat().st_size,self._binding_path.stat().st_mtime_ns)

    def identity(self):
        return {'registry_sha256':self._bindings['inputs']['registry']['sha256'],
                'registry_version':REGISTRY_VERSION}

    def _check_stats(self):
        if (self._binding_path.stat().st_size,self._binding_path.stat().st_mtime_ns)!=self._binding_stat:
            raise GateError('RELEASE_BINDING_DRIFT','reload explicitly adopted release')
        for name,ref in self._bindings['inputs'].items():
            stat=Path(ref['path']).stat()
            if (stat.st_size,stat.st_mtime_ns)!=self._stats[name]:
                raise GateError('ARTIFACT_DRIFT',name)

    def facts_readonly(self):
        """No factor permission implied; underlying reader still owns facts/QC limits."""
        self._check_stats()
        return Decision(True,'FACTS_READONLY_NOT_FACTOR_PERMISSION',None,None,
                        {'scope':'normalized facts only','stage6_authorized':False,
                         'held_rows_can_be_read':True,'underlying_reader_limits_unchanged':True})

    def validate_money_binding(self,binding):
        """Unit metadata check only; never clears source/role holds or converts values."""
        if not isinstance(binding,dict):raise GateError('INVALID_BINDING','mapping required')
        version=binding.get('money_version');unit=binding.get('unit')
        route=next((r for r in self._money['routes'] if r['version']==version),None)
        if route is None:raise GateError('MONEY_VERSION_REQUIRED','known explicit unit route required')
        power=route.get('scale_to_output_power10',route.get('additional_scale_to_USD'))
        if unit!=route['input_unit'] or type(binding.get('additional_scale_power10')) is not int or binding['additional_scale_power10']!=power:
            raise GateError('MONEY_UNIT_VERSION_MISMATCH','USD and USD millions are distinct versions')
        consumer=binding.get('consumer_version',version)
        if consumer!=version:raise GateError('UNADOPTED_MONEY_BRIDGE','no implicit globalUSD to legacymillion consumer')
        return {'version':version,'input_unit':unit,'additional_scale_to_USD':power,
                'unit_check_only_not_semantic_allowlist':True}

    def _approve(self,approval,source_id):
        # The caller supplies the trusted controller receipt and its pinned hash.
        # This component validates binding/scope, not the writer's identity.
        if approval is None:raise GateError('STAGE5_SIGNOFF_REQUIRED','candidate is not an approval')
        if not isinstance(approval,dict) or set(approval)!={'path','sha256'}:
            raise GateError('APPROVAL_BINDING_REQUIRED','use trusted receipt path and SHA256')
        doc,_=_read_bound(approval)
        if doc.get('schema_version')!='stage5-use-acceptance.1' or doc.get('status')!=APPROVAL_STATUS or type(doc.get('stage')) is not int or doc['stage']!=5:
            raise GateError('INVALID_STAGE5_APPROVAL','explicit stage5 controller acceptance required')
        if doc.get('registry_sha256')!=self.identity()['registry_sha256'] or doc.get('registry_version')!=REGISTRY_VERSION:
            raise GateError('APPROVAL_REGISTRY_MISMATCH','signoff belongs to another registry')
        if doc.get('allowed_purposes')!=[NUMERIC_PURPOSE]:
            raise GateError('APPROVAL_PURPOSE_MISMATCH','only scoped numeric validation is supported')
        scope=doc.get('source_scope')
        if scope!='all_ready_proposals' and (not isinstance(scope,list) or source_id not in scope):
            raise GateError('APPROVAL_SOURCE_SCOPE','source not covered by signoff')
        return approval

    def _price(self,row,role,binding,fields):
        name=row['source_id'].split(':')[-1]
        if name=='Price':
            if fields!=('stocks.closeunadj',):raise GateError('NOMINAL_PRICE_REQUIRED','Price requires explicit closeunadj')
            if binding.get('endpoint_matches_contract') is not True:
                raise GateError('AUTHOR_ENDPOINT_REQUIRED','no silent prior-date substitution')
        elif name=='High52':
            if fields!=('stocks.close',):raise GateError('ADJUSTED_P_REQUIRED','use already-adjusted P candidate, not raw or closeadj')
            if binding.get('apply_cfacpr') is not False:
                raise GateError('DOUBLE_ADJUSTMENT_FORBIDDEN','explicit apply_cfacpr=False required')
        else:return
        if binding.get('available_by_signal') is not True or binding.get('purpose_field_quality_ready') is not True:
            raise GateError('EXISTING_PRICE_PURPOSE_GATE','existing availability/field-quality gates required')
        if binding.get('price_reader_version')!=row['effective_readers']['prices']['version']:
            raise GateError('PRICE_READER_VERSION','retain the signed price-purpose reader')
        if binding.get('availability_basis')!='approved_assumed_clock':
            raise GateError('PRICE_CLOCK_SCOPE','preserve existing signed assumed clock; no measured-publication claim')

    def check(self,source_id,role,*,purpose,registry_sha256,registry_version,binding=None,stage5_approval=None):
        """Allow only a bound source+role for scoped stage6 numeric validation."""
        details={}
        try:
            self._check_stats()
            if registry_sha256!=self.identity()['registry_sha256'] or registry_version!=REGISTRY_VERSION:
                raise GateError('REQUEST_REGISTRY_MISMATCH','stale registry hash or version')
            if purpose!=NUMERIC_PURPOSE:
                raise GateError('PURPOSE_NOT_AUTHORIZED','effects/backtests and other stages are not released')
            if not isinstance(source_id,str) or source_id not in self._rows:
                raise GateError('UNKNOWN_SOURCE_ID','no candidate row')
            if not isinstance(role,str) or not role:raise GateError('EXPLICIT_ROLE_REQUIRED','source+role required')
            row=self._rows[source_id];b={} if binding is None else binding
            fields=_fields(b)
            patch=row.get('price_role_patch')
            # Specific source-role restrictions precede all monetary index/scale logic.
            if source_id.split(':')[-1] in {'betaCC','betaCR','betaRC','betaRR','betaNet'} and 'daily.marketcap' in fields:
                raise GateError('MARKET_INDEX_NOT_SINGLE_STOCK_ME','MarketCapitalization is normalized market aggregate')
            if source_id.endswith(':EarningsStreak') and any(f.startswith('stocks.') for f in fields):
                raise GateError('IBES_PRICE_NOT_CRSP','no CRSP-price substitution for IBES price')
            if patch and patch['disposition'].startswith('HELD_'):
                raise GateError('HELD_SOURCE_ROLE',patch['disposition'])
            status=row['numerical_validation_data_readiness_proposal']['status']
            if status=='REFERENCE_ONLY':raise GateError('REFERENCE_ONLY','not a factor-computation use')
            if status!=READY or row.get('original_definition_data_use_blockers'):
                raise GateError('ORIGINAL_USE_HELD',status)
            if patch:
                roles={r['role'] for r in patch['role_bindings']}
                if role not in roles:raise GateError('UNKNOWN_ROLE','use current role override, not old prc alias')
                self._price(row,role,b,fields)
            else:
                known=[r for r in row['stage6_required_validation_conditions']['explicit_input_bindings'] if r.get('input')==role]
                if not known:raise GateError('UNKNOWN_ROLE','source input role absent')
                allowed={f for r in known for f in r.get('actual_fields',[])}
                if not set(fields)<=allowed:raise GateError('FIELD_NOT_BOUND_TO_ROLE','explicit field is not this source role')
            money=None
            if b.get('money_version') is not None or any(f in {'daily.marketcap','daily.ev'} for f in fields):
                money=self.validate_money_binding(b)
            approved=self._approve(stage5_approval,source_id)
            conditions=row['stage6_required_validation_conditions']
            details={'registry':self.identity(),'approval':dict(approved),'unit_guard':money,
                     'readiness':status,'numeric_acceptance':'NOT_RUN_BY_GUARD',
                     'source_window_notes':conditions.get('source_window_notes'),
                     'source_card_window':conditions.get('source_card_window'),
                     'clock_and_grid':conditions.get('clock_and_grid'),
                     'valid_history':conditions.get('valid_history'),
                     'identity_units':conditions.get('identity_units'),
                     'return_inputs':conditions.get('return_inputs'),
                     'original_required_conditions':patch.get('required_conditions') if patch else None,
                     'use_gates':[self._gates[g] for g in row['stage5_use_gate_binding']['ids']],
                     'original_stage6_conditions':deepcopy(conditions),
                     'effect_or_backtest_permission':False}
            return Decision(True,'ALLOW_SCOPED_STAGE6_NUMERIC_VALIDATION_ONLY',source_id,role,details)
        except GateError as error:
            return Decision(False,error.code,source_id,role,{'reason':str(error)})
        except (KeyError,TypeError,ValueError,OSError) as error:
            return Decision(False,'INVALID_METADATA',source_id,role,{'reason':str(error)})

    def require(self,*args,**kwargs):
        decision=self.check(*args,**kwargs)
        if not decision.allowed:raise GateError(decision.code,decision.details['reason'])
        return decision
