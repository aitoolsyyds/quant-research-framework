"""Seven-ID controller-authorized operand delta on top of unchanged Stage5 guards."""
import hashlib,json
from pathlib import Path
from datetime import datetime
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
class SignedRoleDelta:
    def __init__(self,contract,reader,approval):
        self.c=contract;self.reader=reader;self.approval=approval
        pin=contract['dependency_authorization'];assert sha(pin['path'])==pin['sha256'];self.a=json.loads(Path(pin['path']).read_text())
        if self.a['status']!='CONTROLLER_AUTHORIZED_SEVEN_NATIVE_OPERATING_ROLE_CORRECTIONS_EXISTING_CACHE':raise ValueError('wrong authorization')
        for name in['proposal','source']:
            p=self.a[name];assert sha(p['path'])==p['sha256']
        assert contract['proposal']['sha256']==self.a['proposal']['sha256']and contract['public_source']['sha256']==self.a['source']['sha256']
        proposal=json.loads(Path(self.a['request']['path']).read_text());assert self.a['exact_deltas']==proposal['deltas'];assert self.a['fixed_scope']==contract['role_delta_scope']
        self.deltas={d['source_id']:d for d in self.a['exact_deltas']}
        for s in contract['sources']:
            d=self.deltas[s['source_id']];assert s['source_version']==d['source_version']and s['project_definition_version']==d['native_project_definition_version']
            changed=next(r for r in s['role_bindings']if r['input']==d['role']);assert changed['registered_fields']==d['original_registered_fields']and changed['effective_fields']==d['requested_actual_fields']
        self.sources={s['source_id']:s for s in contract['sources']};assert set(self.sources)==set(self.a['source_ids'])and len(self.sources)==7
        self.identity=reader.guard_identity();assert self.identity==contract['registry_identity']
        assert contract['role_delta_scope']=={'purpose':'stage6_numeric_validation','period_id':'202012','decision_at':'2021-01-04T21:00:00+00:00','native_ids':[107345,108317,108939],'unit_scope':'USD_SNAPSHOT_NO_FX_ISSUER_AMOUNTS','ar_dimensions':['ARY','ARQ']}
        units=Path(contract['input_cache']['path']).parent/'field_contracts.json';pins=json.loads((Path(__file__).resolve().parent/'unit_bindings.json').read_text());assert sha(units)==pins['field_contracts']['sha256']
        cards={r['source_field']:r for r in json.loads(units.read_text())['contracts']};self.units={f:cards[f]for s in contract['sources']for f in s['numeric_fields']}
        for f,r in self.units.items():assert r['normalized_unit']=='currency'and r['consumer_scale_power10']==0 and r['Arrow_type']=='decimal256(76, 18)'and r['currency_basis']=='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED'
        assert sha(contract['source_refs']['path'])==contract['source_refs']['sha256'];refs=json.loads(Path(contract['source_refs']['path']).read_text());assert len(refs)==108 and {r['security_id']for r in refs}=={'SHARADAR:'+str(i)for i in contract['fixed_native_ids']}and {r['currency_snapshot']for r in refs}=={'USD'}
        clock=datetime.fromisoformat(contract['decision_at'])
        for r in refs:assert r['published_at']is None and r['available_at']is None and datetime.fromisoformat(r['assumed_available_at'])<=clock
    def check(self,source_id,role,fields,*,purpose,identity,period_id,decision_at,native_ids,unit_scope,ar_dimensions):
        if source_id not in self.sources:raise ValueError('source outside signed seven')
        if identity!=self.identity:raise ValueError('registry identity mismatch')
        requested={'purpose':purpose,'period_id':period_id,'decision_at':decision_at,'native_ids':native_ids,'unit_scope':unit_scope,'ar_dimensions':ar_dimensions}
        if requested!=self.c['role_delta_scope']:raise ValueError('purpose/time/native/unit/dimension scope mismatch')
        matches=[r for r in self.sources[source_id]['role_bindings']if r['input']==role]
        if len(matches)!=1:raise ValueError('unknown role')
        binding=matches[0]
        if len(fields)!=len(set(fields))or set(fields)!=set(binding['effective_fields']):raise ValueError('effective operand fields mismatch')
        original=self.reader.read_for_use(source_id,role,purpose=purpose,**identity,binding={'fields':binding['registered_fields']},stage5_approval=self.approval)
        if not original.allowed:raise ValueError('original Stage5 qualification rejected')
        return {'source_id':source_id,'role':role,'registered_fields_checked':binding['registered_fields'],'effective_fields':fields,'original_guard_code':original.code,'delta':binding['delta'],'authorization_sha256':self.c['dependency_authorization']['sha256'],'allowed_scope':'SIGNED_SEVEN_NATIVE_OPERATING_PROJECT_ONLY_NOT_GLOBAL_REGISTRY_CHANGE'}
    def preflight(self):
        out=[]
        for sid,s in self.sources.items():
            for r in s['role_bindings']:
                if r['effective_fields']:out.append(self.check(sid,r['input'],r['effective_fields'],identity=self.identity,**self.c['role_delta_scope']))
        return {'status':'PASS_SIGNED_PER_ID_EFFECTIVE_OPERAND_GUARDS_BEFORE_CACHE_BODY','identity':self.identity,'decisions':out,'authorization':self.c['dependency_authorization'],'units':self.units,'currency_limitation':'USDmetadata snapshot only; actual row reportingcurrency notcertified; noadditionalFXorScale','actual_publication':'NULL','no_other_IDs_enabled':True}
