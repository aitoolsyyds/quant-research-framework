"""Stage6 date validity only. No numeric market/RF/factor output or adoption permission."""
from pathlib import Path
import datetime as dt
import hashlib
import importlib.util
import json
import re

HERE=Path(__file__).resolve().parent
ROUTE='PROJECT_FF3_DATE_VALIDITY_FIXED202609_RETROSPECTIVE_NUMERIC_V1'
PURPOSE='stage6_fixed_vintage_completed_period_retrospective_numeric_validation'
class MaskInputError(ValueError):pass

def _bound_module(binding,name):
    p=Path(binding['path'])
    if p.stat().st_size!=binding['bytes'] or hashlib.sha256(p.read_bytes()).hexdigest()!=binding['sha256']:
        raise MaskInputError('Binding drift: '+name)
    spec=importlib.util.spec_from_file_location(name,p)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module

class FF3DateValidity:
    def __init__(self):
        self.contract=json.loads((HERE/'use_contract.json').read_text())
        bindings=self.contract['bindings']
        # All local code/source dependencies checked before any public archive parse.
        for name,b in bindings.items():
            p=Path(b['path'])
            if p.stat().st_size!=b['bytes'] or hashlib.sha256(p.read_bytes()).hexdigest()!=b['sha256']:
                raise MaskInputError('Binding drift: '+name)
        self.guard=_bound_module(bindings['family_guard_v2'],'market_family_guard_pinned')
        self.time=_bound_module(bindings['completed_period_gate'],'existing_completed_period_gate_pinned')
        self.source=bindings['FF3_public_archive']
        self.parsed=None

    def lookup(self,dependency_observation_dates,score_at,*,purpose,route_id,source_family):
        if purpose!=PURPOSE or route_id!=ROUTE:
            raise MaskInputError('Only this named stage6 retrospective numeric date-mask use')
        if source_family!='FF3':
            raise MaskInputError('Only exact FF3 family; no FF5 fallback')
        if not isinstance(dependency_observation_dates,(list,tuple)) or not dependency_observation_dates:
            raise MaskInputError('Nonempty ALL dependency observation dates required')
        dates=list(dependency_observation_dates)
        for day in dates:
            if not isinstance(day,str) or re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}',day) is None:
                raise MaskInputError('Canonical ASCII YYYY-MM-DD dependency date required')
            try:dt.date.fromisoformat(day)
            except ValueError as e:raise MaskInputError('Invalid date') from e
            if day>'2026-09-30':raise MaskInputError('Outside fixed202609 source vintage')
        # Reuse the actual accepted API, including its pinned calendar/month completion
        # and first next-month session close. This is a modeled clock, never publication.
        gate=self.time.evaluate_time(dates,score_at,purpose=self.time.PURPOSE,route_id=self.time.ROUTE)
        if gate['status']!='ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY':
            raise MaskInputError('Completed-period gate rejected: '+gate['status'])
        sessions,error=self.time.load_sessions()
        if error:raise MaskInputError('Calendar rejected: '+error)
        session_dates={day.isoformat() for day,close in sessions}
        if any(d not in session_dates for d in dates):
            raise MaskInputError('Dependency date missing from approved reference sessions')
        # No observation-date/RF-date inference. Read pinned FF3 and request MASK only.
        if self.parsed is None:
            source_path=Path(self.source['path'])
            expected=self.source['sha256']
            if hashlib.sha256(source_path.read_bytes()).hexdigest()!=expected:
                raise MaskInputError('Source changed before parse')
            self.parsed=self.guard.read_public_archive(source_path,'daily')
            if hashlib.sha256(source_path.read_bytes()).hexdigest()!=expected:
                raise MaskInputError('Source changed during parse')
        if self.guard.family_of(self.parsed)!='FF3':
            raise MaskInputError('Actual public archive family mismatch')
        rows=[]
        for day in dates:
            item=self.guard.role_lookup(self.parsed,day,'FRENCH_MARKET_EXCESS',
                  purpose='retrospective_covariate_qc',use='DATE_VALIDITY_MASK')
            # Missing source date is an input-support failure. A present source row with
            # a missing market field remains an explicit False, never a zero return.
            if item['source_line'] is None:raise MaskInputError('Missing public observation date: '+day)
            rows.append(dict(observation_date=day,market_nonmissing=item['date_valid'],
                             source_member=self.parsed['member'],source_line=item['source_line']))
        return dict(route_id=ROUTE,purpose=PURPOSE,source_family='FF3',source=self.source,
                    rows=rows,score_at=gate['decision_at'],
                    dependency_months=gate['dependency_months'],
                    economic_dependency_end=gate['economic_dependency_end'],
                    modeled_research_use_not_before=gate['research_use_not_before'],
                    actual_published_available_at=None,actual_vendor_available_at=None,
                    modeled_time_not_publication=True,
                    use_status='LOCAL_CONTRACT_CHECK_ONLY_BIND_ROOT_ACCEPTANCE_BEFORE_A_USE',
                    no_RF_role_permission=True,no_factor_or_effect_permission=True)
