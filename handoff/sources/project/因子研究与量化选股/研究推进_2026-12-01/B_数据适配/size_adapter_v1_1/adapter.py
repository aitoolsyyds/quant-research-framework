"""v1.1 exact-key entry guard over the frozen v1 size diagnostic engine."""
import importlib.util
import re
import sys
from decimal import Decimal
from pathlib import Path
import numpy as np
import pandas as pd
sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent


def _load(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_engine=_load('frozen_size_v1_engine',HERE.parent/'size_adapter_v1/adapter.py')
_native=_load('accepted_B_native_identity',HERE.parent/'adapter.py')
INTERFACE_VERSION='size-diagnostic-v1.1-exact-key-guard'
VERSION=_engine.VERSION
available_after=_engine.available_after


def exact_native_integer(value):
    """Strict type/spelling gate,then reuse the accepted B Decimal-based identity."""
    if isinstance(value,(bool,np.bool_)):
        raise ValueError('native ID cannot be boolean')
    if isinstance(value,str):
        if re.fullmatch(r'[1-9][0-9]*',value) is None:
            raise ValueError('native ID string must be canonical positive decimal integer')
    elif isinstance(value,(int,np.integer,Decimal)):
        pass
    elif isinstance(value,(float,np.floating)):
        precision=min(53,np.finfo(value.dtype).nmant+1) if isinstance(value,np.floating) else 53
        if not np.isfinite(value) or abs(value)>2**precision-1 or value!=np.floor(value):
            raise ValueError('native float must be finite,integral,and in its exact integer range')
    else:
        raise ValueError('unsupported or ambiguous native ID type')
    identity=_native.native_id(value)
    if identity is None:
        raise ValueError('native ID must be an exact positive integer')
    return int(identity.removeprefix('SHARADAR:'))


def _normalize(frame,label):
    if 'permaticker' not in frame:
        raise ValueError(label+' requires permaticker')
    out=frame.copy()
    out['permaticker']=out.permaticker.map(exact_native_integer)
    if 'security_id' in out:
        for supplied,pid in zip(out.security_id,out.permaticker):
            if not isinstance(supplied,str) or supplied!='SHARADAR:'+str(pid):
                raise ValueError(label+' security_id disagrees with native ID')
    return out


def _clocks(score_times):
    try:values=list(score_times)
    except TypeError as error:raise ValueError('score_times must be an iterable of aware clocks') from error
    clocks=[];seen=set()
    for value in values:
        try:clock=pd.Timestamp(value)
        except (TypeError,ValueError) as error:raise ValueError('invalid score clock') from error
        if pd.isna(clock) or clock.tzinfo is None:
            raise ValueError('score clock must be nonmissing and timezone-aware')
        instant=clock.tz_convert('UTC')
        if instant in seen:
            raise ValueError('duplicate score clock instant')
        seen.add(instant);clocks.append(clock)
    return clocks


def prepare_sources(vendor,shares,prices,sessions):
    return _engine.prepare_sources(_normalize(vendor,'vendor'),_normalize(shares,'shares'),_normalize(prices,'prices'),sessions)


def calculate_size_diagnostics(vendor,shares,prices,sessions,cohort,score_times,policy):
    """Validate every identity boundary before calling unchanged v1 numerical logic."""
    cohort=_normalize(cohort,'cohort')
    if cohort.permaticker.duplicated().any():
        raise ValueError('cohort native ID must be unique after exact normalization')
    clocks=_clocks(score_times)
    return _engine.calculate_size_diagnostics(_normalize(vendor,'vendor'),_normalize(shares,'shares'),
        _normalize(prices,'prices'),sessions,cohort,clocks,policy)
