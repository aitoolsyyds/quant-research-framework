"""Assemble typed input requests. These interfaces contain no factor operators."""
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from math import fsum, isfinite

PRICE_UNITS={
    'open':'USD_SPLIT_SNAPSHOT_SHARE','high':'USD_SPLIT_SNAPSHOT_SHARE',
    'low':'USD_SPLIT_SNAPSHOT_SHARE','close':'USD_SPLIT_SNAPSHOT_SHARE',
    'closeadj':'USD_VENDOR_ADJUSTED_INDEX_SHARE','closeunadj':'USD_EVENT_DATE_SHARE',
    'volume':'SPLIT_SNAPSHOT_SHARES',
}
PRICE_MASKS={'open':897,'high':898,'low':900,'close':776,'closeadj':800,
             'closeunadj':832,'volume':784}
FINANCE_FIELDS={'revenue','revenueusd','rnd'}


def need(flag,reason):
    if not flag:
        raise ValueError(reason)


def aware(text):
    clock=datetime.fromisoformat(text) if isinstance(text,str) else text
    need(clock is not None and clock.utcoffset() is not None,'AWARE_MODEL_CLOCK')
    return clock


def before_or_at(x,y):
    return aware(x)<=aware(y)


@dataclass(frozen=True)
class Roster:
    date_key:str
    origin:str
    axis:tuple
    eligible:frozenset
    excluded:frozenset
    unknown:frozenset
    model_at:str
    source_locator:str
    preparation_complete:bool=True

    def __post_init__(self):
        need(self.origin in ('ARTIFICIAL','REAL'),'ROSTER_ORIGIN')
        sets=(self.eligible,self.excluded,self.unknown)
        need(len(self.axis)==len(set(self.axis)) and all(type(n) is int and n>0 for n in self.axis),
             'ROSTER_EXACT_NATIVE_AXIS')
        if self.origin=='REAL':
            need(len(self.axis)==21052,'REAL_FULL_CANDIDATE_NAMESPACE')
        need(not (sets[0]&sets[1] or sets[0]&sets[2] or sets[1]&sets[2]),'ROSTER_PARTITION_OVERLAP')
        need(set().union(*sets)==set(self.axis),'ROSTER_CANDIDATE_PARTITION')
        need(bool(self.source_locator),'ROSTER_SOURCE_LOCATOR')
        aware(self.model_at)


class Pools:
    """One full proof per own node, regardless of output subset."""
    def __init__(self, nodes, provider, origin):
        self.nodes=nodes
        self.provider=provider
        self.origin=origin
        self.memo={}

    def get(self,key):
        if key not in self.memo:
            node=self.nodes[key]
            need(node['is_XNAS_roster'] and node['actual_published_at'] is None
                 and node['actual_available_at'] is None,'DISTINCT_XNAS_REFERENCE_DOMAIN')
            p=self.provider(node)
            need(p.origin==self.origin and node['date_key']==p.date_key
                 and aware(p.model_at)==aware(node['known_at_model'])
                 and before_or_at(p.model_at,node['asof_at']),'ROSTER_OWN_DATE_CLOCK_OR_ORIGIN')
            self.memo[key]=p
        return self.memo[key]


def cell_asof(cell, *, field, observation, cutoff, unit):
    """Classify a physical leaf before use. Source absence needs an explicit witness."""
    if cell is None:
        return {'state':'HELD','reason':'UNPROVED_INPUT_OR_COVERAGE','value':None}
    need(cell['field']==field and cell['unit']==unit,'ROLE_OR_UNIT_DRIFT')
    need(cell['observation']==observation and cell.get('actual_published_at') is None
         and cell.get('actual_available_at') is None,'OBSERVATION_OR_ACTUAL_CLOCK_DRIFT')
    locator=cell.get('locator')
    need(type(locator) is int and locator>=0 or isinstance(locator,str) and bool(locator),
         'REQUIRED_LEAF_LOCATOR')
    if cell['assumed_at'] is None:
        return dict(cell,state='HELD',reason='UNKNOWN_ASSUMED_CLOCK',value=None)
    if not before_or_at(cell['assumed_at'],cutoff):
        return dict(cell,state='HELD',reason='INPUT_AFTER_OWN_ASOF',value=None)
    state=cell['state']
    if state=='SOURCE_NULL':
        need(cell['value'] is None,'SOURCE_NULL_MUST_NOT_CARRY_VALUE')
        return cell
    if state in ('HELD','REJECTED_QUALITY'):
        return dict(cell,state='HELD',value=None)
    need(state=='VALID','UNREGISTERED_LEAF_STATE')
    v=cell['value']
    need(type(v) in (int,float,Decimal) and isfinite(v),'FINITE_TYPED_LEAF')
    if field in PRICE_UNITS:
        need(v>=0 if field=='volume' else v>0,'PRICE_ROLE_DOMAIN')
    return cell


def quote_leaf(row, field, observation, expected_clock, cut):
    """Interpret a typed quote tape row with the frozen G2 field mask."""
    need(field in PRICE_UNITS,'EXACT_DAILY_QUOTE_FIELD')
    if row is None:
        return cell_asof(None,field=field,observation=observation,cutoff=cut,unit=PRICE_UNITS[field])
    need(row['date']==observation and row['available_at'] is None
         and row['published_at'] is None,'DAILY_LEAF_DATE_ACTUAL_CLOCK')
    v=row[field]
    flags=row['field_issue_mask']
    known=row['assumed_available_at']
    if known is None or expected_clock is None or aware(known)!=aware(expected_clock):
        state,reason='HELD','NEXT_SESSION_ASSUMPTION_UNPROVED'
    elif type(flags) is not int or flags&PRICE_MASKS[field]:
        state,reason='REJECTED_QUALITY','G2_PURPOSE_QUALITY'
    elif v is None:
        state,reason='SOURCE_NULL','EXPLICIT_SOURCE_NULL'
    elif type(v) not in (int,float) or not isfinite(v) or (v<0 if field=='volume' else v<=0):
        state,reason='REJECTED_QUALITY','PRICE_ROLE_DOMAIN'
    else:
        state,reason='VALID',None
    cell=dict(field=field,observation=observation,value=v if state=='VALID' else None,
        unit=PRICE_UNITS[field],assumed_at=known,locator=row['source_row_id'],
        actual_published_at=None,actual_available_at=None,state=state,reason=reason)
    return cell_asof(cell,field=field,observation=observation,cutoff=cut,unit=PRICE_UNITS[field])


def report_asof(native_bridge, selector, rows, field, node, *, notices=(), scopes=()):
    need(field in FINANCE_FIELDS,'EXACT_HISTORY_ARY_FIELD')
    need(all(r['dim']=='ARY' and r['rp'] is not None for r in rows),'HISTORY_ARY_REPORT_SCOPE')
    unit=dict(normalized_unit='currency',consumer_scale_power10=0,
              currency_basis=native_bridge.DECIMAL_BASIS)
    result=native_bridge.visible_field(rows,field,unit,aware(node['asof_at']),selector,notices,scopes)
    return dict(result,unit='OFFICIAL_USD_NO_SECOND_SCALING' if field=='revenueusd' else 'NATIVE_REPORTING_CURRENCY',
                own_node=node['key'],own_asof=node['asof_at'])


def strict_volume(rows, expected, *, full_coverage):
    """Existing MomVol input rule, on a complete ordered exchange session grid."""
    dates=[r['date'] for r in rows]
    need(dates==sorted(set(dates)) and expected==sorted(set(expected)),'STRICT_VOLUME_SESSION_AXIS')
    result=dict(value=None,source_rows=len(rows),expected_sessions=len(expected),
                locators=[r['source_row_id'] for r in rows],model_at=None)
    if not full_coverage or any(r['available_at'] is None for r in rows):
        return dict(result,state='HELD',reason='UNPROVED_VOLUME_CENSUS_OR_CLOCK')
    for r in rows:
        aware(r['available_at'])
    if rows:
        result['model_at']=max(aware(r['available_at']) for r in rows)
    if not rows:
        return dict(result,state='SOURCE_NULL',reason='NO_SOURCE_OBSERVATIONS')
    vals=[r['volume'] for r in rows]
    if (dates!=expected or any(type(v) not in (int,float) or not isfinite(v) or v<0 for v in vals)
            or any(type(r['field_issue_mask']) is not int or r['field_issue_mask']&784 for r in rows)):
        return dict(result,state='SOURCE_NULL',reason='PROJECT_INCOMPLETE_OR_INVALID_MONTH')
    return dict(result,state='VALID',reason='VALID_STRICT_MONTH',value=fsum(vals))


def history_edge(rank, lag):
    need(rank['key'].startswith('HISTORY:') and lag['key'].startswith('HISTORY:'),'OWN_FISCAL_NODE_TYPES')
    need(before_or_at(lag['asof_at'],rank['asof_at']),'HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF')


def beta_observed_window(rows, market, nodes, target_month, decision, *, origin):
    """Join by observed month. Native V2 math remains in the adopted kernel."""
    usable=sorted((r for r in rows if r['month']<=target_month),key=lambda r:r['month'])
    need(len({r['month'] for r in usable})==len(usable),'DUPLICATE_OBSERVED_MONTH')
    last=usable[-120:]
    evidence=[]
    held=[]
    for r in last:
        month=r['month']
        node=nodes['BETA:'+month]
        ref=market.get(month)
        need(r['origin']==origin and r['observed'] is True,'NONOBSERVED_OR_WRONG_ORIGIN_ROW')
        need(r.get('actual_published_at') is None and r.get('actual_available_at') is None,'REAL_ACTUAL_CLOCK_CLAIM')
        if not ref:
            held.append((month,'NO_FULL_NATIVE_REFERENCE_CENSUS'))
            continue
        if (ref['origin']!=origin or ref['domain']!='NATIVE_FULL_MARKET_REFERENCE_NOT_XNAS_FILTER'
                or ref.get('ff3') is not None or ref.get('rf') is not None):
            raise ValueError('BETA_NATIVE_DOMAIN_NO_FF3_OR_RF')
        if not ref['census_complete'] or not ref.get('locator'):
            held.append((month,'NO_FULL_NATIVE_REFERENCE_CENSUS'))
            continue
        if (aware(node['asof_at'])!=aware(ref['model_at'])
                or not before_or_at(ref['model_at'],decision)
                or r['assumed_at'] is None or not before_or_at(r['assumed_at'],node['asof_at'])):
            held.append((month,'MARKET_OR_OBSERVATION_AFTER_OWN_ASOF'))
            continue
        evidence.append((month,r['locator'],ref['locator']))
    return dict(observed_slots=[r['month'] for r in last],input_locators=evidence,held=held)


def prepare_keys(plan,roles,pools,verify_dependencies):
    """Emit exactly the defined trial keys with no formula or output value."""
    nodes={n['key']:n for n in plan['nodes']}
    need(pools.nodes==nodes,'TRUSTED_NODE_PLAN_SOURCE')
    by_edge=defaultdict(list)
    for edge in plan['edges']:
        by_edge[edge['anchor'],edge['source']].append(edge)
    need(len({r['source_id'] for r in roles})==len(roles)==39,'EXACT_39_ROLES')
    output=[]
    for period,a in plan['anchors'].items():
        target=pools.get('DELAYED:'+period)
        targets=a['selected_native_ids']
        need(len(set(targets))==len(targets)==4 and set(targets)<=target.eligible,'EXACT_TARGET_SUBSET')
        need(aware(target.model_at)==aware(a['score_at']),'DELAYED_TARGET_CLOCK')
        for role in roles:
            sid=role['source_id']
            links=by_edge[period,sid]
            specific={edge['node']:nodes[edge['node']] for edge in links}
            need('DELAYED:'+period in specific,'UNBOUND_OUTPUT_NODE')
            for edge in links:
                if edge['use']=='HISTORICAL_RANK':
                    history_edge(nodes[edge['node']],nodes[edge['lag_node']])
            references={}
            for node_key,n in specific.items():
                if n['is_XNAS_roster']:
                    roster=pools.get(node_key)
                    references[node_key]=dict(candidates=len(roster.axis),eligible=len(roster.eligible),
                        unknown=len(roster.unknown),complete=roster.preparation_complete,
                        model_at=roster.model_at,locator=roster.source_locator)
            common=dict(origin=pools.origin,source_id=sid,period_id=period,
                        project_version=role.get('original_project_version',role.get('fixed_real_version')),
                        signal_available_at=a['score_at'],
                        observation_endpoint=a['endpoint'],reference_scope=references,
                        actual_published_at=None,actual_available_at=None)
            for n in targets:
                evidence=verify_dependencies(role,n,a,specific,links)
                required={e['node'] for e in links if e['use']!='POSSIBLE_RELEASE_PLUS6_COHORT'
                          and e['node'] in references}
                required.update(evidence.get('selected_reference_nodes',()))
                need(required<=references.keys(),'UNDECLARED_SELECTED_REFERENCE')
                should_hold=not target.preparation_complete or any(not references[k]['complete'] for k in required)
                if should_hold:
                    evidence=dict(evidence,state='HELD',reason='REFERENCE_ROSTER_INPUT_GAP')
                output.append(dict(common,native_security_id=n,input=evidence))
    keys={(r['source_id'],r['period_id'],r['native_security_id']) for r in output}
    need(len(keys)==len(output)==624,'EXACT_624_INPUT_KEYS')
    return output
