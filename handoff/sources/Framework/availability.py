"""Expose release completeness separately from the outcome of an eligible ranking."""
from datetime import datetime,timezone

REASONS={
    'missing':'未收到独立发布',
    'incomplete':'发布件不完整',
    'invalid':'文件或来源校验失败',
    'unreviewed':'新版本尚未完成独立复核',
    'changed':'读取期间发生修订',
    'withdrawn':'发布已撤回',
    'expired':'发布已过期',
    'partial':'该线文件或来源异常',
    'diagnostic':'仅限历史时钟与覆盖诊断',
}
def describe(incoming,last):
    reports={}
    for line in ('long','short'):
        available=incoming.get('lines',{}).get(line)
        state='diagnostic' if available else incoming['state']
        reports[line]=dict(release_state=state,reason=REASONS.get(state,'用途待核'),
            selection='unavailable',candidate_count=None,eligible_pool=None,
            historical_observed=available['counts']['observed'] if available else None,
            history_only=last.get(line),active_signal=None,hold='pending',
            next_check='待发布有权限、具备时点和身份依据且在有效期内的当期数据。' if state=='diagnostic'
                else '核对发布入口和原件，修复或补证后重新核对。')
    return reports

def outcome(packet,receipt,now,result):
    """Machine-readable status for the isolated rule interface. Does not grant display."""
    if receipt.get('enabled') is not True:
        state='withdrawn'
    elif result.get('rows'):
        state='ranked'
    elif result.get('status')=='无候选':
        state='empty'
    elif result.get('status')=='撤回或改件':
        state='changed'
    elif result.get('status')=='时钟错误或过期':
        t=datetime.fromisoformat(now)
        state='expired' if t>=datetime.fromisoformat(packet['expires']) else 'not_available'
    elif result.get('rejected'):
        rows=packet['rows']
        cut=datetime.fromisoformat(packet['cutoff'])
        if any(max(datetime.fromisoformat(x['public']),datetime.fromisoformat(x['received']))>cut for x in rows):
            state='late'
        elif rows and all(x['type']!='common' or x['market']!='XNAS' for x in rows):
            state='ineligible'
        else:state='incomplete'
    else:state='invalid'
    return dict(selection=state,expected=len(packet.get('ids',[])),scored=result.get('scored'),
                candidate_count=len(result['rows']) if state in ('ranked','empty','ineligible') else None)
