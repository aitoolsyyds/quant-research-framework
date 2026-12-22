"""Reference-only note audit. No security lookup, market rows or account binding."""
import hashlib
import journal,versions
from availability import REASONS

class Stale(Exception):pass

def reference(event):
    return {k:event[k] for k in ('task','version_key','checked')}

def latest(ref,items):
    if not items or type(ref)!=dict or set(ref)!={'task','version_key','checked'}:raise ValueError('invalid note review')
    events=[e for e in journal.history() if e.get('trigger')=='manual']
    if not events or not all(events[-1].get(k)==v for k,v in ref.items()):raise Stale()
    event=events[-1]
    if versions.verify(event,versions.area())!='verified':raise Stale()
    states={}
    for line in sorted({item['line'] for item in items}):
        v=event['availability'][line]
        if (v['selection']!='unavailable' or v['candidate_count'] is not None or v['hold']!='pending'
            or v['active_signal'] is not None or v['release_state'] not in REASONS):raise Stale()
        states[line]=dict(state='pending',reason=REASONS[v['release_state']],
            rule='momentum_12_1' if line=='long' else 'roc10_trend')
    return dict(reference=reference(event),states=states,
                items_sha256=hashlib.sha256(versions.encode(items)).hexdigest())
