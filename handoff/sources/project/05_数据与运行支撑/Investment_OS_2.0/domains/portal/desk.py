"""Local preview only. The study feed never supplies a Workspace or a write route."""
import re
import sqlite3
from domains.control.storage import guard, STATE, PORTAL
import json


def reviewed(name="portal-recheck.json"):
    path = PORTAL / "configs" / name
    if path.resolve() != path:
        raise ValueError("Unexpected review location")
    pin = json.loads(path.read_bytes())
    return pin["receipt"], pin["sha256"]


def selection(packet):
    """Personal preview. Expose only visible seats and aggregate counts."""
    fields = ('code','name','rank','reason','risk','riskDay','status','vol','event','change')
    boards = []
    for board, metric in zip(packet['boards'], ('move','gp','score','move','move'), strict=True):
        rows = board['rows']
        seats = rows[:20]
        if ([r['rank'] for r in seats] != list(range(1,21))
                or len({r['id'] for r in seats}) != 20 or not 20 <= board['ranked'] <= len(rows)):
            raise ValueError('Invalid top seats')
        visible = [{key: r[key] for key in (*fields, metric)} for r in seats]
        for row in visible:
            if re.search('合并|沿革|拆股|连续性|快照接缝', row['risk']):
                row['vol'] = None
                if metric != 'gp':
                    row[metric] = None
        boards.append(dict(day=board['day'], ranked=board['ranked'], total=len(rows), rows=visible))
    return {'boards': boards}


def read(name, state, preview):
    if name == 'status':
        try:
            guard.require_external_output(guard.ROOT)
            online = True
        except (OSError, RuntimeError):
            online = False
        return dict(service='lanchuan-portal', preview=preview, external=online)
    if name == 'delivery':
        from domains.acceptance import delivery
        ui = 'portal-browser.json'
        return delivery.summary(state=state, hooks=(reviewed,) if (PORTAL / 'configs/portal-recheck.json').exists() else (),
                                browser=(lambda: reviewed(ui)) if (PORTAL/'configs'/ui).exists() else None)
    if name == 'control':
        from domains.control import proofs, readiness
        result = readiness.summary(state, **proofs.callbacks(state))
        if state == STATE:
            result['audit'] = proofs.audit(state)
        return result
    if name == 'job-review':
        from domains.control import job_review
        return job_review.summary(state)
    if state != STATE:
        raise ValueError('Only the registered project may use study sources')
    guard.require_external_output(guard.ROOT)
    if name == 'selection' and preview:
        from apps.web.research import build
        return selection(build.snapshot())
    if name == 'research':
        from apps.web.research import build
        return build.snapshot()
    if name == 'diagnostic' and preview:
        from domains.portal import diagnostic
        return diagnostic.summary()
    if name == 'quality':
        from domains.portal import quality
        return quality.summary()
    if name == 'release':
        from domains.data_support.releases import release_status
        return release_status()
    if name == 'catalogue':
        from domains.portal import catalogue
        return catalogue.summary()
    raise KeyError(name)


def get(handler, url, preview):
    host = '127.0.0.1:' + str(handler.server.server_port)
    headers = handler.headers
    if (headers.get_all('Host') != [host] or headers.get('Origin', 'http://' + host) != 'http://' + host
            or headers.get('Sec-Fetch-Site','same-origin') not in ('same-origin','none')
            or headers.get('Sec-Fetch-Dest','empty') != 'empty'):
        return handler.send_json(403, {'error':'LOCAL_ONLY'})
    if url.query or url.fragment:
        return handler.send_json(400, {'error':'NO_PARAMETERS'})
    name = url.path.removeprefix('/api/portal/')
    if name not in {'status','control','catalogue','quality','release','delivery','research','job-review','selection','diagnostic'}:
        return handler.send_json(404, {'error':'UNKNOWN_PROJECTION'})
    try:
        result = read(name, handler.state_dir, preview)
    except (ValueError, RuntimeError, OSError, LookupError, TypeError, ImportError, sqlite3.Error) as error:
        handler.log_error('unavailable %s (%s)', name, type(error).__name__)
        return handler.send_json(503, {'error':'UNVERIFIED_SOURCE'})
    return handler.send_json(200, result)
