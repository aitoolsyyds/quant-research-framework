"""Use the frozen StudyPreview selection route. Do not start its production server or stores."""
import json
from pathlib import Path
from urllib.parse import urlsplit
import launch
import receipt as r, journal, versions
HERE=Path(__file__).resolve().parent
ROOT=launch.BASE
ROUTE=urlsplit(launch.URL).path
PINS={
'launch.py':'05fd1afcc2f9323ddff55d2d62c5fbfc2927624800e702056d3c57aa6e6d7823',
'serve.py':'e18b186cc2beee203fc66c7e0e8aca4d01e9aadee5b41240e4218b8568f7b462',
'apps/web/research/customer.html':'eac4f928da82251e8b880cf9a9e242a71d39305a566381a65ef89de9aa2864e7',
'apps/web/research/theme.css':'8de70b65ec42b63f143ae99acd64ba69974ef2f7031c0ecdb94010386b79d94d',
'apps/web/research/desk.css':'3ce1860b334b3987a5e8e7127e319f3a3ddc651e17bb4a2f0efe360da4b2e830',
'apps/web/research/selection.js':'90eebca616df7b5bb62215ae9617151c8b702837f069cfca3ba2b6c6aafc2eea',
'apps/web/research/customer.js':'a1148bef23834367a888364cf101184d5fd8453688fa77024a0091bfd69a5e57'}
def asset(name):
    data=r.raw_file(ROOT,name)
    if r.sha(data)!=PINS[name]:raise ValueError('original portal changed')
    return data
class Selection:
    def __init__(self,handler):
        self.server,self.headers,self.path=handler.server,handler.headers,handler.path
        self.result=None
    def send_json(self,status,result):raise ValueError('unapproved preview')
    def send_body(self,status,mime,body):
        if status!=200 or mime!='text/html' or r.sha(body)!=PINS['apps/web/research/customer.html']:
            raise ValueError('shell')
        self.result=(mime,body)
def dispatch(handler,reader):
    if handler.headers.get_all('Host')!=['127.0.0.1:'+str(handler.server.server_port)]:raise ValueError('local')
    if handler.path==ROUTE:
        for name in PINS:asset(name)
        preview=Selection(handler)
        launch.StudyPreview.do_GET(preview)
        return preview.result
    if handler.path=='/api/portal/selection' and handler.headers.get('X-MVP')=='1':
        x=reader.refresh()
        evidence=[e for e in journal.history() if e['checked']==x['checked'] and e['task']==x['task']]
        if (len(evidence)!=1 or evidence[0].get('version_key')!=x['version_key']
            or versions.verify(evidence[0],versions.area())!='verified'
            or evidence[0].get('display_digest')!=versions.display_digest(x)
            or x.get('display_digest')!=evidence[0].get('display_digest')
            or evidence[0]['freshness']!=x['freshness'] or evidence[0]['availability']!=x['availability']):
            raise OSError('unverified presentation')
        # Route exposes audited availability only. Diagnostic rows stay on their own page.
        result=dict(request_id=x.get('request_id'),task=x['task'],checked=x['checked'],version=x['version_key'],current=False,
            lines=x['availability'],calendar_plan=x['calendar_plan'],calendar_checked=x['calendar_checked'],freshness=x['freshness'],historical=x['personal']['state'])
        return 'application/json',json.dumps(result).encode()
    if handler.path in ('/apps/web/research/theme.css','/apps/web/research/desk.css','/apps/web/research/selection.js'):
        return ('text/css' if handler.path.endswith('.css') else 'text/javascript'),asset(handler.path[1:])
    if handler.path=='/apps/web/research/customer.js':
        asset(handler.path[1:])
        return 'text/javascript',r.raw_file(HERE,'selection_entry.js')
    raise ValueError('no route')
