import unittest
from unittest.mock import patch
from functools import partial
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from threading import Thread
from domains.portal import desk, diagnostic
from serve import ROOT, StudyPreview


class PreviewRoutes(unittest.TestCase):
    def test_pages(self):
        with ThreadingHTTPServer(('127.0.0.1',0),partial(StudyPreview,directory=str(ROOT))) as server:
            t=Thread(target=server.serve_forever,daemon=True)
            t.start()
            try:
                for path, label in [('selection','customer.js'),('admin','adminShell')]:
                    con=HTTPConnection(*server.server_address, timeout=4)
                    con.request('GET','/apps/web/'+path)
                    res=con.getresponse()
                    self.assertEqual(res.status,200)
                    self.assertEqual(res.getheader('Cache-Control'),'no-store')
                    html=res.read().decode()
                    self.assertIn(label,html)
                    if path=='selection':
                        for text in ('adminShell','app.js','home.js','operations.js','password','login'):
                            self.assertNotIn(text,html)
                    con.close()
            finally:
                server.shutdown()
                t.join()

    def sample(self):
        return {'boards':[dict(day='2020-01-02',ranked=21,rows=[
            dict(code='FAKE'+str(n),id=n,rank=n,move=99,score=1,gp=3,vol=7,riskDay='',status='N',
                 name='sample',event='',change='',reason='example',risk='拆股' if n==1 else '',secret='hidden')
            for n in range(1,24)]) for _ in range(5)],'sources':'secret'}

    def test_minimal_projection(self):
        packet=self.sample()
        view=desk.selection(packet)
        self.assertEqual(set(view),{'boards'})
        for b in view['boards']:
            self.assertEqual((b['total'],b['ranked'],len(b['rows'])),(23,21,20))
            self.assertNotIn('id',b['rows'][0])
        self.assertNotIn('secret',str(view))
        self.assertNotIn('FAKE21',str(view))
        self.assertIsNone(view['boards'][0]['rows'][0]['move'])
        self.assertEqual(view['boards'][1]['rows'][0]['gp'],3)
        self.assertEqual(packet['boards'][0]['rows'][0]['move'],99)

    def test_short_duplicate_or_wrong_order(self):
        for field in ['rank','id','ranked','boards']:
            packet=self.sample()
            if field=='boards':
                packet['boards'].pop()
            elif field=='ranked':
                packet['boards'][1][field]=19
            else:
                packet['boards'][0]['rows'][0][field]=2
            with self.assertRaises(ValueError):
                desk.selection(packet)

    def test_scope(self):
        with patch.object(desk.guard,'require_external_output'):
            for name in ['diagnostic','selection']:
                with self.assertRaises(KeyError):
                    desk.read(name,desk.STATE,False)

    def test_reject_mismatch(self):
        gaps=[dict(method=k,periods='1508' if k.endswith('_r') else '70',still_missing='1',
                   complete_periods='2',revised_price_pp='0.123') for k in diagnostic.METHODS]
        reference=[dict(r,segment='全段',top20_diff_pp='0.123') for r in gaps]
        rows=diagnostic.compare(gaps,reference[::-1])
        self.assertEqual([r['known'] for r in rows],[1399]*3+[30159]*2)
        self.assertEqual(rows[0]['diff_pp'],0.123)
        for field,value in [('top20_diff_pp','0.122'),('method','eq'),('periods','71'),('segment','2015')]:
            with self.assertRaises(ValueError):
                diagnostic.compare(gaps,[dict(reference[0],**{field:value}),*reference[1:]])

    def test_scope_mismatch(self):
        with patch.object(diagnostic.guard,'require_external_output'):
            for receipt in [b'{"formal":true}',b'{"formal":false,"grade":"A"}',
                            b'{"formal":false,"grade":"C","pins":{}}']:
                with patch.object(diagnostic,'bound',return_value=receipt),self.assertRaises(ValueError):
                    diagnostic.summary()

    def test_pin(self):
        with self.assertRaises(ValueError):
            diagnostic.bound(ROOT/'serve.py','0'*64)
