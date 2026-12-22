"""Scope tests for the local read-only Portal, without a live account or data volume."""
from functools import partial
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from threading import Thread
import unittest
from unittest.mock import patch

from domains.portal import desk
from serve import ROOT, StudyPreview


class ResearchPortal(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(('127.0.0.1', 0),partial(StudyPreview,directory=str(ROOT)))
        cls.thread = Thread(target=cls.server.serve_forever,daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.thread.join()
        cls.server.server_close()

    def fetch(self, path, status, method='GET', **headers):
        conn = HTTPConnection(*self.server.server_address, timeout=3)
        try:
            conn.request(method, path, headers=headers)
            res=conn.getresponse()
            self.assertEqual(res.status,status,path)
            data=res.read()
            if path.startswith('/api/'):
                self.assertEqual(res.getheader('Cache-Control'),'no-store')
            return data
        finally:
            conn.close()

    def test_preview_has_no_business_routes(self):
        for path in ('/api/workspace','/api/control/overview','/api/dev-version','/api/research-history'):
            self.fetch(path,403)
        self.fetch('/api/portal/unknown',404)
        for method in ('POST','PATCH','DELETE','PUT'):
            self.fetch('/api/portal/research',405,method)
        self.fetch('/apps/web/research/build.py',404)
        self.fetch('/apps/web/../../local/control.sqlite3',404)

    def test_checks_before_access(self):
        with patch.object(desk,'read') as read:
            for headers in ({'Host':'other.local'},{'Origin':'https://other.local'},
                            {'Sec-Fetch-Site':'cross-site'},{'Sec-Fetch-Dest':'iframe'}):
                self.fetch('/api/portal/research',403,**headers)
            self.fetch('/api/portal/control?trusted=1',400)
            self.fetch('/api/portal/quality?path=/tmp',400)
            read.assert_not_called()

    def test_current_response_never_cached(self):
        with patch.object(desk,'read',side_effect=[dict(count=5),RuntimeError('/private/path'),dict(count=6)]):
            self.assertIn(b'5',self.fetch('/api/portal/research',200))
            self.assertNotIn(b'private',self.fetch('/api/portal/research',503))
            self.assertEqual(self.fetch('/api/portal/research',200,'HEAD'),b'')

    def test_source_and_handlers(self):
        html=self.fetch('/apps/web/',200).decode()
        self.assertEqual(html.count('id="portal"'),1)
        self.assertIn('澜川研究台',html)
        self.assertNotIn('type="application/json"',html)
        for name in ['research','release','catalogue','quality']:
            with self.assertRaises(ValueError):
                desk.read(name,ROOT,True)

    def test_wrong_device(self):
        with patch.object(desk.guard,'require_external_output',side_effect=RuntimeError()):
            self.assertFalse(desk.read('status',desk.STATE,True)['external'])
            for name in ['research','release','catalogue','quality']:
                with self.assertRaises(RuntimeError):
                    desk.read(name,desk.STATE,True)
