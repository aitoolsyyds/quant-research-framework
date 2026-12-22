"""Isolated, fabricated rows only. No external files, ledger, rankings or network access."""
import csv
import io
import json
import unittest
from unittest.mock import patch
from apps.web.research import build


class ReviewSeparation(unittest.TestCase):
    def setUp(self):
        self.files = {}
        self.pins = {}
        self.boards = [{}]
        top = []
        for name in ('毛利资产比', '同池等权'):
            rows = []
            old = []
            for i in range(1, 22):
                key = str(i)
                rank = key if i <= 20 else ''
                rows.append(dict(永久ID=key,代码='UNIT'+key,信号日='day',截止时间='cut',
                                 研究状态='C 级事后对照',原名次=rank,名次=rank,
                                 得分=str(100-i) if rank else '',说明='test',申报编号='',风险核验=''))
                if rank:
                    top.append(dict(榜单=name,名次=rank,原名次=rank,代码='UNIT'+key,永久ID=key,复验分数=str(100-i)))
                old.append(dict(id=key,code='UNIT'+key,rank=i if rank else None))
            self.boards.append(dict(rows=old,day='day',cutoff='cut',file=name))
            path=build.REVISION/(name+'.csv')
            self.pins[str(path)]='pin-'+name
            self.files[path]=rows
        self.files[build.CROSS/'前20复验.csv']=top
        self.audit=dict(grade='C',formal=False,returns_read=False,verified_rows=42,
                        files={'前20复验.csv':'top'},pins=self.pins)
        self.enterContext(patch.object(build,'require_external_output'))
        self.enterContext(patch.object(build,'verified',side_effect=self.read))

    def read(self,path,pin):
        if path.name=='复验.json':
            self.assertEqual(pin,build.REVIEW_PIN)
            return json.dumps(self.audit).encode()
        self.assertEqual(pin,self.pins.get(str(path),'top'))
        rows=self.files[path]
        buf=io.StringIO()
        writer=csv.DictWriter(buf,fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
        return buf.getvalue().encode()

    def test_separate_empty_and_no_mutation(self):
        original=json.dumps(self.boards)
        x=build.comparison(self.boards)
        self.assertEqual(json.dumps(self.boards),original)
        self.assertEqual(len(x['tables']),2)
        for b in x['tables'].values():
            self.assertEqual(b['ranked'],20)
            self.assertIsNone(b['rows'][-1]['score'])

    def test_wrong_identity_cutoff_duplicate_missing_and_stale_rank(self):
        rows=self.files[build.REVISION/'同池等权.csv']
        for k,v in [('永久ID','2'),('代码','OTHER'),('截止时间','new'),('信号日','later'),
                    ('原名次',''),('名次','0'),('得分',''),('得分','nan'),('研究状态','other')]:
            with self.subTest(field=k,value=v),patch.dict(rows[0],{k:v}):
                with self.assertRaises(ValueError):
                    build.comparison(self.boards)
        rows.pop()
        with self.assertRaises(ValueError):
            build.comparison(self.boards)

    def test_only_review_scope_and_independent_top(self):
        for k,v in [('grade','A'),('formal',True),('returns_read',True),('verified_rows',41)]:
            with self.subTest(field=k),patch.dict(self.audit,{k:v}):
                with self.assertRaises(ValueError):
                    build.comparison(self.boards)
        self.files[build.CROSS/'前20复验.csv'][0]['复验分数']='3'
        with self.assertRaises(ValueError):
            build.comparison(self.boards)
