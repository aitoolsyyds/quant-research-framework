import json
from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from domains.acceptance import business_review as rev, delivery
from domains.control.contracts import digest
from domains.portal import desk

# Synthetic examples only. No writes to production state, no approval route.
ZERO = "2001-01-01T00:00:00Z"
AT = "2001-01-02T00:00:00Z"
END = "2098-12-31T00:00:00Z"
PIN = digest("technical")
NOW = datetime(2026,1,1,tzinfo=UTC)


def item(code, deps):
    return dict(id=code, original_isolated=True, page="overview", states={k: "unverified" if k in ("integration","formal","ui")
                else "passed" for k in delivery.DIMENSIONS}, business_status="依赖待验", criterion="对账",
                recheck_receipt=dict(sha256=PIN, completed=ZERO, passed=True), formal_dependencies=deps)


class BusinessReview(unittest.TestCase):
    def setUp(self):
        self.rows = [item("D00-01", []), item("D00-02", ["D00-01"])]
        self.data = dict(items=self.rows, checklist_sha256=PIN, stage_sha256=PIN)
        self.index = dict(schema="portal-acceptance-v1", scope="real_business",
                          as_of=AT, expires_at=END, checklist=PIN, stage=PIN, items={})
        self.store = {}
        self.release = dict(status="PUBLISHED",version="r1",eligible=["MOM12_1"])
        self.issue(self.rows[0])
        self.issue(self.rows[1])

    def put(self, obj):
        key = digest(obj)
        self.store[key] = obj
        return key

    def issue(self, row, uses=None, *, repeat_actor=False, discontinued=False, decline=False,
              bad_grant=False, bad_formal=False, wrong_receipt=False):
        entries = self.index["items"]
        deps = {k:entries[k]["events"]["review"] for k in row["formal_dependencies"]}
        ev = dict(batch="example", purposes=uses or [], version="r1" if uses else None,
                  upstream=deps, events={})
        code = row["id"]
        binding = digest(dict(feature=code, scope="real_business", code=PIN,
                              criterion=row["criterion"], **{k:v for k,v in ev.items() if k != "events"}))

        def event(role, actor, parent):
            fields = dict(role=role, binding=binding, parent=parent, actor=actor,
                          at=AT, outcome="consumed" if role=="consumed" else "passed")
            if decline and role=="received":
                fields["outcome"]="rejected"
            if wrong_receipt and role=="consumed":
                fields["parent"]=PIN
            scope = "research_trial_v32" if discontinued and role=="input" else "real_business"
            original = self.put(dict(**fields,scope=scope,record={"example":"test-only"}))
            return self.put(dict(**fields,source=original))

        previous = None
        actors = ("supply","produce","receive","receive","produce" if repeat_actor else "review")
        for role, actor in zip(rev.STEPS, actors):
            previous = ev["events"][role] = event(role, actor, previous)
        ev["ui"] = event("browser", "ui", previous)
        claims = dict(binding=binding, scope="business_acceptance", disposition="revoke" if bad_grant else "grant",
                      revision=1, issued_at=ZERO, expires_at=END, issuer="origin")
        auth = self.put(dict(**claims,original=self.put(dict(claims=claims,native_ref="test-only"))))
        parent = digest(dict(review=previous,authorization=auth,ui=ev["ui"],
                             upstream={k:entries[k]["formal"]["decision"] for k in deps}))
        ev["formal"] = dict(authorization=auth,decision=event("formal","origin" if bad_formal else "accept",parent))
        entries[code]=ev

    def verify(self):
        return rev._verify(self.data,self.index,self.store.__getitem__,self.release,set(),NOW)

    def test_complete_and_independent_counts(self):
        result = deepcopy(self.data)
        rev._apply(result,self.verify(),self.index)
        summary = delivery._totals(result["items"])
        self.assertEqual(summary["counts"],dict.fromkeys(delivery.DIMENSIONS,2))
        self.assertEqual(result["business_counts"],{"正式验收通过":2})
        self.assertNotIn("test-only",json.dumps(result))
        self.assertNotIn("synthetic",json.dumps(result))
        self.index["items"]["D00-01"]["formal"]=None
        accepted,approved,errors = self.verify()
        self.assertEqual(len(accepted),2)
        self.assertEqual(approved,{})
        self.assertEqual(errors,{"D00-02":"formal"})

    def test_independent_reviewer_scope_approval_and_parent(self):
        for mutation in ("repeat_actor","discontinued","decline","wrong_receipt","bad_grant","bad_formal"):
            with self.subTest(mutation):
                self.issue(self.rows[1],**{mutation:True})
                checked,passed,errors=self.verify()
                self.assertEqual(set(passed),{"D00-01"})
                self.assertEqual(set(errors),{"D00-02"})
                self.assertEqual(len(checked),2 if mutation.startswith("bad_") else 1)

    def test_no_self_certification_and_no_approval_without_ui(self):
        child = self.index["items"]["D00-02"]
        child["ui"]=None
        self.assertEqual(len(self.verify()[1]),1)
        child["upstream"]={"D00-01":digest("other")}
        self.assertEqual(self.verify()[2],{"D00-02":"upstream"})
        self.rows[0]["recheck_receipt"]["passed"]=False
        self.assertFalse(self.verify()[0])

    def test_controls_and_release_are_independent(self):
        self.rows[1]["id"]="D00-05"
        self.index["items"].pop("D00-02")
        self.issue(self.rows[1])
        self.assertEqual(self.verify()[2],{"D00-05":"control"})
        self.rows[1]["id"]="D00-02"
        self.index["items"].pop("D00-05")
        self.rows[1]["business_status"]="待正式数据交接"
        self.issue(self.rows[1])
        self.assertEqual(self.verify()[2],{"D00-02":"release"})
        self.issue(self.rows[1],["MOM12_1"])
        self.assertEqual(len(self.verify()[1]),2)
        for key,value in (("status","UNPUBLISHED"),("version","r2"),("eligible",[])):
            with patch.dict(self.release,{key:value}):
                self.assertEqual(self.verify()[2],{"D00-02":"release"})

    def test_stale_wrong_source_and_corruption(self):
        for field,value in (("as_of",END),("expires_at",AT),("scope","trial"),("stage","x"),
                            ("checklist","x"),("items",{"foreign":{}})):
            with self.subTest(field), patch.dict(self.index,{field:value}), self.assertRaises(ValueError):
                self.verify()
        self.store.pop(self.index["items"]["D00-01"]["events"]["input"])
        self.assertEqual(self.verify()[2],{"D00-01":"invalid","D00-02":"upstream"})

    def test_pinned_rotation_and_revocation_on_real_reader_with_temporary_state(self):
        # Match the full shape and exercise the authenticated file reader on test-only paths.
        with TemporaryDirectory() as temp:
            path = Path(temp).resolve()
            config = path/"test-anchor.json"
            self.enterContext(patch.object(rev,"ANCHOR", config))
            self.enterContext(patch.object(rev.storage,"STATE",path))
            self.enterContext(patch.object(rev.storage,"verify_state",return_value=path))
            self.enterContext(patch.object(rev,"_controls",return_value=set()))
            self.enterContext(patch.object(rev,"release_status",return_value=self.release))
            result=dict(total=148,issues=[],**self.data)
            self.rows.extend(item("F03-"+str(i),[]) for i in range(146))

            def fetch():
                value=deepcopy(result)
                rev.project(value,path)
                return value["review"]["status"], delivery._totals(value["items"])["counts"]["formal"]

            def pin():
                key = self.put(deepcopy(self.index))
                for name,body in self.store.items():
                    (path/("portal-"+name+".json")).write_text(json.dumps(body))
                config.write_text(json.dumps(dict(schema="reviewed-acceptance-v1",sha256=key)))
                config.chmod(0o600)

            self.assertEqual(fetch(),("absent",0))
            pin()
            self.assertEqual(fetch(),("verified",2))
            config.chmod(0o666)
            self.assertEqual(fetch(),("invalid",0))
            pin()
            with patch.object(rev,"_anchor",side_effect=[digest(self.index),None]):
                self.assertEqual(fetch(),("invalid",0))
            bad=self.index["items"]["D00-02"]["events"]["output"]
            (path/("portal-"+bad+".json")).write_text("{}")
            self.assertEqual(fetch(),("partial",1))
            del self.index["items"]["D00-02"]
            pin()
            self.assertEqual(fetch(),("verified",1))
            config.unlink()
            self.assertEqual(fetch(),("absent",0))
            config.write_text('{"sha256":"a","sha256":"b"}')
            self.assertEqual(fetch(),("invalid",0))

    def test_read_endpoint_does_not_accept_web_evidence(self):
        with patch.object(delivery, "summary",return_value={"total":148}) as projection:
            self.assertEqual(desk.read("delivery", Path("isolated"), True), {"total":148})
            self.assertEqual(projection.call_args.kwargs["state"],Path("isolated"))
        with self.assertRaises(TypeError):
            desk.read("delivery",Path("isolated"),True,approved=True)

    def test_trial_nested_in_an_attested_record_is_still_excluded(self):
        for value in ({"revoked":True}, {"meta":[{"schema":"research_trial_v32"}]},
                      {"source":"07T"}, {"fixture":True}, {"status":"research_only"},
                      {"source":{"synthetic":True}}, {"source":"research-watch-v3"}):
            with self.subTest(value), self.assertRaises(ValueError):
                rev._check_original(value)
