from dataclasses import replace
from hashlib import sha256
import json
import unittest

from domains.data_support.evidence_access import AccessDenial, EvidenceAccess, EvidenceGrant, ReviewedExcerpt


PAPER = "arXiv:2612.01234v2"
VERSION = "fixture-revision-2"
SOURCE = "a" * 64
AVAILABLE = "2026-12-11T21:12:00+00:00"
NOW = "2026-12-13T02:00:00+00:00"
NO_EXPORT = "synthetic confidential paragraph outside review"
PASSWORD = "fake-password-value-782"
SESSION = "fake-session-value-371"
PRIVATE_TEXT = "nonpattern-sensitive-customer-name"
PAGE_7 = f"{NO_EXPORT}\nTable 3: Net margin 42.5%.\n"
PAGE_8 = "Table 4: Net margin 142.50%. "
PAGE_9 = (f"Gross margin 12.5%. password={PASSWORD}\n"
          f"Cookie: sessionid={SESSION}\nClient {PRIVATE_TEXT}\n")
FIXTURE_LOCATOR = "https://arxiv.org/pdf/2612.01234v2#page=7&table=3"


def fixture_chunk(page, text, start=0, source=SOURCE):
    end = start + len(text)
    identity = sha256(f"{source}:{page}:{start}:{end}:{text}".encode()).hexdigest()
    return {
        "chunk_id": identity, "source_hash": source, "page_number": page, "text": text,
        "start_char": start, "end_char": end, "block_boxes": [],
        "screenshot_path": "/fixture/screenshot.png", "image_paths": ["/fixture/image.png"],
    }


class EvidenceAccessTests(unittest.TestCase):
    def setUp(self):
        physical_pages = {
            2: "Alpha 11: synthetic formula.",
            7: PAGE_7,
            8: PAGE_8,
            9: PAGE_9,
            10: "Alpha 1: synthetic fixed formula.",
        }
        self.index = {
            "manifest": {
                "source_id": PAPER, "revision_id": VERSION, "source_sha256": SOURCE,
                "available_at": AVAILABLE, "received_at": AVAILABLE,
                "input_path": "/fixture/not-an-input.pdf", "source_uri": "file:///fixture/private.pdf",
                "source_receipt_sha256": "b" * 64, "permission": "fixture_local",
                "page_count": 10, "chunk_count": len(physical_pages),
            },
            "pages": {str(number): text for number, text in physical_pages.items()},
            "chunks": [fixture_chunk(number, text) for number, text in physical_pages.items()],
        }
        self.body = self.encode_index()
        private_start = PAGE_9.index(PRIVATE_TEXT)
        self.grant = EvidenceGrant(
            PAPER, VERSION, SOURCE, self.digest(), AVAILABLE,
            frozenset({"search", "check_access", "export.report", "export.log", "export.run_manifest"}),
            (
                ReviewedExcerpt(2, 0, len(physical_pages[2])),
                ReviewedExcerpt(7, PAGE_7.index("Table 3"), len(PAGE_7), "3"),
                ReviewedExcerpt(8, 0, len(PAGE_8), "4"),
                ReviewedExcerpt(9, 0, len(PAGE_9), redact=((private_start, private_start + len(PRIVATE_TEXT)),)),
                ReviewedExcerpt(10, 0, len(physical_pages[10])),
            ),
        )
        self.context = object()
        self.auth_requests = []
        self.read_calls = []
        self.access = EvidenceAccess(self.verify, self.read)

    def encode_index(self):
        # Exact JSON encoding used by paper_revision.body in knowledge_adapter.py.
        return json.dumps(self.index, sort_keys=True, ensure_ascii=False)

    def digest(self):
        return sha256(self.body.encode()).hexdigest()

    def rebind_index(self):
        self.body = self.encode_index()
        self.grant = replace(self.grant, index_sha256=self.digest())

    def verify(self, request, context):
        self.auth_requests.append(request)
        if context is not self.context:
            return AccessDenial.ACCOUNT_MISMATCH
        if request.secret_ref not in (None, "secret:fixture-vault-item"):
            return AccessDenial.SECRET_REF_DENIED
        return replace(self.grant, secret_ref=request.secret_ref)

    def read(self, source_id, revision_id):
        self.read_calls.append((source_id, revision_id))
        return self.body

    def search(self, query, /, **params):
        return self.access.search(
            {"paper_id": PAPER, "revision_id": VERSION, "query": query, **params},
            context=self.context, now=NOW,
        )

    def test_D09_17_ok(self):
        """相关片段、引用和未找到事项。"""
        result = self.search("Net margin")
        self.assertEqual(result["status"], "matches")
        self.assertEqual(result["missing"], [])
        self.assertEqual([item["page"] for item in result["hits"]], [7, 8])
        self.assertEqual(result["hits"][0]["locator"], FIXTURE_LOCATOR)
        self.assertEqual(result["hits"][0]["excerpt"], "Table 3: Net margin 42.5%.\n")
        miss = self.search("cash flow")
        self.assertEqual((miss["status"], miss["hits"], miss["missing"]),
                         ("no_match", [], ["KNOWLEDGE_NO_REVIEWED_MATCH"]))
        self.assertNotIn("cash flow", json.dumps(miss))

    def test_D09_17_error(self):
        """索引旧于资料时提示陈旧；无资料不编造答案。"""
        self.index["manifest"]["revision_id"] = "fixture-revision-1"
        self.index["manifest"]["source_sha256"] = "c" * 64
        self.rebind_index()
        result = self.search("42.5%")
        self.assertEqual((result["status"], result["reason"], result["hits"]),
                         ("stale_index", "KNOWLEDGE_INDEX_STALE", []))
        self.body = None
        result = self.search("42.5%")
        self.assertEqual((result["status"], result["missing"], result["hits"]),
                         ("missing_index", ["KNOWLEDGE_INGEST_REQUIRED"], []))

    def test_D09_17_acceptance(self):
        """查询已知数字能定位到正确页表和版本。"""
        result = self.search("42.5%", table="3", page=7, as_of="2026-12-12T08:12:00+11:00")
        self.assertEqual((result["source_id"], result["revision_id"], result["source_sha256"],
                          result["index_sha256"], result["available_at"]),
                         (PAPER, VERSION, SOURCE, self.digest(), AVAILABLE))
        self.assertEqual(result["decision_at"], AVAILABLE)
        hit, = result["hits"]
        self.assertEqual((hit["page"], hit["table"], hit["locator"]), (7, "3", FIXTURE_LOCATOR))
        offset = hit["exact_text_offset"]
        self.assertEqual(PAGE_7[offset:offset + len(hit["excerpt"])], hit["excerpt"])
        self.assertEqual(self.search("42.5%", table="4")["hits"], [])
        self.assertEqual(self.search("42.5%", page=8)["hits"], [])
        self.assertEqual([hit["page"] for hit in self.search("42.5")["hits"]], [7])
        self.assertEqual([hit["page"] for hit in self.search("142.50%")["hits"]], [8])

    def test_D09_18_ok(self):
        """访问登记及边界检查。"""
        params = {"paper_id": PAPER, "revision_id": VERSION, "secret_ref": "secret:fixture-vault-item"}
        receipt = self.access.check_access(params, context=self.context, now=NOW)
        self.assertEqual(receipt, {
            "operation": "check_access", "status": "allowed", "reason": None, "source_id": PAPER,
            "revision_id": VERSION, "decision_at": NOW, "checked_at": NOW, "secret_ref": params["secret_ref"],
        })
        self.assertEqual(self.auth_requests[0].secret_ref, params["secret_ref"])
        self.assertEqual(self.read_calls, [])

    def test_D09_18_error(self):
        """权限不足保留真实原因，不复制凭据绕过。"""
        params = {"paper_id": PAPER, "secret_ref": "secret:fixture-vault-item"}
        receipt = self.access.check_access(params, context={"approved": True}, now=NOW)
        self.assertEqual(receipt, {"operation": "check_access", "status": "denied",
                                   "reason": "ACCOUNT_MISMATCH", "checked_at": NOW})
        denied_ref = self.access.check_access(
            {**params, "secret_ref": "secret:other-item"}, context=self.context, now=NOW,
        )
        self.assertEqual(denied_ref["reason"], "SECRET_REF_DENIED")
        self.assertNotIn("other-item", json.dumps(denied_ref))
        self.assertEqual(self.read_calls, [])

    def test_D09_18_acceptance(self):
        """导出报告、日志和运行清单不包含密钥或会话凭据。"""
        for artifact in ("report", "log", "run_manifest"):
            with self.subTest(artifact=artifact):
                result = self.access.export(
                    artifact, {"paper_id": PAPER, "query": "Gross margin"}, context=self.context, now=NOW,
                )
                self.assertEqual(set(result), {"status", "reason", "missing", "receipt", "source_id", "revision_id",
                                               "source_sha256", "index_sha256", "available_at", "decision_at",
                                               "consumer", "artifact", "hits"})
                self.assertEqual(set(result["hits"][0]), {"chunk_id", "page", "table", "locator", "exact_text_offset"})
                self.assertEqual(result["receipt"]["operation"], f"export.{artifact}")
                for prohibited in (PASSWORD, SESSION, PRIVATE_TEXT, NO_EXPORT, "/fixture/", "Gross margin"):
                    self.assertNotIn(prohibited, json.dumps(result, allow_nan=False))

    def test_legacy_default_query_and_exact_alpha_number(self):
        def legacy_verify(request, context):
            self.assertEqual(request.source_id, "arXiv:1601.00991v3")
            return AccessDenial.LICENSE_DENIED

        legacy_default = EvidenceAccess(legacy_verify, self.read).search({}, context=self.context, now=NOW)
        self.assertEqual(legacy_default["reason"], "LICENSE_DENIED")
        result = self.access.search({"paper_id": PAPER}, context=self.context, now=NOW)
        self.assertEqual(result["consumer"], "01")
        self.assertEqual([hit["page"] for hit in result["hits"]], [10])
        self.assertEqual([hit["page"] for hit in self.search("Alpha#11")["hits"]], [2])
        self.assertEqual(self.search("Alpha 111")["hits"], [])

    def test_body_redaction_precedes_search_and_preserves_location(self):
        hit, = self.search("Gross margin")["hits"]
        self.assertEqual((hit["page"], hit["exact_text_offset"], hit["redacted"]), (9, 0, True))
        self.assertIn("Gross margin 12.5%", hit["excerpt"])
        for prohibited in (PASSWORD, SESSION, PRIVATE_TEXT):
            self.assertNotIn(prohibited, hit["excerpt"])
            self.assertEqual(self.search(prohibited)["hits"], [])
        for outside_review in (NO_EXPORT, "confidential paragraph"):
            result = self.search(outside_review)
            self.assertEqual(result["hits"], [])
            self.assertNotIn(outside_review, json.dumps(result))

    def test_redaction_covers_value_when_label_is_outside_review(self):
        excerpt = ReviewedExcerpt(9, PAGE_9.index(PASSWORD) + 2, len(PAGE_9),
                                  redact=(self.grant.excerpts[3].redact[0],))
        self.grant = replace(self.grant, excerpts=(excerpt,))
        hit, = self.search("Client")["hits"]
        self.assertTrue(hit["redacted"])
        self.assertNotIn(PASSWORD[2:], hit["excerpt"])

    def test_paths_and_forged_authentication_inputs_are_rejected_before_callbacks(self):
        for payload in (
            {"path": "/fixture/private.pdf"}, {"paper_id": "../../private.pdf"}, {"paper_id": "file:///private"},
            {"paper_id": "C:\\fixture\\private.pdf"}, {"paper_id": "C:private.pdf"}, {"revision_id": "/fixture/v1"},
            {"table": "https://example.test/tables/3"}, {"approved": True}, {"query": []},
            {"page": True}, {"top_k": 0}, {"top_k": 4},
        ):
            with self.subTest(payload=payload):
                result = self.search("42.5%", **payload)
                self.assertEqual((result["status"], result["hits"]), ("denied", []))
        for params in ({"secret_ref": "file:///fixture/secret"}, {"secret_ref": PASSWORD}, {"token": PASSWORD}):
            receipt = self.access.check_access(params, context=self.context, now=NOW)
            self.assertEqual(receipt["status"], "denied")
            self.assertNotIn(PASSWORD, json.dumps(receipt))
        self.assertEqual(self.auth_requests, [])
        self.assertEqual(self.read_calls, [])

    def test_runtime_verification_rechecks_revocation_and_export_scope(self):
        self.assertEqual(self.search("42.5%")["status"], "matches")
        self.grant = replace(self.grant, operations=frozenset({"search"}))
        result = self.access.export("report", {"paper_id": PAPER, "query": "42.5%"}, context=self.context, now=NOW)
        self.assertEqual(result["reason"], "AUTHORIZATION_GRANT_MISMATCH")
        self.access = EvidenceAccess(lambda *_: AccessDenial.REVOKED, self.read)
        denial = self.search("42.5%")
        self.assertEqual((denial["reason"], denial["hits"]), ("AUTHORIZATION_REVOKED", []))
        self.assertEqual(self.read_calls, [(PAPER, VERSION)])

    def test_host_cannot_unintentionally_return_unbound_or_plain_grant(self):
        for grant in (True, {"approved": True}, replace(self.grant, source_id="other"),
                      replace(self.grant, revision_id="another-version"),
                      replace(self.grant, secret_ref="secret:unrequested"),
                      replace(self.grant, index_sha256="not-a-digest")):
            with self.subTest(type=type(grant)):
                self.access = EvidenceAccess(lambda *_: grant, self.read)
                self.assertEqual(self.search("42.5%")["reason"], "AUTHORIZATION_GRANT_MISMATCH")
        self.assertEqual(self.read_calls, [])

    def test_callback_failure_receipts_sanitize_messages(self):
        def forbidden(*_):
            raise PermissionError(f"/fixture/private: {PASSWORD}")

        def broken(*_):
            raise RuntimeError(f"/fixture/private: {SESSION}")

        for verify, reader, expected in (
            (forbidden, self.read, "UPSTREAM_PERMISSION_DENIED"),
            (broken, self.read, "AUTHORIZATION_VERIFIER_FAILED"),
            (self.verify, forbidden, "UPSTREAM_PERMISSION_DENIED"),
            (self.verify, broken, "KNOWLEDGE_INDEX_READ_FAILED"),
        ):
            self.access = EvidenceAccess(verify, reader)
            result = self.search("42.5%")
            self.assertEqual(result["reason"], expected)
            self.assertEqual(result["hits"], [])
            for prohibited in (PASSWORD, SESSION, "/fixture/"):
                self.assertNotIn(prohibited, json.dumps(result))

    def test_time_boundary_and_conflicting_alias(self):
        for params, reason in (
            ({"as_of": "2026-12-11T21:11:59+00:00"}, "KNOWLEDGE_SOURCE_UNAVAILABLE_AT_DECISION"),
            ({"as_of": "2026-12-14T00:00:00Z"}, "KNOWLEDGE_SOURCE_UNAVAILABLE_AT_DECISION"),
            ({"as_of": "2026-12-12T00:00:00"}, "KNOWLEDGE_DECISION_AT_INVALID"),
            ({"as_of": AVAILABLE, "decision_at": NOW}, "KNOWLEDGE_DECISION_AT_INVALID"),
        ):
            with self.subTest(params=params):
                self.assertEqual(self.search("42.5%", **params)["reason"], reason)
        self.assertEqual(self.read_calls, [])
        result = self.search("42.5%", as_of=AVAILABLE, decision_at="2026-12-11T21:12:00Z")
        self.assertEqual(result["status"], "matches")

    def test_publication_before_actual_receipt_does_not_make_index_visible(self):
        public = "2026-12-11T21:05:00Z"
        self.index["manifest"]["available_at"] = public
        self.rebind_index()
        self.assertEqual(self.search("42.5%", as_of="2026-12-11T21:06:00Z")["reason"],
                         "KNOWLEDGE_SOURCE_UNAVAILABLE_AT_DECISION")
        self.assertEqual(self.read_calls, [])
        self.assertEqual(self.search("42.5%", as_of=AVAILABLE)["status"], "matches")
        self.grant = replace(self.grant, available_at=public)
        self.assertEqual(self.search("42.5%")["status"], "stale_index")

    def test_digest_tampering_and_cross_source_binding(self):
        self.body += " "
        self.assertEqual(self.search("42.5%")["reason"], "KNOWLEDGE_INDEX_HASH_CHANGED")
        self.index["manifest"]["source_id"] = "unrelated-fixture"
        self.rebind_index()
        result = self.search("42.5%")
        self.assertEqual((result["reason"], result["hits"]), ("KNOWLEDGE_INDEX_WRONG_SOURCE", []))

    def test_wrong_page_and_ambiguous_offset_cannot_fabricate_a_citation(self):
        self.index["chunks"][1] = fixture_chunk(7, PAGE_8)
        self.rebind_index()
        result = self.search("42.5%")
        self.assertEqual((result["reason"], result["hits"]), ("KNOWLEDGE_CITATION_NOT_ON_PAGE", []))
        repeated = "Net margin 42.5%."
        self.index["pages"]["7"] = repeated + " " + repeated
        self.index["chunks"][1] = fixture_chunk(7, repeated, start=1)
        self.grant = replace(self.grant, excerpts=(ReviewedExcerpt(7, 0, len(repeated), "3"),))
        self.rebind_index()
        self.assertEqual(self.search("42.5%")["reason"], "KNOWLEDGE_CITATION_NOT_ON_PAGE")
        self.index["chunks"][1] = fixture_chunk(7, repeated, start=0)
        self.rebind_index()
        self.assertEqual(self.search("42.5%")["hits"][0]["exact_text_offset"], 0)

    def test_missing_review_and_unsafe_review_metadata(self):
        original = self.grant
        self.grant = replace(original, excerpts=())
        self.assertEqual(self.search("42.5%")["status"], "no_match")
        for excerpt, reason in (
            (ReviewedExcerpt(7, 0, 10000), "KNOWLEDGE_REVIEW_RANGE_INVALID"),
            (ReviewedExcerpt(7, 0, len(PAGE_7), "/fixture/private"), "KNOWLEDGE_REVIEW_RANGE_INVALID"),
            (ReviewedExcerpt(7, 0, len(PAGE_7), redact=((99, 100),)), "KNOWLEDGE_REDACTION_INVALID"),
        ):
            self.grant = replace(original, excerpts=(excerpt,))
            self.assertEqual(self.search("42.5%")["reason"], reason)

    def test_invalid_export_destination_never_reaches_dependencies(self):
        result = self.access.export("/fixture/export.json", {"paper_id": PAPER}, context=self.context, now=NOW)
        self.assertEqual(result["reason"], "UNKNOWN_EXPORT_ARTIFACT")
        self.assertNotIn("/fixture/", json.dumps(result))
        self.assertEqual((self.auth_requests, self.read_calls), ([], []))


if __name__ == "__main__":
    unittest.main()
