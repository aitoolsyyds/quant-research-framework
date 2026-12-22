"""Offline desk evidence from existing synthetic fixtures. No production credentials or stores."""

from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import test_quant_factors as roster
import test_support_evidence_access as access
import test_support_integration as delivery
import test_support_sources as feed
from domains.control import contracts
from domains.data_support import pipeline, snapshots, storage, universe
from domains.investment import service as investment
from domains.quant import service as quant


def _check(condition, reason):
    if not condition:
        raise AssertionError(reason)


def _row(label, value, proof):
    return {"label": label, "value": value, "proof": proof}


def _batches():
    case = feed.SourceSupportTests()
    case.setUp()
    first = case.acquire()
    body, original = case.batches.read_with_receipt(first["batch_id"], purpose="research", as_of=feed.ACQUIRED)
    retry = case.acquire(at=feed.REVISED)
    again, receipt = case.batches.read_with_receipt(retry["batch_id"], purpose="research", as_of=feed.REVISED)
    _check(first == original == retry == receipt and first["status"] == "acquired", "批次回执变化")
    _check(body == again == feed.ORIGINAL and sha256(again).hexdigest() == first["sha256"]
           and first["row_count"] == 1 and first["byte_count"] == len(body), "重试原件变化")
    case.reader.assert_called_once_with(case.locator, case.scope)
    scope = first["scope"]
    rows = [
        _row("虚构来源收件", f'{scope["source_id"]} · {scope["dataset_id"]} · {first["row_count"]} 行 · '
             f'{first["acquired_at"]}', first["batch_id"] + " · " + first["terms_ref"]),
        _row("同批次重试", f'两次读回均为 {len(again)} 字节，来源读取 {case.reader.call_count} 次', retry["sha256"]),
    ]
    faults = [
        ("rate_limited", feed.ReadFailure("rate_limited", response_code=429, retry_after_seconds=60), "请求限流"),
        ("quota_exhausted", feed.ReadFailure("quota_exhausted", response_code=402), "额度耗尽"),
        ("authentication_failed", feed.ReadFailure("authentication_failed", response_code=401), "鉴权失败"),
        ("access_denied", PermissionError(), "访问被拒"),
        ("corrupt_file", replace(feed.raw(), expected_sha256="0"*64), "文件摘要不符"),
    ]
    failures = []
    for i, (expected, outcome, title) in enumerate(faults, 1):
        case.reader.side_effect = [outcome]
        event = case.acquire(f"fault-{i}")
        failures.append(event)
        _check(event["status"] == expected and event["scope"] == scope, "来源异常未分开记录")
        detail = title
        if isinstance(outcome, feed.ReadFailure):
            _check(event["response_code"] == outcome.response_code, "响应码不符")
            detail += f' · 响应码 {event["response_code"]}'
        if expected == "rate_limited":
            _check(event["retry_after_seconds"] == 60, "限流等待信息丢失")
            detail += f' · 等待 {event["retry_after_seconds"]} 秒'
        if expected == "corrupt_file":
            _check(event["reason"] == "digest_mismatch", "损坏原因不符")
        rows.append(_row("读取拒绝", detail, event["batch_id"] + " · " + event["status"]))
    denied = case.make_batches().acquire("denied", case.scope, case.release, at=feed.ACQUIRED)
    _check(denied["status"] == "missing_license" and case.batches.failed_requests() == failures,
           "许可或失败记录不符")
    _check(case.reader.call_count == 1 + len(faults)
           and all(c.args == (case.locator, case.scope) for c in case.reader.call_args_list)
           and case.batches.read_batch(first["batch_id"], purpose="research", as_of=feed.REVISED) == body,
           "读取次数、范围或已有内容发生变化")
    rows.append(_row("许可缺失", "缺少许可，未额外读取来源", denied["batch_id"] + " · " + denied["status"]))
    return rows


def _deliveries():
    case = delivery.CrossModuleTests()
    try:
        case.setUp()
        # Use the original test licenses unchanged. Both consumers see the same replay cutoff.
        times = dict(received_at=roster.BEFORE, processed_at=roster.BEFORE)
        case.scope = roster.scope(["ABC"], data_version=case.plan["versions"]["dataset_commit"], **times)
        case.dataset = dict(version=case.scope["data_version"], records=[roster.listing("ABC", **times)])
        case.plan.update(mode="replay", as_of=delivery.NOW)
        population = universe.build_universe_snapshot(case.dataset, case.scope, delivery.NOW, replay=True)
        versions = case.plan["versions"]
        versions["universe_version"] = population["snapshot_sha256"]
        packet = case.prepare()
        pin = sha256(packet.encode()).hexdigest()
        case.db.execute("BEGIN")
        contracts.install(case.db)
        inbox = {}
        for module in ("01", "02"):
            entry = pipeline.record_handoff(
                case.db, packet, case.batches, receiver=module, transfer_id="to-" + module,
                receipt_id="recv-" + module, expected_sha256=pin, **case.ctx)
            _check(entry["status"] == "received" and entry["receiver"] == module
                   and entry["source_ref"] == "sha256:" + pin, "独立收件记录不符")
            inbox[module] = entry
        case.db.execute("PRAGMA query_only=ON")
        first = investment.read_close(packet, case.batches, case.dataset, case.scope,
                                      expected_sha256=pin, instrument_id="ABC", **case.ctx)
        checked = pipeline.check_delivery(packet, case.batches, receiver="02", expected_sha256=pin, **case.ctx)
        _check(checked["accepted"] and checked["versions"] == versions, "量化接收版本不符")
        body = json.loads(checked["packet"])
        _, second = quant._delivery_pair(case.db, inbox["02"]["receipt_id"], body, pin, delivery.NOW)
        # Only the read-only pool projection, no strategy, score, budget or trading calls.
        inputs = dict(scope=dict(case.scope, version=population["snapshot_sha256"]),
                      records=deepcopy(case.dataset["records"]))
        pool = quant._project_delivery("pool", body, second, inputs)
        _check(second == inbox["02"] and first["as_of"] == second["as_of"] == body["as_of"]
               and first["source_sha256"] == checked["sha256"] == pin and not first["execution_eligible"]
               and first["instrument_id"] in pool["members"] and first["price"] == body["records"][0]["values"]["price"]
               and pool["data_version"] == versions["dataset_commit"]
               and pool["universe_version"] == versions["universe_version"]
               and snapshots.digest(body["records"]) == case.plan["records_digest"], "双消费者来源、日期或内容不符")
        rows = [
            _row("投资研究只读接收", f'{first["instrument_id"]} · {first["as_of"]} · 仅拆股调整口径',
                 inbox["01"]["receipt_id"] + " · " + first["source_sha256"]),
            _row("量化股票池核对", f'{len(pool["members"])} 个成员 · {second["as_of"]} · 数据版 {pool["data_version"]}',
                 second["receipt_id"] + " · " + checked["sha256"]),
            _row("同源快照", f'{checked["source_ref"]} · 快照 {checked["snapshot_id"]} · 规则 {versions["rule_version"]}',
                 body["data"]["records_digest"]),
        ]
        try:
            quant._delivery_pair(case.db, inbox["01"]["receipt_id"], body, pin, delivery.NOW)
        except ValueError as exc:
            _check(str(exc) == "UNPAIRED_DELIVERY", "错配接收方拒绝原因异常")
            rows.append(_row("回执错配", "量化模块拒绝投资研究的收件编号", str(exc) + " · " + inbox["01"]["receipt_id"]))
        else:
            raise AssertionError("接收方可以混用回执")
        bad = deepcopy(case.plan)
        bad["rules"]["fields"]["price"]["unit"] = "cents"
        for changed, reason, text in [
            (bad, "mismatch:rules", "价格单位不一致"),
            (case.plan | {"mode": "historical"}, "mismatch:mode", "历史与回放口径不同"),
            (case.plan | {"as_of": delivery.READY}, "mismatch:as_of", "截止时点不同"),
        ]:
            reject = snapshots.receive_snapshot(packet, receiver="02", expected_sha256=pin, plan=changed,
                sources={"raw": case.raw}, licenses=case.licenses, now=delivery.NOW)
            _check(not reject["accepted"] and reject["reason"] == reason and "packet" not in reject,
                   "不兼容快照未拒收")
            rows.append(_row("快照拒收", text, reject["reason"] + " · " + pin))
        return rows
    finally:
        case.doCleanups()


def _restore_child(root, index):
    """Read the backup on disk from a new interpreter, with no source-store object."""
    ref = index["reference"]
    _check(not (root / "source" / storage._filename(ref["key"], False)).exists(), "恢复时原件仍可用")
    _check(Path(storage.__file__).resolve().parent == (Path.cwd() / "domains/data_support").resolve(),
           "恢复子进程加载了其他项目的存储程序")
    with storage._directory(root / "source") as directory:
        payload = storage._read(directory, storage._filename(ref["key"], True))
    _check(sha256(payload).hexdigest() == index["sha256"] and len(payload) == index["bytes"], "副本传递差异")
    # IsolatedStore never reopens an existing store. Import only the backup into an empty one.
    copy = storage.IsolatedStore(root / "import")
    copy._write(ref["key"], payload, backup=True)
    target = storage.IsolatedStore(root / "restored")
    report = copy.restore(index, target)
    _check(report == dict(ok=True, differences=[], reference=ref), "恢复清单差异")
    restored = target.lookup(ref["name"], ref["version"], ref["input_version"])
    _check(restored == ref, "恢复版本不符")
    return dict(reference=restored, query=storage.fixed_query(target.read(restored)), pid=os.getpid())


def _recovery():
    temp = storage.TEMP
    storage.guard.require_external_output(temp)
    _check(temp.resolve(strict=True) == temp and temp.stat().st_dev == storage.guard.MOUNT.stat().st_dev,
           "隔离目录设备不符")
    with tempfile.TemporaryDirectory(dir=temp, prefix="desk-recovery-") as folder:
        root = Path(folder)
        source = storage.IsolatedStore(root / "source")
        ref = source.publish("units", "v1", "r1", storage.fixed_input(), writer="fixture")
        before = storage.fixed_query(source.read(ref))
        index = source.backup(ref)
        backup = root / "source" / storage._filename(ref["key"], True)
        _check(index == dict(reference=ref, bytes=backup.stat().st_size,
                             sha256=sha256(backup.read_bytes()).hexdigest()), "备份索引不符")
        # EXTRA can live outside the frozen project. Only this test comes from the overlay.
        extra = Path(__file__).resolve().parent
        command = (
            "import os,sys,json; sys.path[:0]=[sys.argv[2],os.getcwd(),os.path.join(os.getcwd(),'tests')]; "
            "import test_portal_desk_recovery as drill; "
            "drill._check(drill.Path(drill.__file__).resolve().parent==drill.Path(sys.argv[2]),'wrong overlay'); "
            "print(json.dumps(drill._restore_child(drill.Path(sys.argv[1]),json.load(sys.stdin))))"
        )
        primary = root / "source" / storage._filename(ref["key"], False)
        held = root / "held"
        primary.rename(held)
        try:
            child = subprocess.run([sys.executable, "-IB", "-c", command, folder, str(extra)],
                                   cwd=Path.cwd(), text=True, input=json.dumps(index),
                                   capture_output=True, timeout=60)
        finally:
            held.rename(primary)
        _check(child.returncode == 0, "独立解释器未完成恢复")
        result = json.loads(child.stdout)
        _check(result["pid"] != os.getpid() and result["reference"] == ref and result["query"] == before == 5,
               "跨进程固定查询不一致")
        rows = [
            _row("隔离备份索引", f'{ref["version"]} · 独立副本 {index["bytes"]} 字节', index["sha256"]),
            _row("跨进程恢复", f'原查询 {before} · 新进程恢复后查询 {result["query"]}', result["reference"]["sha256"]),
        ]
        target = storage.IsolatedStore(root / "protected")
        active = target.publish("units", "v1", "r1", [99], writer="fixture-current")
        mismatch = source.restore(dict(index, bytes=0, sha256="0"*64), target)
        _check(mismatch == dict(ok=False, differences=["bytes", "sha256"]), "错误索引未拒绝")
        try:
            source.restore(index, target)
        except FileExistsError:
            _check(target.read(active) == [99], "当前版本被覆盖")
        else:
            raise AssertionError("同版本覆盖未拒绝")
        rows.append(_row("禁止覆盖", f'清单差异 {len(mismatch["differences"])} 项，同名版本保留原值 {target.read(active)[0]}',
                         active["sha256"]))
        backup.unlink()
        backup.write_bytes(b"{}")
        for difference, reason in (("corrupt backup", "备份损坏"), ("missing backup", "备份缺件")):
            report = source.restore(index, target)
            _check(report == dict(ok=False, differences=[difference]) and target.read(active) == [99]
                   and source.read(ref) == storage.fixed_input(), "失败恢复改变了已有内容")
            rows.append(_row("恢复拒绝", reason + "，原件与目标均未改变", report["differences"][0] + " · " + index["sha256"]))
            if backup.exists():
                backup.unlink()
        return rows


def _safe_bytes(value):
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
    for token in (access.PASSWORD, access.SESSION, access.PRIVATE_TEXT, access.NO_EXPORT,
                  "/fixture/", "Gross margin", "secret:", "/Volumes/", "/Users/"):
        _check(token.encode() not in raw, "敏感内容未隔离")
    return raw


def _redaction():
    case = access.EvidenceAccessTests()
    case.setUp()
    params = dict(paper_id=access.PAPER, revision_id=access.VERSION, secret_ref="secret:fixture-vault-item")
    allowed = case.access.check_access(params, context=case.context, now=access.NOW)
    _check(allowed["status"] == "allowed" and allowed["revision_id"] == access.VERSION
           and case.auth_requests[0].secret_ref == params["secret_ref"], "访问登记不符")
    rows = [_row("虚构访问登记", f'核对时间 {allowed["checked_at"]} · 未读取正文', allowed["revision_id"])]
    for request, context, reason, note in [
        (params, object(), "ACCOUNT_MISMATCH", "账户不匹配"),
        (params | {"secret_ref": "secret:other-item"}, case.context, "SECRET_REF_DENIED", "凭据引用不在允许范围"),
    ]:
        result = case.access.check_access(request, context=context, now=access.NOW)
        _check(result["status"] == "denied" and result["reason"] == reason and not case.read_calls,
               "越权请求未在读取前拒绝")
        rows.append(_row("访问拒绝", note + "，未读取资料", result["reason"] + " · " + sha256(_safe_bytes(result)).hexdigest()))
    _check(all(token in case.body for token in (access.PASSWORD, access.SESSION, access.PRIVATE_TEXT)),
           "虚构输入缺少反例")
    for artifact, title in (("report", "导出报告"), ("log", "日志"), ("run_manifest", "运行清单")):
        exported = case.access.export(artifact, dict(paper_id=access.PAPER, query="Gross margin"),
                                      context=case.context, now=access.NOW)
        raw = _safe_bytes(exported)
        readback = json.loads(raw)
        _check(readback == exported and readback["status"] == "matches" and readback["artifact"] == artifact
               and readback["receipt"]["operation"] == "export." + artifact
               and readback["index_sha256"] == case.digest(), "载体来源或版本不符")
        hit, = readback["hits"]
        _check(set(hit) == {"chunk_id", "page", "table", "locator", "exact_text_offset"}
               and hit["page"] == 9, "输出超出引用字段范围")
        rows.append(_row(title + "脱敏回读", f'第 {hit["page"]} 页命中，保留 {len(hit)} 个定位字段，未见虚构敏感值',
                         sha256(raw).hexdigest()))
    return rows


def collect():
    evidence = {"D09-03": _batches(), "D09-13": _deliveries(), "D09-15": _recovery(), "D09-18": _redaction()}
    for items in evidence.values():
        _check(len(items) >= 3, "核对点不足")
        for row in items:
            _check(set(row) == {"label", "value", "proof"}
                   and all(type(s) is str and s.strip() and len(s) <= 180 for s in row.values()), "主台证据格式不符")
    _safe_bytes(evidence)
    return evidence


class DeskRecoveryTests(unittest.TestCase):
    def test_separate_extra_directory(self):
        cwd = Path.cwd()
        storage.guard.require_external_output(storage.TEMP)
        with tempfile.TemporaryDirectory(dir=storage.TEMP, prefix="desk-extra-") as folder:
            overlay = Path(folder) / "专项/05_数据与运行支撑/Investment_OS_2.0/tests" / Path(__file__).name
            overlay.parent.mkdir(parents=True)
            overlay.write_bytes(Path(__file__).read_bytes())
            spec = importlib.util.spec_from_file_location("desk_extra_recovery", overlay)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            self.assertFalse((overlay.parents[1] / "domains").exists())
            evidence = module.collect()
            self.assertEqual(Path.cwd(), cwd)
            self.assertEqual(evidence["D09-15"][1]["value"], "原查询 5 · 新进程恢复后查询 5")
            self.assertEqual(evidence["D09-13"], _deliveries())

    def test_collect(self):
        result = collect()
        self.assertEqual(set(result), {"D09-03", "D09-13", "D09-15", "D09-18"})
        self.assertEqual(json.loads(_safe_bytes(result)), result)
        for rows in result.values():
            self.assertGreaterEqual(len(rows), 3)
            for item in rows:
                self.assertEqual(set(item), {"label", "value", "proof"})
                for value in item.values():
                    self.assertIs(type(value), str)
                    self.assertTrue(0 < len(value.strip()) <= len(value) <= 180)
        self.assertEqual(result["D09-03"][1]["proof"], sha256(feed.ORIGINAL).hexdigest())
        first, second = result["D09-13"][:2]
        self.assertEqual(first["proof"][-64:], second["proof"][-64:])
        self.assertNotEqual(first["proof"], second["proof"])
        self.assertEqual(len({r["proof"] for r in result["D09-18"][-3:]}), 3)
        for reason in ("missing backup", "corrupt backup"):
            self.assertTrue(any(row["proof"].startswith(reason) for row in result["D09-15"]))

    def test_no_sensitive_payload(self):
        for value in (access.SESSION, access.PASSWORD, access.PRIVATE_TEXT, access.NO_EXPORT):
            with self.subTest(), self.assertRaisesRegex(AssertionError, "敏感内容"):
                _safe_bytes({"value": value})

    def test_rejections_and_replay(self):
        events = _batches()
        self.assertEqual(events, _batches())
        for reason in ("rate_limited", "authentication_failed", "access_denied", "missing_license",
                       "corrupt_file", "quota_exhausted"):
            self.assertEqual(sum(reason in item["proof"] for item in events), 1)
        snapshots_read = _deliveries()
        self.assertEqual(snapshots_read, _deliveries())
        for reason in ("mismatch:rules", "mismatch:mode", "mismatch:as_of", "UNPAIRED_DELIVERY"):
            self.assertTrue(any(row["proof"].startswith(reason) for row in snapshots_read))
