"""M7 回写一致性对账：链上闭环才算闭环。

「已回写 EMR」才算闭环——这条口径在**链上**是硬红线（回写没成功不许置已
闭环），但红线只管住「我们自己怎么记」，管不住「对端到底存了没有」。

本条测的是对账口径本身：

* **三类不一致分得清**——链已闭环但 EMR 无记录 / EMR 有记录但链未闭环 /
  字段不一致，三类各占一类，不互相吞。
* **处置建议逐条给**——重放写回 / 人工核对 / 标记为不可回写。
* **不自动改链状态**——对账只读：链还是那条链，事件链一条不多。
* **通道不可达 ≠ 对端没有记录**——回读失败报「通道不可达」，**不报丢失**。
  把两者混起来，会把一份好端端躺在病历里的记录报成丢失，然后被人重放写回。

回读走**真实 socket、真实 HTTP**：本地替身起在 127.0.0.1 的随机端口上，
写回与回读都是真的发出去又真的收回来。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.outbound import Deliverer, HttpOutboundTransport
from blood_audit.routing import Dispatcher, default_registry, load_route_table
from blood_audit.stream.store import StreamStore
from blood_audit.wiring import ChainWiring
from blood_audit.writeback.emr import (
    WRITEBACK_TYPE_POST,
    EmrWritebackClient,
)
from blood_audit.writeback.queue import PENDING_STATUS_WRITTEN
from blood_audit.writeback.reconcile import (
    ACTION_MANUAL_CHECK,
    ACTION_MARK_UNWRITABLE,
    ACTION_REPLAY_WRITEBACK,
    DIFF_CHAIN_CLOSED_NO_RECORD,
    DIFF_FIELD_MISMATCH,
    DIFF_RECORD_BUT_CHAIN_NOT_CLOSED,
    RECONCILE_CSV_COLUMNS,
    ReconcileReport,
    Reconciler,
    write_reconcile_csv,
)

NOW = datetime(2026, 3, 1, 14, 0)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

BASE_FIELDS: dict[str, Any] = {
    "bag_no": "BT-2026-0701",
    "request_no": "BL-2026-0701",
    "requesting_dept": "普外科",
    "priority": "常规",
    "request_at": "2026-03-01 08:00",
    "consent_signed_at": "2026-03-01 08:20",
    "consent_signed_by": "S-0431",
    "indication_approved_at": "2026-03-01 08:40",
    "indication_approved_by": "S-0431",
    "crossmatch_result": "相合",
    "issued_at": "2026-03-01 09:10",
    "issued_by": "T-0001",
    "procedure_started_at": "2026-03-01 10:20",
    "procedure_ended_at": "2026-03-01 11:50",
    "post_management_at": "2026-03-01 13:05",
    "post_management_by": "N-0233",
}


# ---------------------------------------------------------------------------
# EMR 侧替身（真实 socket、真实 HTTP）
# ---------------------------------------------------------------------------


class _EmrHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler 的约定
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        stub = self.server.stub
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except (json.JSONDecodeError, UnicodeDecodeError):
            payload = {}
        stub.posted.append(payload)
        stub.counter += 1
        if stub.post_status != 201:
            # 写回被对端拒收（500 / 400）：链因此进不了已闭环。
            self._respond(stub.post_status, {"error": "writeback rejected"})
            return
        if stub.store_on_post:
            bag_no = str(payload.get("bag_no") or "")
            stub.records.setdefault(bag_no, []).append(
                {
                    "id": f"EMR-REC-{stub.counter:04d}",
                    **payload,
                }
            )
        self._respond(201, {"id": f"EMR-REC-{stub.counter:04d}"})

    def do_GET(self) -> None:  # noqa: N802
        stub = self.server.stub
        if stub.get_status != 200:
            self._respond(stub.get_status, {"error": "read failed"})
            return
        if stub.get_body:
            self._respond(200, stub.get_body)
            return
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        bag_no = (params.get("bag_no") or [""])[0]
        self._respond(200, {"records": stub.records.get(bag_no, [])})

    def _respond(self, status: int, payload: Any) -> None:
        data = (
            payload.encode("utf-8")
            if isinstance(payload, str)
            else json.dumps(payload, ensure_ascii=False).encode("utf-8")
        )
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt: str, *args: Any) -> None:
        """别把替身服务器的访问日志刷到测试输出里。"""


class EmrStub:
    """EMR 侧替身。"""

    def __init__(self) -> None:
        self.records: dict[str, list[dict[str, Any]]] = {}
        self.posted: list[dict[str, Any]] = []
        self.counter = 0
        #: 写回成功时**要不要**在对端留记录。置 False 模拟「对端回了 201 但没落库」。
        self.store_on_post = True
        #: 写回时强制返回的状态码（201 = 正常收下；其余模拟拒收）。
        self.post_status = 201
        #: 回读时强制返回的状态码（测 4xx / 5xx）。
        self.get_status = 200
        #: 回读时强制返回的原文（非空则原样返回，测「读不懂」）。
        self.get_body = ""
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _EmrHandler)
        self._server.daemon_threads = True
        self._server.stub = self  # type: ignore[attr-defined]
        self._thread = None

    def __enter__(self) -> "EmrStub":
        import threading

        self._thread = threading.Thread(
            target=self._server.serve_forever, daemon=True, name="emr-stub"
        )
        self._thread.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._server.shutdown()
        self._server.server_close()

    @property
    def base_url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"


# ---------------------------------------------------------------------------
# 造链与推进
# ---------------------------------------------------------------------------


def make_chain(**overrides: Any):
    """造一条统一袋链。"""
    raw = dict(BASE_FIELDS)
    for key, value in overrides.items():
        if value is None:
            raw.pop(key, None)
        else:
            raw[key] = value
    return normalize_chain(raw, source_row=42, source_kind="bedside_delivery")


def build_wiring(store: StreamStore, stub: EmrStub) -> ChainWiring:
    """接线层：责任通道表、派发器、出站投递口、落库口都接上。"""
    registry = default_registry()
    return ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        store=store,
        emr_base_url=stub.base_url,
        emr_token="test-token",
    )


def drive(wiring: ChainWiring, chain, upto: int) -> None:
    """把链推进到第 ``upto`` 环（经接线层，路上该派发就派发）。"""
    for seq in range(1, upto + 1):
        wiring.advance(chain, seq, at=NOW, subject="S-0431")


@pytest.fixture()
def stub():
    with EmrStub() as server:
        yield server


@pytest.fixture()
def store(tmp_path: Path) -> StreamStore:
    return StreamStore(f"sqlite:///{tmp_path / 'reconcile.db'}")


@pytest.fixture()
def wiring(store: StreamStore, stub: EmrStub) -> ChainWiring:
    return build_wiring(store, stub)


def reconciler(store: StreamStore, stub: EmrStub) -> Reconciler:
    client = EmrWritebackClient(
        Deliverer(HttpOutboundTransport()), stub.base_url, "test-token"
    )
    return Reconciler(store, client)


# ---------------------------------------------------------------------------
# 闭环口径：回写没成功不许进已闭环
# ---------------------------------------------------------------------------


def test_chain_enters_closed_only_after_the_writeback_succeeded(
    wiring: ChainWiring, stub: EmrStub
) -> None:
    """写回成功 → 链才能进已闭环；写回失败 → 链停在输后管理并标「待回写」。"""
    chain = make_chain()
    drive(wiring, chain, 8)
    assert chain.state.value == "输后管理"
    assert wiring.settle_closure(chain).allowed is True

    wiring.advance(chain, 9, at=NOW, subject="S-0431")
    assert chain.state.value == "已闭环"


def test_writeback_failure_keeps_the_chain_out_of_closed(
    store: StreamStore, wiring: ChainWiring, stub: EmrStub
) -> None:
    """对端拒收 → 写回不成功 → 链进不了已闭环。"""
    stub.post_status = 500
    chain = make_chain()
    drive(wiring, chain, 8)
    report = wiring.advance(chain, 9, at=NOW, subject="S-0431")
    assert report.status == "blocked"
    assert report.code == "E_WRITEBACK_PENDING"
    assert chain.state.value != "已闭环"


# ---------------------------------------------------------------------------
# 三类不一致
# ---------------------------------------------------------------------------


def test_closed_chain_without_an_emr_record_is_reported_as_missing(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """链已闭环但 EMR 侧没有记录 → 建议重放写回。"""
    stub.store_on_post = False  # 对端回了 201 但没落库
    chain = make_chain()
    drive(wiring, chain, 9)
    assert chain.state.value == "已闭环"

    report = reconciler(store, stub).run(at=NOW)

    assert report.channel_ok is True
    assert len(report.diffs) == 1
    diff = report.diffs[0]
    assert diff.bag_no == "BT-2026-0701"
    assert diff.diff_type == DIFF_CHAIN_CLOSED_NO_RECORD
    assert diff.action == ACTION_REPLAY_WRITEBACK
    assert "重放" in diff.action_note
    assert "已闭环" in diff.detail


def test_emr_record_without_a_closed_chain_is_reported_for_manual_review(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """对端有记录但链未闭环 → 建议人工核对（系统不替人推进链）。"""
    chain = make_chain()
    drive(wiring, chain, 8)  # 写回成功，但没推到第 9 环
    assert chain.state.value == "输后管理"
    assert stub.records.get("BT-2026-0701"), "对端应当已经存下这条记录"

    report = reconciler(store, stub).run(at=NOW)

    assert len(report.diffs) == 1
    diff = report.diffs[0]
    assert diff.diff_type == DIFF_RECORD_BUT_CHAIN_NOT_CLOSED
    assert diff.action == ACTION_MANUAL_CHECK
    assert "人工核对" in diff.action_label
    assert "输后管理" in diff.actual


def test_mismatched_fields_are_reported_field_by_field(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """两边都有但字段对不上 → 逐字段列出，建议标记为不可回写。"""
    chain = make_chain()
    drive(wiring, chain, 9)
    assert chain.state.value == "已闭环"

    records = stub.records.get("BT-2026-0701") or []
    assert records
    records[0]["request_no"] = "BL-2026-9999"  # 对端那条的单号被改过

    report = reconciler(store, stub).run(at=NOW)

    assert len(report.diffs) == 1
    diff = report.diffs[0]
    assert diff.diff_type == DIFF_FIELD_MISMATCH
    assert diff.field_name == "request_no"
    assert diff.field_label == "用血申请单号"
    assert diff.expected == "BL-2026-0701"
    assert diff.actual == "BL-2026-9999"
    assert diff.action == ACTION_MARK_UNWRITABLE


def test_a_consistent_chain_produces_no_diff(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """两边一致 → 没有差异可报。"""
    chain = make_chain()
    drive(wiring, chain, 9)

    report = reconciler(store, stub).run(at=NOW)

    assert report.diffs == ()
    assert report.consistent is True
    assert report.checked_bags == 1
    assert report.checked_records == 1


# ---------------------------------------------------------------------------
# 不自动改链状态
# ---------------------------------------------------------------------------


def test_reconcile_does_not_change_the_chain_state(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """对账只读：链状态与事件链都不动。"""
    chain = make_chain()
    drive(wiring, chain, 8)

    before = store.get_chain("BT-2026-0701")
    events_before = store.count_events()

    report = reconciler(store, stub).run(at=NOW)

    after = store.get_chain("BT-2026-0701")
    assert report.diffs, "这条链对端有记录而链未闭环，应当报出差异"
    assert after is not None and before is not None
    assert after.state == before.state
    assert after.stage == before.stage
    assert after.stage_seq == before.stage_seq
    assert after.updated_at == before.updated_at
    assert store.count_events() == events_before


# ---------------------------------------------------------------------------
# 通道故障：不可达 ≠ 对端没有记录
# ---------------------------------------------------------------------------


def test_unreachable_emr_is_reported_as_a_channel_failure_not_a_missing_record(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """回读 5xx → 报「通道不可达」，不报「记录丢失」。"""
    chain = make_chain()
    drive(wiring, chain, 9)
    stub.get_status = 500

    report = reconciler(store, stub).run(at=NOW)

    assert report.channel_ok is False
    assert report.channel_code == "E_RECONCILE_EMR_UNREACHABLE"
    assert report.channel_reason
    assert report.channel_disposition
    assert report.diffs == (), "通道不可达时不得报「对端没有记录」"


def test_emr_rejecting_the_read_is_reported_as_a_rejected_channel(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """回读 4xx → 报「对端拒收」，与连不上分开。"""
    chain = make_chain()
    drive(wiring, chain, 9)
    stub.get_status = 403

    report = reconciler(store, stub).run(at=NOW)

    assert report.channel_ok is False
    assert report.channel_code == "E_RECONCILE_EMR_REJECTED"


def test_unreadable_response_is_not_treated_as_no_record(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """对端回 2xx 但正文读不懂 → 报「读不懂」，不报「对端一条都没有」。"""
    chain = make_chain()
    drive(wiring, chain, 9)
    stub.get_body = "<html>网关错误</html>"

    report = reconciler(store, stub).run(at=NOW)

    assert report.channel_ok is False
    assert report.channel_code == "E_RECONCILE_RESPONSE_INVALID"
    assert report.diffs == ()


def test_missing_credentials_are_reported_as_not_configured(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """没配 EMR 地址 → 报「未配置」，不是「对端没有记录」。"""
    chain = make_chain()
    drive(wiring, chain, 9)

    client = EmrWritebackClient(Deliverer(HttpOutboundTransport()), "", "")
    report = Reconciler(store, client).run(at=NOW)

    assert report.channel_ok is False
    assert report.channel_code == "E_RECONCILE_NOT_CONFIGURED"
    assert report.diffs == ()


# ---------------------------------------------------------------------------
# 留痕
# ---------------------------------------------------------------------------


def test_reconcile_report_is_written_as_a_csv_with_the_required_columns(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub, tmp_path: Path
) -> None:
    """对账清单落 CSV：袋号、差异类型、建议动作三样必备。"""
    chain = make_chain()
    drive(wiring, chain, 9)
    stub.records.clear()  # 对端那条记录没了

    report = reconciler(store, stub).run(at=NOW)
    path = write_reconcile_csv(report, tmp_path / "reconcile-2026-03-01.csv")

    assert path.exists()
    lines = path.read_text(encoding="utf-8-sig").splitlines()
    assert lines[0].split(",") == RECONCILE_CSV_COLUMNS
    assert len(lines) == 2  # 表头 + 一条差异
    row = lines[1]
    assert "BT-2026-0701" in row
    assert DIFF_CHAIN_CLOSED_NO_RECORD in row
    assert ACTION_REPLAY_WRITEBACK in row


def test_a_clean_day_still_leaves_an_empty_ledger(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub, tmp_path: Path
) -> None:
    """没有差异也要留一份清单（表头在，行为空）——日对账要能证明跑过。"""
    chain = make_chain()
    drive(wiring, chain, 9)

    report = reconciler(store, stub).run(at=NOW)
    path = write_reconcile_csv(report, tmp_path / "reconcile-2026-03-01.csv")

    assert path.exists()
    lines = path.read_text(encoding="utf-8-sig").splitlines()
    assert len(lines) == 1
    assert lines[0].split(",") == RECONCILE_CSV_COLUMNS


def test_report_summary_is_readable(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """摘要能贴进工作群：说清查了几袋、读了几条、差在哪。"""
    chain = make_chain()
    drive(wiring, chain, 9)
    stub.records.clear()

    report: ReconcileReport = reconciler(store, stub).run(at=NOW)
    text = report.summary_text()

    assert "查了 1 袋" in text
    assert "链已闭环但 EMR 无记录 1 条" in text


# ---------------------------------------------------------------------------
# CLI 端到端
# ---------------------------------------------------------------------------


def test_cli_reconcile_writes_the_ledger(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub, tmp_path: Path
) -> None:
    """一条命令跑完对账并落下清单。"""
    chain = make_chain()
    drive(wiring, chain, 9)
    stub.records.clear()

    reports_dir = tmp_path / "reports"
    env = dict(os.environ)
    env["PYTHONPATH"] = str(PROJECT_ROOT / "src")
    env["BLOOD_AUDIT_DB_URL"] = store.url
    env["EMR_BASE_URL"] = stub.base_url
    env["EMR_API_TOKEN"] = "test-token"

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "blood_audit.cli",
            "reconcile",
            "--reports-dir",
            str(reports_dir),
        ],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(PROJECT_ROOT),
        timeout=60,
    )

    assert proc.returncode == 1, proc.stderr  # 有差异 → 退出码 1
    assert "对账完成" in proc.stdout
    assert "链已闭环但 EMR 无记录" in proc.stdout
    assert "重放写回" in proc.stdout

    ledgers = list(reports_dir.glob("reconcile-*.csv"))
    assert len(ledgers) == 1
    content = ledgers[0].read_text(encoding="utf-8-sig")
    assert "BT-2026-0701" in content
    assert ACTION_REPLAY_WRITEBACK in content


def test_cli_reconcile_exits_two_when_the_channel_is_down(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub, tmp_path: Path
) -> None:
    """通道不可用 → 退出码 2，且明确说「回读失败不等于对端没有记录」。"""
    chain = make_chain()
    drive(wiring, chain, 9)
    stub.get_status = 500

    env = dict(os.environ)
    env["PYTHONPATH"] = str(PROJECT_ROOT / "src")
    env["BLOOD_AUDIT_DB_URL"] = store.url
    env["EMR_BASE_URL"] = stub.base_url
    env["EMR_API_TOKEN"] = "test-token"

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "blood_audit.cli",
            "reconcile",
            "--reports-dir",
            str(tmp_path / "reports"),
        ],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(PROJECT_ROOT),
        timeout=60,
    )

    assert proc.returncode == 2, proc.stdout
    assert "E_RECONCILE_EMR_UNREACHABLE" in proc.stderr
    assert "回读失败不等于对端没有记录" in proc.stderr


# ---------------------------------------------------------------------------
# 人工重放：清单上的「重放写回」得有个能按下去的按钮
# ---------------------------------------------------------------------------


def _make_owed_writeback(wiring: ChainWiring, stub: EmrStub) -> tuple[Any, Any]:
    """造一笔写回欠账：对端拒收 → 进待办队列。"""
    stub.post_status = 500
    chain = make_chain()
    drive(wiring, chain, 8)
    report = wiring.advance(chain, 9, at=NOW, subject="S-0431")
    assert report.status == "blocked"
    item = wiring.pending_queue.get(chain.bag_no, WRITEBACK_TYPE_POST)
    assert item is not None, "写回失败应当进待办队列"
    return chain, item


def test_manual_replay_sends_the_same_payload_again_and_settles_the_ledger(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """人工重放：发**同一份报文**、幂等键照旧，成功后欠账销账、台账结清。"""
    chain, item = _make_owed_writeback(wiring, stub)
    posted_before = len(stub.posted)
    stub.post_status = 201  # 对端恢复正常

    outcome = wiring.replay_writeback_now(
        chain.bag_no, subject="T-0009", reason="对端地址换好了，重发一次", at=NOW
    )

    assert outcome["ok"] is True, outcome
    assert outcome["replayed"] is True
    assert outcome["bag_no"] == chain.bag_no
    assert outcome["writeback_type"] == WRITEBACK_TYPE_POST
    assert outcome["idempotency_key"] == item.idempotency_key
    assert outcome["target_resource_id"]
    # 真发出去了，而且只多发一份
    assert len(stub.posted) == posted_before + 1
    assert stub.posted[-1] == dict(item.payload), "重放要发同一份报文"
    # 欠账销了
    settled = wiring.pending_queue.get(chain.bag_no, WRITEBACK_TYPE_POST)
    assert settled is None or settled.status == PENDING_STATUS_WRITTEN
    # 写回台账结清 → 闭环口径放开
    assert wiring.settle_closure(chain).allowed is True


def test_manual_replay_does_not_change_the_chain_state(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """重放只把写回这件事做掉，**不替人推进链**。"""
    chain, _item = _make_owed_writeback(wiring, stub)
    stub.post_status = 201

    before = store.get_chain(chain.bag_no)
    events_before = store.count_events()

    wiring.replay_writeback_now(chain.bag_no, subject="T-0009", reason="重发", at=NOW)

    after = store.get_chain(chain.bag_no)
    assert before is not None and after is not None
    assert after.state == before.state
    assert after.stage == before.stage
    assert after.stage_seq == before.stage_seq
    assert store.count_events() >= events_before  # 只多留痕，不改链


def test_manual_replay_reports_a_visible_failure_when_there_is_no_owed_writeback(
    wiring: ChainWiring, stub: EmrStub
) -> None:
    """既没有欠账、链上也没写过回 → 给看得见的失败，不抛栈。"""
    chain = make_chain()
    drive(wiring, chain, 7)  # 只到输中观察，还没触发写回

    outcome = wiring.replay_writeback_now(
        chain.bag_no, subject="T-0009", reason="试试", at=NOW
    )

    assert outcome["ok"] is False
    assert outcome["code"] == "E_WRITEBACK_NO_PENDING"
    assert outcome["message"]
    assert outcome["disposition"]


def test_manual_replay_puts_back_a_vanished_peer_record(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub
) -> None:
    """日对账那一条「链已闭环但 EMR 无记录」——按链重拼一份再发过去。

    这种情形**没有待办欠账**可重放（当初写回是成功的），但清单给的建议是
    「重放写回」：那条记录得能真的补回去，下一次对账才不再报。
    """
    chain = make_chain()
    drive(wiring, chain, 9)
    assert chain.state.value == "已闭环"
    stub.records.clear()  # 病历里那条记录没了

    # 先确认对账确实报出这一条
    report = reconciler(store, stub).run(at=NOW)
    assert [d.diff_type for d in report.diffs] == [DIFF_CHAIN_CLOSED_NO_RECORD]

    outcome = wiring.replay_writeback_now(
        chain.bag_no, subject="T-0009", reason="病历里那条没了，补回去", at=NOW
    )

    assert outcome["ok"] is True, outcome
    assert outcome["replayed"] is True
    assert outcome["target_resource_id"]
    assert stub.records.get(chain.bag_no), "对端应当真的收下这条记录"

    # 再对一次账：这一条应当消失
    again = reconciler(store, stub).run(at=NOW)
    assert again.diffs == (), [d.to_dict() for d in again.diffs]


def test_manual_replay_keeps_the_debt_when_the_peer_still_refuses(
    wiring: ChainWiring, stub: EmrStub
) -> None:
    """对端仍然拒收 → 欠账还在，失败原因与处置动作说得清。"""
    chain, _item = _make_owed_writeback(wiring, stub)
    stub.post_status = 400  # 字段校验失败，重发也没用

    outcome = wiring.replay_writeback_now(
        chain.bag_no, subject="T-0009", reason="再试一次", at=NOW
    )

    assert outcome["ok"] is False
    assert outcome["code"]
    assert outcome["message"]
    assert outcome["disposition"]
    still = wiring.pending_queue.get(chain.bag_no, WRITEBACK_TYPE_POST)
    assert still is not None and still.owed


def test_manual_replay_can_requeue_without_sending(
    wiring: ChainWiring, stub: EmrStub
) -> None:
    """只重新排队：一个请求都不发，等常驻巡检按退避节奏重发。"""
    chain, _item = _make_owed_writeback(wiring, stub)
    posted_before = len(stub.posted)

    outcome = wiring.replay_writeback_now(
        chain.bag_no,
        subject="T-0009",
        reason="先排队，等值班的来",
        at=NOW,
        requeue_only=True,
    )

    assert outcome["ok"] is True
    assert outcome["requeued"] is True
    assert outcome["replayed"] is False
    assert len(stub.posted) == posted_before, "只排队就不该发请求"


def test_cli_writeback_replay_runs_end_to_end(
    wiring: ChainWiring, store: StreamStore, stub: EmrStub, tmp_path: Path
) -> None:
    """一条命令把欠账重放掉（子进程跑发布出去的命令）。"""
    chain, _item = _make_owed_writeback(wiring, stub)
    stub.post_status = 201

    env = dict(os.environ)
    env["PYTHONPATH"] = str(PROJECT_ROOT / "src")
    env["BLOOD_AUDIT_DB_URL"] = store.url
    env["EMR_BASE_URL"] = stub.base_url
    env["EMR_API_TOKEN"] = "test-token"

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "blood_audit.cli",
            "writeback-replay",
            "--bag-no",
            chain.bag_no,
            "--by",
            "T-0009",
            "--reason",
            "对端地址换好了，重发一次",
        ],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(PROJECT_ROOT),
        timeout=60,
    )

    assert proc.returncode == 0, proc.stderr
    assert "重放成功" in proc.stdout
    assert chain.bag_no in proc.stdout
    assert "T-0009" in proc.stdout
    assert "链状态未改" in proc.stdout
    assert stub.records.get(chain.bag_no), "对端应当真的存下这条记录"
