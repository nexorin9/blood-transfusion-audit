"""M6 告警出站：限频合并 · 失败可见 · 连续失败置哨兵并转投备份通道。

三条主线各有断言：

1. **限频合并** —— 同一袋次同一环节在窗口内只发一条，重复的合并并计数；
   窗口过了再发一条。**发送失败不打开窗口**（失败必须让人看见并重试）。
2. **失败可见** —— webhook 返回非 2xx、机器人被移出群聊，各给明确的失败
   码、失败原因与处置动作，并写进结构化日志；不静默吞掉。
3. **失败降级** —— 连续失败达阈值即把院内消息通道**置哨兵**（复用存活探针
   的同一份口径），并把告警**转投备份通道**；备份也没配时明确记「没发
   出去」。

出站走**真实 socket 的本地替身**（``tests/outbound_stub.py``），不是内存里
造的假响应——测的是「真的发出去会怎样」。
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from blood_audit.outbound import Deliverer, HttpOutboundTransport
from blood_audit.sentinel.notify import (
    CHANNEL_NOTIFY_BACKUP,
    CHANNEL_NOTIFY_PRIMARY,
    NOTIFY_STATUS_DIVERTED,
    NOTIFY_STATUS_FAILED,
    NOTIFY_STATUS_MERGED,
    NOTIFY_STATUS_SENT,
    AlertNotice,
    Notifier,
    console_link_for,
    notify_message_for,
)
from blood_audit.sentinel.probe import PROBE_KIND_NOTIFY, LivenessProbe
from blood_audit.stream.events import (
    KIND_NOTIFY_DIVERTED,
    KIND_NOTIFY_FAILED,
    KIND_NOTIFY_MERGED,
    KIND_NOTIFY_SENT,
    STREAM_EVENT_KINDS,
)

from outbound_stub import StubServer, recorded_requests, reset_requests

BASE = datetime(2026, 12, 3, 10, 0, 0)


def _notice(**overrides) -> AlertNotice:
    payload = {
        "bag_no": "BT-2026-0003",
        "stage_seq": 6,
        "stage": "输中观察",
        "dept": "普外科",
        "staff_id": "LC-3001",
        "role": "床旁护理",
        "overdue_seconds": 1250,
        "deadline_minutes": 15,
        "due_at": BASE - timedelta(minutes=15),
        "reason": "输中观察超时 20 分钟未回传（时限 15 分钟，依据 stages-2026.12.03-1）",
        "config_version": "stages-2026.12.03-1",
        "source_anchor": "投递表第 12 行 · observation_at",
    }
    payload.update(overrides)
    return AlertNotice(**payload)


def _notifier(stub: StubServer, **overrides) -> Notifier:
    payload = {
        "deliverer": Deliverer(HttpOutboundTransport()),
        "webhook_url": f"{stub.base_url}/hook",
        "window_seconds": 300,
        "failure_threshold": 3,
        "probe": LivenessProbe(threshold=3),
        "timeout_seconds": 3.0,
    }
    payload.update(overrides)
    return Notifier(**payload)


# ---------------------------------------------------------------------------
# 报文形态
# ---------------------------------------------------------------------------


def test_message_contains_bag_stage_dept_duration_and_console_link():
    notice = _notice()
    content = notify_message_for(notice)
    assert "BT-2026-0003" in content
    assert "输中观察" in content
    assert "普外科" in content
    assert "LC-3001" in content
    assert "已超时 20 分钟" in content
    assert "（时限 15 分钟）" in content
    assert notice.console_url in content


def test_message_has_no_patient_identifiers():
    """告警正文里没有姓名、没有住院号、没有 patient_ref。"""
    content = notify_message_for(_notice())
    for banned in ("patient_ref", "姓名", "住院号"):
        assert banned not in content


def test_console_link_points_at_the_bag():
    link = console_link_for("http://10.0.0.9:8080/console", "BT-2026-0007")
    assert link == "http://10.0.0.9:8080/console/?bag_no=BT-2026-0007"


def test_request_body_is_wechat_robot_text_shape():
    """报文按院内消息群机器人的 msgtype=text 约定发。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub)
        outcome = notifier.notify(_notice(), at=BASE)
        assert outcome.status == NOTIFY_STATUS_SENT
        sent = recorded_requests()
        assert len(sent) == 1
        body = json.loads(sent[0]["body"])
        assert body["msgtype"] == "text"
        assert "BT-2026-0003" in body["text"]["content"]


# ---------------------------------------------------------------------------
# 一、限频合并
# ---------------------------------------------------------------------------


def test_same_bag_same_stage_within_window_sends_one_and_counts_merges():
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub, window_seconds=300)
        first = notifier.notify(_notice(), at=BASE)
        second = notifier.notify(_notice(), at=BASE + timedelta(seconds=60))
        third = notifier.notify(_notice(), at=BASE + timedelta(seconds=120))

        assert first.status == NOTIFY_STATUS_SENT
        assert first.delivered is True
        assert second.status == NOTIFY_STATUS_MERGED
        assert third.status == NOTIFY_STATUS_MERGED
        assert second.merged_count == 1
        assert third.merged_count == 2
        # **窗口内只发一条**
        assert len(recorded_requests()) == 1
        assert second.code == "E_NOTIFY_MERGED"
        assert "限频窗口" in second.reason


def test_different_stage_of_same_bag_is_not_merged():
    """键是「袋号 + 环节序号」：同一袋的不同环节各发一条。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub)
        notifier.notify(_notice(stage_seq=6), at=BASE)
        notifier.notify(_notice(stage_seq=7), at=BASE + timedelta(seconds=10))
        assert len(recorded_requests()) == 2


def test_after_window_expires_a_new_alert_is_sent():
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub, window_seconds=300)
        notifier.notify(_notice(), at=BASE)
        again = notifier.notify(_notice(), at=BASE + timedelta(seconds=301))
        assert again.status == NOTIFY_STATUS_SENT
        assert len(recorded_requests()) == 2


def test_window_size_is_configurable():
    """窗口大小可配：窗口调小之后第二条就真发出去了。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub, window_seconds=10)
        notifier.notify(_notice(), at=BASE)
        merged = notifier.notify(_notice(), at=BASE + timedelta(seconds=5))
        sent = notifier.notify(_notice(), at=BASE + timedelta(seconds=11))
        assert merged.status == NOTIFY_STATUS_MERGED
        assert sent.status == NOTIFY_STATUS_SENT
        assert len(recorded_requests()) == 2


def test_failed_send_does_not_open_the_window():
    """**发送失败不打开限频窗口**——失败必须让人看见并重试，不能被合并掉。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(
            stub,
            webhook_url=f"{stub.base_url}/server-error",
            window_seconds=300,
        )
        failed = notifier.notify(_notice(), at=BASE)
        assert failed.status == NOTIFY_STATUS_FAILED
        retry = notifier.notify(_notice(), at=BASE + timedelta(seconds=5))
        assert retry.status == NOTIFY_STATUS_FAILED
        assert len(recorded_requests()) == 2


# ---------------------------------------------------------------------------
# 二、失败可见
# ---------------------------------------------------------------------------


def test_non_2xx_gives_explicit_failure_reason():
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub, webhook_url=f"{stub.base_url}/server-error")
        outcome = notifier.notify(_notice(), at=BASE)
        assert outcome.status == NOTIFY_STATUS_FAILED
        assert outcome.code == "E_OUTBOUND_SERVER_ERROR"
        assert outcome.delivered is False
        assert "500" in outcome.reason
        assert outcome.disposition  # 处置动作不能是空的


def test_bot_removed_gives_explicit_failure_reason():
    """机器人被移出群聊：明确说清楚，并给出该找谁处置。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub, webhook_url=f"{stub.base_url}/channel-removed")
        outcome = notifier.notify(_notice(), at=BASE)
        assert outcome.status == NOTIFY_STATUS_FAILED
        assert outcome.code == "E_OUTBOUND_CHANNEL_REMOVED"
        assert "移出群聊" in outcome.reason
        assert "机器人" in outcome.disposition


def test_not_configured_webhook_fails_visibly():
    """没配地址不是「坏了」，但也**不是静默跳过**——明确记「没发出去」。"""
    notifier = Notifier(Deliverer(HttpOutboundTransport()), "")
    outcome = notifier.notify(_notice(), at=BASE)
    assert outcome.status == NOTIFY_STATUS_FAILED
    assert outcome.code == "E_NOTIFY_WEBHOOK_NOT_CONFIGURED"
    assert outcome.delivered is False


def test_failure_is_written_to_structured_log(tmp_path: Path):
    """三种失败情形都要写日志——不写日志等于失败不可见。"""
    log_path = tmp_path / "notify.log"
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(
            stub,
            webhook_url=f"{stub.base_url}/server-error",
            log_path=log_path,
        )
        notifier.notify(_notice(), at=BASE)
        notifier.notify(_notice(), at=BASE + timedelta(seconds=1))

    lines = [line for line in log_path.read_text(encoding="utf-8").splitlines() if line]
    assert lines, "失败必须写日志"
    records = [json.loads(line) for line in lines]
    assert all(item["event"] == "notify.failed" for item in records)
    assert all(item["code"] == "E_OUTBOUND_SERVER_ERROR" for item in records)
    assert all(item["bag_no"] == "BT-2026-0003" for item in records)


def test_merged_alert_is_also_logged(tmp_path: Path):
    """限频合并也要留痕——「这条漏环被合并了几次」本身是要看的数。"""
    log_path = tmp_path / "notify.log"
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub, log_path=log_path)
        notifier.notify(_notice(), at=BASE)
        notifier.notify(_notice(), at=BASE + timedelta(seconds=10))

    records = [
        json.loads(line)
        for line in log_path.read_text(encoding="utf-8").splitlines()
        if line
    ]
    events = [item["event"] for item in records]
    assert "notify.sent" in events
    assert "notify.merged" in events


def test_log_does_not_leak_patient_identifiers(tmp_path: Path):
    """日志里的值过脱敏器：不落患者标识。"""
    from blood_audit.ingest.redact import current_redactor, reset_redactor

    reset_redactor()
    redactor = current_redactor()
    redactor.register("张小明")
    redactor.register("ZY202601000123")
    log_path = tmp_path / "notify.log"
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub, log_path=log_path)
        notifier.notify(_notice(staff_id="LC-3001"), at=BASE)

    text = log_path.read_text(encoding="utf-8")
    assert "张小明" not in text
    assert "ZY202601000123" not in text


# ---------------------------------------------------------------------------
# 三、失败降级：置哨兵 + 转投备份通道
# ---------------------------------------------------------------------------


def test_consecutive_failures_set_channel_sentinel_and_divert_to_backup():
    """连续失败达阈值 → 通道置哨兵 → 告警转投备份通道并送达。"""
    with StubServer() as stub:
        reset_requests()
        probe = LivenessProbe(threshold=3)
        notifier = _notifier(
            stub,
            webhook_url=f"{stub.base_url}/server-error",
            backup_webhook_url=f"{stub.base_url}/backup-hook",
            failure_threshold=3,
            probe=probe,
        )
        first = notifier.notify(_notice(), at=BASE)
        second = notifier.notify(_notice(), at=BASE + timedelta(seconds=1))
        third = notifier.notify(_notice(), at=BASE + timedelta(seconds=2))

        assert first.status == NOTIFY_STATUS_FAILED
        assert second.status == NOTIFY_STATUS_FAILED
        assert third.status == NOTIFY_STATUS_DIVERTED
        assert third.delivered is True
        assert third.diverted_to == CHANNEL_NOTIFY_BACKUP
        assert third.sentinel is True
        assert third.primary_code == "E_OUTBOUND_SERVER_ERROR"
        assert "转投备份通道" in third.reason

        # 主通道置哨兵（复用存活探针的同一份口径）
        state = probe.state(CHANNEL_NOTIFY_PRIMARY)
        assert state is not None and state.sentinel is True
        assert state.failure_count == 3
        # 备份通道送达 → 备份通道探针记成功
        backup_state = probe.state(CHANNEL_NOTIFY_BACKUP)
        assert backup_state is not None and backup_state.sentinel is False


def test_backup_channel_receives_the_alert():
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(
            stub,
            webhook_url=f"{stub.base_url}/server-error",
            backup_webhook_url=f"{stub.base_url}/backup-hook",
        )
        for index in range(3):
            notifier.notify(_notice(), at=BASE + timedelta(seconds=index))
        paths = [item["path"] for item in recorded_requests()]
        assert "/backup-hook" in paths


def test_sentinel_without_backup_channel_fails_visibly():
    """置了哨兵但没配备份通道：明确记「没发出去」，不静默丢弃。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(
            stub,
            webhook_url=f"{stub.base_url}/server-error",
            probe=LivenessProbe(threshold=2),
        )
        notifier.notify(_notice(), at=BASE)
        outcome = notifier.notify(_notice(), at=BASE + timedelta(seconds=1))
        assert outcome.status == NOTIFY_STATUS_FAILED
        assert outcome.code == "E_NOTIFY_BACKUP_NOT_CONFIGURED"
        assert outcome.sentinel is True
        assert "BLOOD_NOTIFY_BACKUP_WEBHOOK" in outcome.disposition


def test_channel_recovers_after_a_success():
    """通道恢复 → 哨兵自动解除。"""
    with StubServer() as stub:
        reset_requests()
        probe = LivenessProbe(threshold=2)
        notifier = _notifier(
            stub,
            webhook_url=f"{stub.base_url}/server-error",
            probe=probe,
        )
        notifier.notify(_notice(), at=BASE)
        notifier.notify(_notice(), at=BASE + timedelta(seconds=1))
        assert probe.state(CHANNEL_NOTIFY_PRIMARY).sentinel is True

        good = Notifier(
            Deliverer(HttpOutboundTransport()),
            f"{stub.base_url}/hook",
            failure_threshold=2,
            probe=probe,
        )
        outcome = good.notify(_notice(), at=BASE + timedelta(seconds=2))
        assert outcome.status == NOTIFY_STATUS_SENT
        assert probe.state(CHANNEL_NOTIFY_PRIMARY).sentinel is False


# ---------------------------------------------------------------------------
# 台账与事件
# ---------------------------------------------------------------------------


def test_stats_expose_counts_and_channel_state():
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub)
        notifier.notify(_notice(), at=BASE)
        notifier.notify(_notice(), at=BASE + timedelta(seconds=10))
        stats = notifier.stats()
        assert stats["sent"] == 1
        assert stats["merged"] == 1
        assert stats["total"] == 2
        assert stats["primary_configured"] is True
        assert stats["backup_configured"] is False
        assert stats["window_seconds"] == 300
        assert stats["primary"]["channel_id"] == CHANNEL_NOTIFY_PRIMARY
        assert stats["windows"]["BT-2026-0003#6"]["merged_count"] == 1


def test_notify_event_kinds_are_registered():
    for kind in (
        KIND_NOTIFY_SENT,
        KIND_NOTIFY_MERGED,
        KIND_NOTIFY_FAILED,
        KIND_NOTIFY_DIVERTED,
    ):
        assert kind in STREAM_EVENT_KINDS


# ---------------------------------------------------------------------------
# 接线层：漏环判出 → 告警真的发出去
# ---------------------------------------------------------------------------

ROUTING_DIR = Path(__file__).parent.parent / "src" / "blood_audit" / "routing"

CHAIN_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0701",
    "request_no": "BL-2026-0701",
    "requesting_dept": "普外科",
    "priority": "常规",
    "request_at": "2026-12-03 08:00",
    "consent_signed_at": "2026-12-03 08:20",
    "consent_signed_by": "S-0431",
    "indication_approved_at": "2026-12-03 08:40",
    "indication_approved_by": "S-0431",
    "crossmatch_result": "相合",
    "issued_at": "2026-12-03 09:10",
    "issued_by": "T-0001",
    "patient_ref": "ref-4c81",
}

START = datetime(2026, 12, 3, 8, 0)


def _make_wiring(notifier: Notifier):
    """接线层：责任通道表、派发器、值班表与告警出站都接上。"""
    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.ingest.normalize import normalize_chain
    from blood_audit.routing.dispatch import Dispatcher, load_route_table
    from blood_audit.routing.duty import load_duty_table
    from blood_audit.routing.registry import (
        ChannelRole,
        ResponsibleChannel,
        ResponsibilityRegistry,
    )
    from blood_audit.wiring import ChainWiring

    registry = ResponsibilityRegistry(
        [
            ResponsibleChannel(
                channel_id="CH-LC-01",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-BS-01",
                role=ChannelRole.BEDSIDE,
                staff_id="HL-4001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-PB-01",
                role=ChannelRole.BLOOD_BANK,
                staff_id="SX-1001",
                dept="输血科",
                shift="白班",
            ),
        ]
    )
    duty = load_duty_table(ROUTING_DIR / "duty.yaml")
    dispatcher = Dispatcher(
        registry,
        load_route_table(ROUTING_DIR / "route_table.yaml"),
        duty_resolver=duty.resolver(),
    )
    wiring = ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=dispatcher,
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        duty=duty,
        sentinel_threshold=3,
        notifier=notifier,
    )
    chain = normalize_chain(
        dict(CHAIN_FIELDS), source_row=42, source_kind="bedside_delivery"
    )
    return wiring, chain


def test_missed_stage_sends_the_alert_to_the_hospital_group():
    """漏环判出来 → **告警真的发到院内消息群**（出站 ⑤ 落地，不是空壳）。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub)
        wiring, chain = _make_wiring(notifier)
        wiring.machine.start(chain, at=START)
        wiring.track(chain)

        wiring.judge_missed_stages(chain, at=START + timedelta(minutes=45))

        sent = recorded_requests()
        assert len(sent) == 1
        body = json.loads(sent[0]["body"])
        content = body["text"]["content"]
        assert chain.bag_no in content
        assert "用血申请" in content
        assert "普外科" in content
        # 告警带上受理台链接：点进去直接落到这一袋
        assert f"bag_no={chain.bag_no}" in content


def test_missed_stage_notify_event_is_persisted_on_the_chain():
    """告警出站的结论进链上事件链（只增不改），事后能复核「报没报出去」。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub)
        wiring, chain = _make_wiring(notifier)
        wiring.machine.start(chain, at=START)
        wiring.track(chain)

        wiring.judge_missed_stages(chain, at=START + timedelta(minutes=45))

        kinds = [record.kind for record in chain.events]
        assert "chain.notify.sent" in kinds
        notify_record = next(
            record for record in chain.events if record.kind == "chain.notify.sent"
        )
        assert notify_record.detail["delivered"] is True
        assert notify_record.detail["channel_id"] == CHANNEL_NOTIFY_PRIMARY
        # 事件链里不落患者标识
        assert "patient_ref" not in json.dumps(
            notify_record.detail, ensure_ascii=False
        )


def test_repeat_sweep_does_not_resend_the_same_alert():
    """常驻巡检每分钟跑一次：同一漏环**不重复刷群**。

    漏环判定本身只判一次（第二次巡检不再判出新漏环），所以告警也只发一次；
    真要重复发同一袋同一环（例如升级换级后重报），由限频窗口合并——
    见下一条用例。
    """
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub, window_seconds=300)
        wiring, chain = _make_wiring(notifier)
        wiring.machine.start(chain, at=START)
        wiring.track(chain)

        wiring.judge_missed_stages(chain, at=START + timedelta(minutes=45))
        wiring.judge_missed_stages(chain, at=START + timedelta(minutes=46))

        assert len(recorded_requests()) == 1
        stats = notifier.stats()
        assert stats["sent"] == 1
        assert stats["failed"] == 0


def test_reported_twice_for_same_bag_and_stage_is_merged():
    """同一袋同一环重复报 → 窗口内合并且计数，不刷群。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub, window_seconds=300)
        wiring, chain = _make_wiring(notifier)
        wiring.machine.start(chain, at=START)
        wiring.track(chain)

        verdict = wiring.judge_missed_stages(chain, at=START + timedelta(minutes=45))
        missed = verdict.missed[0]
        wiring.notify_missed(chain, missed, at=START + timedelta(minutes=46))

        assert len(recorded_requests()) == 1
        stats = notifier.stats()
        assert stats["sent"] == 1
        assert stats["merged"] == 1


def test_notify_state_is_readable_from_the_wiring():
    """受理台读的那份台账，就是接线层这一份。"""
    with StubServer() as stub:
        reset_requests()
        notifier = _notifier(stub)
        wiring, chain = _make_wiring(notifier)
        wiring.machine.start(chain, at=START)
        wiring.track(chain)
        wiring.judge_missed_stages(chain, at=START + timedelta(minutes=45))

        state = wiring.notify_state()
        assert state["sent"] == 1
        assert state["primary_configured"] is True
        assert state["records"][0]["bag_no"] == chain.bag_no


# ---------------------------------------------------------------------------
# 受理台接口
# ---------------------------------------------------------------------------


def test_notifications_endpoint_exposes_the_ledger(tmp_path, monkeypatch):
    """受理台有一条接口能查告警出站台账——「失败必须看得见」要有地方看。"""
    from fastapi.testclient import TestClient

    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.config import CREDENTIAL_SPECS, load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream.store import StreamStore

    with StubServer() as stub:
        reset_requests()
        for spec in CREDENTIAL_SPECS:
            monkeypatch.setenv(spec.env_key, f"test-of-{spec.env_key}")
        monkeypatch.setenv("WECOM_WEBHOOK", f"{stub.base_url}/hook")
        monkeypatch.setenv("BLOOD_NOTIFY_LOG", str(tmp_path / "notify.log"))
        settings = load_settings()
        store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
        machine = ChainMachine(load_stage_config())
        app = build_app(settings, store=store, machine=machine)
        with TestClient(app) as client:
            response = client.get("/api/notifications")
            assert response.status_code == 200
            body = response.json()
            assert body["total"] == 0
            assert body["primary_configured"] is True
            assert body["window_seconds"] == settings.notify_window_seconds
            assert "E_NOTIFY_MERGED" in body["error_codes"]
