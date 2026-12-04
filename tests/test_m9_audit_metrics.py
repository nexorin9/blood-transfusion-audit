"""M9 只增不改事件链与 Prometheus 指标。

这一条守的是**审计维度**的两件硬事：

* **历史不可改写** —— 审计链只有追加口。改写与删除在**两层**都被挡住：
  上层调用即抛固定错误码（``E_AUDIT_APPEND_ONLY``），底层数据库触发器直接
  ``RAISE(ABORT)``。迎检时有人拿着连接串去改一条记录，改不动——这才是凭据。
* **运行状态可被外部采集** —— 四类指标（队列深度 / 环节超时率 / 通道失败率 /
  回写积压）以 Prometheus 文本暴露在 ``/metrics``，口径固定，且**标签里没有
  袋号**（高基数会把采集端打爆）。

另外守一条**不留半条状态**：链状态与事件链同事务落库，迁移失败时两者一起
回滚——不会留下「链推进了但事件丢了」的半截状态。
"""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from blood_audit.audit.chain_store import (
    APPEND_ONLY_ERROR_CODE,
    AuditChainError,
    AuditChainStore,
    AuditRecord,
    records_from_events,
)
from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.chain.machine import ChainTransitionError
from blood_audit.config import CREDENTIAL_SPECS, load_settings
from blood_audit.metrics import (
    FAMILY_CHANNEL_FAILURE,
    FAMILY_CHANNEL_FAILURE_RATE,
    FAMILY_QUEUE_DEPTH,
    FAMILY_STAGE_TIMEOUT,
    FAMILY_STAGE_TIMEOUT_RATE,
    FAMILY_WRITEBACK_BACKLOG,
    LABEL_NAMES,
    METRIC_FAMILIES,
    MetricsCollector,
    MetricsLabelError,
    check_label_cardinality,
)
from blood_audit.models import BagChain
from blood_audit.serve import build_app
from blood_audit.stream import (
    KIND_MISSED_RING,
    KIND_SENTINEL,
    KIND_WRITEBACK,
    StreamStore,
    missed_ring_event,
    sentinel_triggered_event,
    writeback_event,
)

#: 固定时钟：指标重算与超时判定都用它，测试不受「跑得慢一秒」影响。
NOW = datetime(2026, 12, 3, 9, 0)
CREDENTIAL_KEYS = tuple(spec.env_key for spec in CREDENTIAL_SPECS)


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------


@pytest.fixture()
def store(tmp_path) -> StreamStore:
    return StreamStore(f"sqlite:///{tmp_path / 'audit.db'}")


@pytest.fixture()
def audit(store: StreamStore) -> AuditChainStore:
    """审计链与运行态事件流**共用同一个引擎**——这样才能共用事务。"""
    return AuditChainStore(engine=store.engine)


@pytest.fixture()
def machine() -> ChainMachine:
    return ChainMachine(load_stage_config())


def _chain(bag_no: str, dept: str = "普外科") -> BagChain:
    chain = BagChain(bag_no=bag_no)
    chain.source_kind = "file"
    chain.fields.update(
        {
            "request_no": f"REQ-{bag_no}",
            "requesting_dept": dept,
            "priority": "常规",
            "emergency": False,
            "config_version": "stages-2026.12.03-1",
        }
    )
    return chain


def _sample_lines(text_body: str, family: str) -> list[str]:
    """取某个指标族的样本行（计数器渲染时带 ``_total`` 后缀）。"""
    lines = []
    for line in text_body.splitlines():
        if not line or line.startswith("#"):
            continue
        name = line.split("{")[0].split(" ")[0]
        if name in (family, f"{family}_total"):
            lines.append(line)
    return lines


def _label_keys(line: str) -> set[str]:
    if "{" not in line:
        return set()
    body = line[line.index("{") + 1 : line.rindex("}")]
    return {item.split("=")[0].strip() for item in body.split(",") if item}


# ---------------------------------------------------------------------------
# 审计记录：主体、时间、来源报文哈希、原文锚点
# ---------------------------------------------------------------------------


def test_audit_record_carries_subject_time_hash_and_anchor(audit):
    """四样东西缺一条，就说不清「谁在什么时候干了什么」。"""
    record = AuditRecord(
        bag_no="BT-2026-0701",
        kind="chain.stage.advanced",
        at=NOW,
        subject="HL-4001",
        subject_dept="普外科",
        source_hash="9f2c1a7b4d6e8035",
        anchor="投递表第 12 行 · issued_at",
        detail={"stage": "用血申请"},
    )
    written = audit.append(record)
    assert written.seq >= 1

    stored = audit.events("BT-2026-0701")[0]
    assert stored.subject == "HL-4001"
    assert stored.subject_dept == "普外科"
    assert stored.at == NOW
    assert stored.source_hash == "9f2c1a7b4d6e8035"
    assert stored.anchor == "投递表第 12 行 · issued_at"


def test_audit_chain_keeps_state_machine_events(audit, machine):
    """状态机的环节推进事件也进审计链——九环节时间线就靠它。"""
    chain = _chain("BT-2026-0702")
    machine.start(chain, at=NOW, source_anchor="投递表第 12 行", subject="HL-4001")

    audit.apply_transition(chain, [], at=NOW)

    chain_events = audit.chain_events("BT-2026-0702")
    assert chain_events, "状态机事件没有进审计链"
    first = chain_events[0]
    assert first.kind == "chain.started"
    assert first.chain_seq == 1
    assert first.subject == "HL-4001"
    assert first.anchor == "投递表第 12 行"
    assert first.source_hash


def test_chain_event_is_not_written_twice(audit, machine):
    """同一条链事件被写两遍，唯一键挡住——审计链不重复计数。"""
    chain = _chain("BT-2026-0703")
    machine.start(chain, at=NOW, source_anchor="投递表第 12 行", subject="HL-4001")

    audit.apply_transition(chain, [], at=NOW)
    after_first = audit.count()
    audit.apply_transition(chain, [], at=NOW)

    assert audit.count() == after_first


# ---------------------------------------------------------------------------
# 同事务：链状态与事件链一起落库
# ---------------------------------------------------------------------------


def test_state_and_events_land_in_one_transaction(audit, store, machine):
    """链状态与审计记录一起落库——不是两张各写各的表。"""
    chain = _chain("BT-2026-0704")
    machine.start(chain, at=NOW, subject="HL-4001")

    audit.apply_transition(chain, [], at=NOW)

    snapshot = store.get_chain("BT-2026-0704")
    assert snapshot is not None
    assert snapshot.stage == "用血申请"
    assert snapshot.responsible_dept == "普外科"
    assert audit.count() >= 1


def test_failed_write_leaves_no_half_state(audit, store, machine):
    """迁移失败 → 链状态与事件链**一起回滚**，不留半条状态。

    故意写一条超长主体的记录（触发 CHECK 约束），整笔事务必须回滚：
    链不能停在没留下记录的新环节上，审计链也不能凭空多出一条。
    """
    chain = _chain("BT-2026-0705")
    machine.start(chain, at=NOW, subject="HL-4001")
    audit.apply_transition(chain, [], at=NOW)

    stage_before = store.get_chain("BT-2026-0705").stage
    count_before = audit.count()

    # 推进到第二环：输血治疗知情同意
    machine.advance(chain, 2, at=NOW + timedelta(minutes=5), subject="HL-4001")
    assert chain.stage == "输血治疗知情同意"

    bad = AuditRecord(
        bag_no="BT-2026-0705",
        kind="chain.stage.advanced",
        at=NOW + timedelta(minutes=5),
        subject="X" * 200,  # 超过 subject 长度上限 → 写入必然失败
    )
    with pytest.raises(IntegrityError):
        audit.apply_transition(chain, [bad], at=NOW + timedelta(minutes=5))

    assert store.get_chain("BT-2026-0705").stage == stage_before
    assert audit.count() == count_before


def test_illegal_transition_leaves_nothing_behind(audit, store, machine):
    """状态机直接拒绝的迁移（往回走），链上与库里都不留痕。"""
    chain = _chain("BT-2026-0706")
    machine.start(chain, at=NOW, subject="HL-4001")
    machine.advance(chain, 2, at=NOW + timedelta(minutes=1), subject="HL-4001")
    audit.apply_transition(chain, [], at=NOW + timedelta(minutes=1))
    count_before = audit.count()
    stage_before = store.get_chain("BT-2026-0706").stage

    with pytest.raises(ChainTransitionError) as excinfo:
        machine.advance(chain, 1, at=NOW + timedelta(minutes=2))
    assert excinfo.value.code == "E_ILLEGAL_TRANSITION"

    assert audit.count() == count_before
    assert store.get_chain("BT-2026-0706").stage == stage_before


# ---------------------------------------------------------------------------
# 只增不改：两层都挡住
# ---------------------------------------------------------------------------


def test_update_event_is_rejected(audit, machine):
    """上层调用改写口 → 固定错误码，不静默改历史。"""
    chain = _chain("BT-2026-0707")
    machine.start(chain, at=NOW, subject="HL-4001")
    audit.apply_transition(chain, [], at=NOW)

    with pytest.raises(AuditChainError) as excinfo:
        audit.update_event(1, subject="改过了")
    assert excinfo.value.code == APPEND_ONLY_ERROR_CODE
    assert "只增不改" in excinfo.value.message

    # 记录没被动过
    assert audit.events("BT-2026-0707")[0].subject == "HL-4001"


def test_delete_event_is_rejected(audit, machine):
    chain = _chain("BT-2026-0708")
    machine.start(chain, at=NOW, subject="HL-4001")
    audit.apply_transition(chain, [], at=NOW)

    with pytest.raises(AuditChainError) as excinfo:
        audit.delete_event(1)
    assert excinfo.value.code == APPEND_ONLY_ERROR_CODE
    assert audit.count() >= 1


def test_database_rejects_update_and_delete(audit, store, machine):
    """数据库层面兜住：直接拿连接串改记录也改不动。"""
    chain = _chain("BT-2026-0709")
    machine.start(chain, at=NOW, subject="HL-4001")
    audit.apply_transition(chain, [], at=NOW)
    count_before = audit.count()

    with pytest.raises(IntegrityError):
        with store.engine.begin() as conn:
            conn.execute(
                text("UPDATE audit_chain_event SET subject = '改过了' WHERE seq = 1")
            )
    with pytest.raises(IntegrityError):
        with store.engine.begin() as conn:
            conn.execute(text("DELETE FROM audit_chain_event WHERE seq = 1"))

    assert audit.count() == count_before
    assert audit.events("BT-2026-0709")[0].subject == "HL-4001"


# ---------------------------------------------------------------------------
# 四类指标
# ---------------------------------------------------------------------------


@pytest.fixture()
def populated(store, audit, machine):
    """造一批现场数据：在途袋次、超时袋次、漏环、哨兵、回写失败各一。"""
    # 一条**已超时**的在途袋次（起链于两小时前，时限 30 分钟）
    overdue = _chain("BT-2026-0801")
    machine.start(overdue, at=NOW - timedelta(hours=2), subject="HL-4001")
    store.apply_chain(overdue, [], at=NOW - timedelta(hours=2))

    # 一条正常在途
    running = _chain("BT-2026-0802", dept="心内科")
    machine.start(running, at=NOW - timedelta(minutes=5), subject="HL-2002")
    store.apply_chain(running, [], at=NOW - timedelta(minutes=5))

    # 漏环告警
    store.append_events(
        [
            missed_ring_event(
                "BT-2026-0801",
                at=NOW,
                seq=1,
                stage="用血申请",
                dept="普外科",
                staff_id="HL-4001",
                overdue_seconds=5400,
            )
        ]
    )
    # 失联哨兵
    store.append_events(
        [
            sentinel_triggered_event(
                "BT-2026-0802",
                at=NOW,
                seq=1,
                stage="用血申请",
                channel_id="CH-BEDSIDE-01",
                dept="心内科",
                reason="责任通道不可达",
                failure_count=3,
            )
        ]
    )
    # 回写失败（写回积压）
    store.append_events(
        [
            writeback_event(
                "BT-2026-0801",
                at=NOW,
                writeback_type="输后管理",
                ok=False,
                error="E_OUTBOUND_SERVER_ERROR",
            )
        ]
    )
    return store


def test_four_metric_families_are_exposed(populated):
    """四类指标各至少一条样本。"""
    collector = MetricsCollector(populated, clock=lambda: NOW)
    body = collector.render()

    for category, families in METRIC_FAMILIES.items():
        for family in families:
            samples = _sample_lines(body, family)
            assert samples, f"{category} 的指标族 {family} 没有样本"
            assert f"# TYPE {family}" in body or f"# TYPE {family}_total" in body


def test_metric_values_match_the_ledger(populated):
    """指标数字与事件链重算一致——口径固定，不靠手工维护。"""
    collector = MetricsCollector(populated, clock=lambda: NOW)
    groups = collector.collect()

    key = ("用血申请", "普外科")
    assert key in groups
    stats = groups[key]
    assert stats.in_flight == 1
    assert stats.overdue == 1
    assert stats.timeout_events == 1
    assert stats.timeout_rate == 1.0
    assert stats.channel_failures == 1  # 写回失败
    assert stats.writeback_backlog == 1

    heart = groups[("用血申请", "心内科")]
    assert heart.in_flight == 1
    assert heart.overdue == 0
    assert heart.channel_failures == 1  # 哨兵


def test_metric_labels_carry_no_bag_number(populated):
    """标签里没有袋号——高位基数会把采集端打爆。"""
    collector = MetricsCollector(populated, clock=lambda: NOW)
    body = collector.render()

    assert "BT-2026-" not in body
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        assert _label_keys(line) <= set(LABEL_NAMES), f"标签越界：{line}"


def test_label_guard_rejects_high_cardinality_keys():
    """想塞袋号进标签 → 当场报错，不是默默丢掉。"""
    with pytest.raises(MetricsLabelError):
        check_label_cardinality(
            {"stage": "配血", "dept": "输血科", "bag_no": "BT-2026-0801"}
        )
    with pytest.raises(MetricsLabelError):
        check_label_cardinality({"stage": "配血", "dept": "输血科", "patient_ref": "P-1"})

    assert check_label_cardinality({"stage": "配血", "dept": "输血科"}) == {
        "stage": "配血",
        "dept": "输血科",
    }


def test_counter_family_uses_total_suffix(populated):
    """计数器渲染时补 ``_total`` 后缀（与源产品的 prometheus-client 约定一致）。"""
    collector = MetricsCollector(populated, clock=lambda: NOW)
    body = collector.render()
    assert f"{FAMILY_STAGE_TIMEOUT}_total" in body
    assert f"{FAMILY_CHANNEL_FAILURE}_total" in body
    assert f"{FAMILY_QUEUE_DEPTH}{{" in body
    assert f"{FAMILY_STAGE_TIMEOUT_RATE}{{" in body
    assert f"{FAMILY_CHANNEL_FAILURE_RATE}{{" in body
    assert f"{FAMILY_WRITEBACK_BACKLOG}{{" in body


# ---------------------------------------------------------------------------
# 受理台：/metrics 与审计链都要真的接上
# ---------------------------------------------------------------------------


@pytest.fixture()
def serve_ctx(tmp_path, monkeypatch):
    """受理台测试实例：独立库文件 + 全套凭据。"""
    for key in CREDENTIAL_KEYS:
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    machine = ChainMachine(load_stage_config())
    app = build_app(settings, store=store, machine=machine)
    with TestClient(app) as test_client:
        yield test_client, store, app


def test_metrics_endpoint_serves_four_families(serve_ctx):
    client, _store, _app = serve_ctx
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0901",
            "request_no": "REQ-2026-0011",
            "requesting_dept": "普外科",
            "abo": "O",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "HL-4001",
            "subject_dept": "普外科",
        },
    )

    response = client.get("/metrics")
    assert response.status_code == 200
    body = response.text
    for category, families in METRIC_FAMILIES.items():
        for family in families:
            assert _sample_lines(body, family), f"{category} 的 {family} 没有样本"
    assert "BT-2026-0901" not in body


def test_accepted_request_lands_in_audit_chain(serve_ctx):
    """受理台受理一条申请 → 审计链里就有那条凭据（不是死代码）。"""
    client, _store, app = serve_ctx
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0902",
            "request_no": "REQ-2026-0012",
            "requesting_dept": "普外科",
            "abo": "A",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "HL-4001",
            "subject_dept": "普外科",
        },
    )

    audit_store: AuditChainStore = app.state.audit_store
    records = audit_store.events("BT-2026-0902")
    assert records, "受理台受理的申请没有进审计链"
    kinds = {record.kind for record in records}
    assert "request.accepted" in kinds
    assert "chain.started" in kinds
    # 每条记录都带齐主体、时间、来源报文哈希与原文锚点
    for record in records:
        assert record.at is not None
        assert record.kind
        assert record.anchor or record.kind.startswith("chain.")


def test_audit_records_mirror_stream_events(serve_ctx):
    """审计记录与运行态事件一一对应——同一件事，两份记法。"""
    client, store, app = serve_ctx
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0903",
            "request_no": "REQ-2026-0013",
            "requesting_dept": "心内科",
            "abo": "B",
            "rhd": "Negative",
            "volume_ml": 200,
            "subject": "HL-2002",
            "subject_dept": "心内科",
        },
    )

    stream_events = store.events_after(0, limit=100)
    audit_records = app.state.audit_store.events("BT-2026-0903")
    stream_kinds = [event.kind for event in stream_events if event.bag_no == "BT-2026-0903"]
    audit_kinds = [record.kind for record in audit_records]
    for kind in stream_kinds:
        assert kind in audit_kinds, f"运行态事件 {kind} 没有对应的审计记录"
