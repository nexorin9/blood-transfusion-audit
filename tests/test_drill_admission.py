"""M8 替身演练通道、急救优先队列与前置准入拒绝。

三条能力各守一件事：

* **替身责任通道**：握手（HELLO / READY）之后能应答一次临床审批回传与一次
  床旁观察回传，且同种子两次产出逐条一致——演练要能重复演，不能演一次一个样；
* **急救优先队列**：急救袋次插到队首、时限缩短、豁免前置审批**并留痕**；
* **前置准入拒绝**：超出输血科承接能力先拒收，原因里说得清**当前在途数与
  上限**，不静默排队。

另加两条纪律断言：**演练记录与真实审核记录物理分开**（袋号带 ``DRILL-``
前缀、记录落 ``data/drill/``、不进 ``chain_state`` 表），以及**准入拒绝在
接口上真的拦得住**（超限返回 429 与固定错误码）。
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.config import load_settings
from blood_audit.drill import (
    E_ADMISSION_CAPACITY_EXCEEDED,
    E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED,
    AdmissionGate,
    AdmissionPolicy,
    AdmissionRequest,
    DrillOptions,
    DrillRunner,
    MockNode,
    MockNodeConfig,
    MockTask,
)
from blood_audit.drill.mock_node import (
    KIND_BEDSIDE_OBSERVATION,
    KIND_CLINICAL_APPROVAL,
)
from blood_audit.errors import service_error_code_table
from blood_audit.models import StageState
from blood_audit.routing import ResponsibilityRegistry
from blood_audit.serve import build_app
from blood_audit.stream import StreamStore

BASE_AT = datetime(2026, 1, 5, 8, 0)


# ---------------------------------------------------------------------------
# 替身责任通道
# ---------------------------------------------------------------------------


def _node(**overrides) -> MockNode:
    config = overrides.pop("config", MockNodeConfig(seed=42))
    registry = overrides.pop("registry", ResponsibilityRegistry())
    defaults = {
        "node_id": "01",
        "role": "临床医师",
        "dept": "普外科",
        "staff_id": "LC-DRILL-01",
        "config": config,
        "registry": registry,
    }
    defaults.update(overrides)
    return MockNode(**defaults)


def test_handshake_registers_a_dispatchable_channel():
    """握手 = 向责任通道注册表登记 + 置为可派（HELLO / READY 两步）。"""
    registry = ResponsibilityRegistry()
    node = _node(registry=registry)

    result = node.handshake(BASE_AT)

    assert result.ok is True
    assert result.channel_id == "CH-DRILL-01"
    assert result.role == "临床医师"
    assert result.dept == "普外科"
    assert result.staff_id == "LC-DRILL-01"
    # READY：这条通道此刻真的能派到活
    channel = registry.get("CH-DRILL-01")
    assert channel.is_available is True
    assert channel.online is True
    assert channel.sentinel is False
    assert registry.online_ids() == ["CH-DRILL-01"]


def test_handshake_refuses_a_channel_id_owned_by_someone_else():
    """身份对不上就**不握手**——演练宁可少一条通道，也不能派错人。"""
    registry = ResponsibilityRegistry()
    _node(registry=registry).handshake(BASE_AT)
    other = _node(registry=registry, staff_id="LC-OTHER-9")

    result = other.handshake(BASE_AT)

    assert result.ok is False
    assert "已登记为别的责任方" in result.reason


def test_mock_node_answers_a_clinical_approval_callback():
    """替身能应答一次临床审批回传：知情同意这一环。"""
    node = _node()
    node.handshake(BASE_AT)
    task = MockTask(
        bag_no="DRILL-2026-0001",
        seq=2,
        stage="输血治疗知情同意",
        role="临床医师",
        dept="普外科",
        at=BASE_AT,
    )

    callbacks = node.run_task(task)

    assert len(callbacks) == 1
    callback = callbacks[0]
    assert callback.kind == KIND_CLINICAL_APPROVAL
    assert callback.bag_no == "DRILL-2026-0001"
    assert callback.staff_id == "LC-DRILL-01"
    assert callback.payload["consent_signed_by"] == "LC-DRILL-01"
    assert callback.payload["consent_signed_at"] == BASE_AT
    assert "输血治疗知情同意" in callback.source_anchor
    # 接过的棒不留在队列里
    assert node.pending() == 0


def test_mock_node_answers_a_bedside_observation_callback_in_chunks():
    """替身能应答一次床旁观察回传，按 output_chunk_size 分批发。"""
    node = _node(
        role="床旁护理",
        dept="普外科",
        staff_id="HL-DRILL-01",
        config=MockNodeConfig(seed=42, output_chunk_size=2),
    )
    node.handshake(BASE_AT)
    task = MockTask(
        bag_no="DRILL-2026-0001",
        seq=7,
        stage="输中观察",
        role="床旁护理",
        dept="普外科",
        at=BASE_AT,
        observation_items=("输注速度", "患者反应", "血压"),
    )

    callbacks = node.run_task(task)

    assert len(callbacks) == 2  # 3 项观察按每批 2 项分成两批
    assert all(item.kind == KIND_BEDSIDE_OBSERVATION for item in callbacks)
    observed = [
        entry["item"] for item in callbacks for entry in item.payload["observations"]
    ]
    assert observed == ["输注速度", "患者反应", "血压"]
    # 分批：第一批 2 项，第二批 1 项
    assert len(callbacks[0].payload["observations"]) == 2
    assert len(callbacks[1].payload["observations"]) == 1


def test_mock_node_output_is_deterministic_for_the_same_seed():
    """同种子两次跑，产出逐条一致——演练要能重复演。"""
    payloads = []
    for _ in range(2):
        node = _node(config=MockNodeConfig(seed=7, output_chunk_size=1))
        node.handshake(BASE_AT)
        task = MockTask(
            bag_no="DRILL-2026-0001",
            seq=7,
            stage="输中观察",
            role="床旁护理",
            dept="普外科",
            at=BASE_AT,
            observation_items=("输注速度", "患者反应", "血压"),
        )
        payloads.append([item.to_dict() for item in node.run_task(task)])
    assert payloads[0] == payloads[1]


# ---------------------------------------------------------------------------
# 急救优先队列
# ---------------------------------------------------------------------------


def test_emergency_request_jumps_the_queue():
    """急救插到队首——后到的急救排在先到的常规前面。"""
    gate = AdmissionGate(
        AdmissionPolicy(capacity=10, emergency_capacity=5),
        in_flight_provider=lambda: 0,
    )

    normal = gate.check_admission(AdmissionRequest(bag_no="BT-0001", request_no="R1"))
    emergency = gate.check_admission(
        AdmissionRequest(bag_no="BT-0002", request_no="R2", priority="急救")
    )

    assert normal.admitted is True
    assert normal.queue_position == 1
    assert emergency.admitted is True
    assert emergency.queue_position == 1
    assert emergency.emergency is True
    assert gate.queued() == ["BT-0002", "BT-0001"]


def test_emergency_gets_shorter_deadline_than_a_routine_request():
    """急救袋次的环节时限取缩短值（时限从版本化环节配置取）。"""
    gate = AdmissionGate(
        AdmissionPolicy(capacity=10, emergency_capacity=5),
        in_flight_provider=lambda: 0,
        config=load_stage_config(),
    )

    routine = gate.deadline_minutes_for(emergency=False, seq=1)
    emergency = gate.deadline_minutes_for(emergency=True, seq=1)

    assert emergency < routine
    assert emergency == load_stage_config().by_seq(1).emergency_deadline_minutes


def test_emergency_exemption_is_recorded_on_the_node_and_in_the_event_chain(tmp_path):
    """豁免前置审批要**留痕**：节点备注与事件链里都写明依据，不留空白。"""
    options = DrillOptions(
        bags=1,
        seed=20260101,
        out_dir=tmp_path / "drill",
        emergency_every=1,
        exempt_emergency_approval=True,
    )
    report = DrillRunner(options).run()

    assert report.admitted == 1
    assert report.closed == 1
    records = [
        json.loads(line)
        for line in (tmp_path / "drill" / "drill-records.jsonl").read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]
    record = records[0]
    assert record["emergency"] is True

    stage2 = next(s for s in record["stages"] if s["seq"] == 2)
    assert "因急救标志豁免" in stage2["note"]
    assert "十七（二）3" in stage2["note"]

    advanced = [
        event
        for event in record["events"]
        if event["kind"] == "chain.stage.advanced" and event["detail"].get("seq") == 2
    ]
    assert advanced
    assert "因急救标志豁免" in advanced[0]["detail"]["emergency_exemption"]


def test_emergency_without_exemption_stops_at_pending_confirmation(tmp_path):
    """豁免开关没开，急救袋次就**卡在待确认**——不自动放行后续环节。"""
    options = DrillOptions(
        bags=1,
        seed=20260101,
        out_dir=tmp_path / "drill",
        emergency_every=1,
        exempt_emergency_approval=False,
    )
    report = DrillRunner(options).run()

    assert report.admitted == 1
    assert report.closed == 0
    records = [
        json.loads(line)
        for line in (tmp_path / "drill" / "drill-records.jsonl").read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]
    record = records[0]
    assert record["state"] == StageState.PENDING_CONFIRM.value
    held = [e for e in record["events"] if e["kind"] == "chain.stage.held"]
    assert held
    assert held[0]["detail"]["code"] == "E_CONFIRMATION_MISSING"


# ---------------------------------------------------------------------------
# 前置准入拒绝
# ---------------------------------------------------------------------------


def test_over_capacity_request_is_rejected_with_an_actionable_reason():
    """超出承接能力先拒收，原因里说得清在途数与上限。"""
    gate = AdmissionGate(
        AdmissionPolicy(capacity=2, emergency_capacity=5),
        in_flight_provider=lambda: 2,
    )

    decision = gate.check_admission(
        AdmissionRequest(bag_no="BT-0009", request_no="R9")
    )

    assert decision.admitted is False
    assert decision.code == E_ADMISSION_CAPACITY_EXCEEDED
    assert decision.in_flight == 2
    assert decision.limit == 2
    assert "在途袋次已达 2 条" in decision.reason
    assert "上限 2 条" in decision.reason
    assert "先拒收" in decision.reason
    # 被拒的袋次不进队列——不静默排队
    assert gate.queued() == []


def test_emergency_over_its_own_quota_is_rejected_with_its_own_code():
    """急救有独立额度；额度也满了就拒，并给急救的处置办法。"""
    gate = AdmissionGate(
        AdmissionPolicy(capacity=10, emergency_capacity=1),
        in_flight_provider=lambda: 5,
    )
    gate.check_admission(
        AdmissionRequest(bag_no="BT-E1", priority="急救", emergency=True)
    )

    decision = gate.check_admission(
        AdmissionRequest(bag_no="BT-E2", priority="急救", emergency=True)
    )

    assert decision.admitted is False
    assert decision.code == E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED
    assert "急救额度 1 条" in decision.reason
    assert "输血科值班岗" in decision.reason


def test_admission_error_codes_are_registered_in_the_fixed_table():
    """两个准入错误码都在固定错误码表里登记：码、含义、处置三样不缺。"""
    table = {row["code"]: row for row in service_error_code_table()}
    assert E_ADMISSION_CAPACITY_EXCEEDED in table
    assert E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED in table
    for code in (E_ADMISSION_CAPACITY_EXCEEDED, E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED):
        assert table[code]["含义"]
        assert table[code]["处置"]


def test_release_frees_the_slot():
    """闭环或作废后出队，在途名额还回来。"""
    gate = AdmissionGate(
        AdmissionPolicy(capacity=1, emergency_capacity=5),
        in_flight_provider=lambda: 0,
    )
    gate.check_admission(AdmissionRequest(bag_no="BT-0001"))

    assert gate.release("BT-0001") is True
    assert gate.queued() == []
    assert gate.release("BT-0001") is False


def test_admission_policy_rejects_a_non_positive_capacity():
    with pytest.raises(ValueError):
        AdmissionPolicy(capacity=0)
    with pytest.raises(ValueError):
        AdmissionPolicy(emergency_capacity=-1)


# ---------------------------------------------------------------------------
# 演练模式入口
# ---------------------------------------------------------------------------


def test_drill_runs_the_nine_stages_and_closes(tmp_path):
    """演练注入模拟袋次，把九环节全链跑通。"""
    options = DrillOptions(
        bags=2, seed=20260101, out_dir=tmp_path / "drill", emergency_every=2
    )
    report = DrillRunner(options).run()

    assert report.injected == 2
    assert report.admitted == 2
    assert report.rejected == 0
    assert report.closed == 2
    assert report.callbacks > 0
    records = [
        json.loads(line)
        for line in (tmp_path / "drill" / "drill-records.jsonl").read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]
    assert len(records) == 2
    for record in records:
        assert record["closed"] is True
        assert record["state"] == StageState.CLOSED.value
        assert [stage["seq"] for stage in record["stages"]] == [1, 2, 3, 4, 5, 6, 7, 8, 9]
        # 每环都有责任方与时间戳
        for stage in record["stages"]:
            assert stage["responsible"] is not None
            assert stage["started_at"]
            assert stage["ended_at"]


def test_drill_records_are_kept_separate_from_real_audit_records(tmp_path):
    """演练记录带 drill 标记、袋号带 DRILL- 前缀、单独落盘。"""
    options = DrillOptions(bags=1, seed=20260101, out_dir=tmp_path / "drill")
    report = DrillRunner(options).run()

    records_path = Path(report.records_path)
    assert records_path.exists()
    assert records_path.parent.name == "drill"
    assert records_path.name == "drill-records.jsonl"

    record = json.loads(records_path.read_text(encoding="utf-8").splitlines()[0])
    assert record["drill"] is True
    assert record["record_kind"] == "drill"
    assert record["bag_no"].startswith("DRILL-")
    assert record["request_no"].startswith("DRILL-")
    # 演练记录里没有真实审核状态表的东西——演练目录里不落任何数据库文件
    assert list(records_path.parent.glob("*.db")) == []
    # 演练摘要里的每条链也都带 drill 标记
    assert all(chain.get("drill") is True for chain in report.chains)


def test_drill_emergency_bag_gets_a_shorter_deadline_than_a_routine_bag(tmp_path):
    """急救袋次的环节时限确实比常规短（同一个环节配置里的两套时限）。

    比的是**时限长度**而不是绝对时点——两条袋次落在不同的日子上，
    绝对时点不可比。
    """
    options = DrillOptions(
        bags=2, seed=20260101, out_dir=tmp_path / "drill", emergency_every=2
    )
    report = DrillRunner(options).run()
    records = [
        json.loads(line)
        for line in Path(report.records_path).read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]
    routine = next(r for r in records if not r["emergency"])
    emergency = next(r for r in records if r["emergency"])

    def _window(record: dict, seq: int) -> int:
        stage = next(s for s in record["stages"] if s["seq"] == seq)
        started = datetime.strptime(stage["started_at"], "%Y-%m-%d %H:%M:%S")
        due = datetime.strptime(stage["due_at"], "%Y-%m-%d %H:%M:%S")
        return int((due - started).total_seconds() // 60)

    # 第一环：常规 30 分钟，急救 10 分钟
    assert _window(routine, 1) == 30
    assert _window(emergency, 1) == 10
    # 输后管理那环也一样：常规 480 分钟，急救 120 分钟
    assert _window(routine, 8) == 480
    assert _window(emergency, 8) == 120


def test_drill_is_reproducible_for_the_same_seed(tmp_path):
    """同种子两次演练，事件序列逐条一致。"""
    def _sequence(out_dir: Path) -> list:
        report = DrillRunner(
            DrillOptions(bags=2, seed=99, out_dir=out_dir)
        ).run()
        records = [
            json.loads(line)
            for line in Path(report.records_path).read_text(
                encoding="utf-8"
            ).splitlines()
            if line.strip()
        ]
        return [
            (record["bag_no"], [(e["kind"], e["detail"].get("seq")) for e in record["events"]])
            for record in records
        ]

    assert _sequence(tmp_path / "a") == _sequence(tmp_path / "b")


def test_drill_rejects_over_capacity_bags_with_a_reason(tmp_path):
    """演练里也能演超限拒收：容量 1 注入 3 条，后两条被拒并写明原因。"""
    options = DrillOptions(
        bags=3, seed=20260101, capacity=1, out_dir=tmp_path / "drill"
    )
    report = DrillRunner(options).run()

    assert report.admitted == 1
    assert report.rejected == 2
    rejected = [d for d in report.decisions if not d.admitted]
    assert all(d.code == E_ADMISSION_CAPACITY_EXCEEDED for d in rejected)
    assert all("上限 1 条" in d.reason for d in rejected)
    # 被拒的袋次**也要留记录**（不能悄悄消失）
    records = [
        json.loads(line)
        for line in (tmp_path / "drill" / "drill-records.jsonl").read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]
    assert len(records) == 3
    rejected_records = [r for r in records if not r.get("admitted", True)]
    assert len(rejected_records) == 2
    assert all(r["drill"] is True for r in rejected_records)
    assert all(r["code"] == E_ADMISSION_CAPACITY_EXCEEDED for r in rejected_records)
    assert all(r["bag_no"].startswith("DRILL-") for r in rejected_records)
    rejected_chains = [c for c in report.chains if c.get("admitted") is False]
    assert len(rejected_chains) == 2
    assert all(c["code"] == E_ADMISSION_CAPACITY_EXCEEDED for c in rejected_chains)


# ---------------------------------------------------------------------------
# 接口上的准入拒绝
# ---------------------------------------------------------------------------


def test_api_rejects_over_capacity_request_with_429_and_fixed_code(tmp_path):
    """超限申请在接口上被拒：429 + 固定错误码 + 说清原因的文案。"""
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    machine = ChainMachine(load_stage_config())
    gate = AdmissionGate(
        AdmissionPolicy(capacity=1, emergency_capacity=5),
        in_flight_provider=lambda: store.chain_count(),
        config=machine.config,
    )
    app = build_app(settings, store=store, machine=machine, gate=gate)

    with TestClient(app) as client:
        first = client.post(
            "/api/requests",
            json={"bag_no": "BT-2026-0401", "requesting_dept": "普外科"},
        )
        assert first.status_code == 201
        assert first.json()["admission"]["admitted"] is True

        second = client.post(
            "/api/requests",
            json={"bag_no": "BT-2026-0402", "requesting_dept": "普外科"},
        )
        assert second.status_code == 429
        body = second.json()
        assert body["code"] == E_ADMISSION_CAPACITY_EXCEEDED
        assert "上限 1 条" in body["message"]
        assert body["field_path"] == "in_flight"
        assert body["value"] == 1


def test_live_app_enables_the_emergency_pre_approval_exemption(tmp_path):
    """受理台默认开着急救豁免（R3）——急救等不得签字走完，链不能因此停住。

    豁免不是默认行为，但**默认关着的状态机**在受理台上要用默认开的那个，
    所以这里钉住受理台装配出来的状态机确实是开着的。
    """
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    app = build_app(settings, store=store)

    assert app.state.machine._exempt_emergency_confirmation is True


def test_api_admits_emergency_request_over_a_full_regular_queue(tmp_path):
    """常规额度满了，急救仍然受理并插到前面（急救不排常规队）。"""
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    machine = ChainMachine(load_stage_config())
    gate = AdmissionGate(
        AdmissionPolicy(capacity=1, emergency_capacity=5),
        in_flight_provider=lambda: store.chain_count(),
        config=machine.config,
    )
    app = build_app(settings, store=store, machine=machine, gate=gate)

    with TestClient(app) as client:
        client.post(
            "/api/requests",
            json={"bag_no": "BT-2026-0501", "requesting_dept": "普外科"},
        )
        emergency = client.post(
            "/api/requests",
            json={
                "bag_no": "BT-2026-0502",
                "requesting_dept": "普外科",
                "priority": "急救",
                "emergency": True,
            },
        )

        assert emergency.status_code == 201
        admission = emergency.json()["admission"]
        assert admission["admitted"] is True
        assert admission["emergency"] is True
        assert admission["queue_position"] == 1
        assert admission["exemption_basis"]
