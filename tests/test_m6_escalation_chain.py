"""M6 三级升级链：护士长 → 输血科 → 医务科。

**告警发出去没人管，等于没发。** 漏环判出来了、通道失联了、兜底阶梯走完仍
无人认领——这些事都会停在一个人身上：「已经报了，但没人管」。本文件断言
六件事：

* **配置**：三级顺序与各级响应时限走版本化配置；配置写错**拒绝装载**，不静默
  按默认值继续跑（升级口径错了，等于告警发给了不该发的人）；
* **升级请求**：带漏环详情（环节 / 责任科室 / 已超时时长 / 时限依据）、袋号与
  接收方——只说「升级了」对方不知道要管什么；
* **超时自动升级**：这一级响应时限到了没人应答，**自动升下一级**，且每一跳
  都留痕；
* **响应闭环**：接收方确认或处理完成后该条升级关闭，记响应人、响应时刻与
  响应时长；
* **同一漏环不重复开**：键是「袋号 + 环节序号」，漏环判定升级与兜底路由升级
  收敛到同一条；
* **记录不可改写**：升级台账只增不改——升级记录是审计凭据。

另加两条边界：已到最高一级不再往上（**转人工处理**，不静默丢弃）与响应校验
（响应必须写结果、已关闭不重复响应、找不到的升级单不认）。

对应源产品客户端 crate 导出面上的 ``pub use transport::ENGINE_CORE_DEAD_SENTINEL``
与 ``pub use client::{CoordinatorMode, EngineCoreClient, …}``（**把一件事交出去
等人应答，不应答就走异常路径**的类型职责在导出面可核验；源 ``transport.rs`` /
``client.rs`` 本轮未摘录，只作语义参照 + 本轮自实现 + 自测）。
"""

from __future__ import annotations

import dataclasses
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.outbound import Deliverer, HttpOutboundTransport
from blood_audit.routing.dispatch import Dispatcher, load_route_table
from blood_audit.routing.duty import load_duty_table
from blood_audit.routing.fallback import FallbackRouter, load_fallback_config
from blood_audit.routing.registry import (
    ChannelRole,
    ResponsibleChannel,
    ResponsibilityRegistry,
)
from blood_audit.sentinel.escalation import (
    CASE_CLOSED,
    CASE_OPEN,
    ESCALATION_ERROR_CODES,
    ESCALATION_LEVEL_BLOOD_BANK,
    ESCALATION_LEVEL_MEDICAL_AFFAIRS,
    ESCALATION_LEVEL_NURSE_LEAD,
    RECORD_OPEN,
    RECORD_RESPONDED,
    RECORD_TIMEOUT,
    EscalationChain,
    EscalationError,
    load_escalation_config,
)
from blood_audit.stream.events import KIND_ESCALATION, STREAM_EVENT_KINDS
from blood_audit.wiring import ChainWiring

ROUTING_DIR = Path(__file__).parent.parent / "src" / "blood_audit" / "routing"
SENTINEL_DIR = Path(__file__).parent.parent / "src" / "blood_audit" / "sentinel"

AT = datetime(2026, 12, 3, 9, 30, 0)  # 普外科白班当班时段内

BASE_FIELDS: dict[str, object] = {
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


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------


def make_chain(**overrides):
    """造一条统一袋链（字段形态与三种取数形态归一后的结构一致）。"""
    raw = dict(BASE_FIELDS)
    for key, value in overrides.items():
        if value is None:
            raw.pop(key, None)
        else:
            raw[key] = value
    return normalize_chain(raw, source_row=42, source_kind="bedside_delivery")


def make_registry() -> ResponsibilityRegistry:
    """普外科临床医师白/夜两班 + 床旁白/夜两班 + 输血科配血岗白班。

    与 ``duty.yaml`` 的班次一一对应——责任方跟班次走，册上的人才能被派到。
    """
    return ResponsibilityRegistry(
        [
            ResponsibleChannel(
                channel_id="CH-LC-01",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-LC-02",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3101",
                dept="普外科",
                shift="夜班",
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


@pytest.fixture()
def registry():
    return make_registry()


@pytest.fixture()
def duty():
    return load_duty_table(ROUTING_DIR / "duty.yaml")


@pytest.fixture()
def routes():
    return load_route_table(ROUTING_DIR / "route_table.yaml")


@pytest.fixture()
def dispatcher(registry, routes, duty):
    return Dispatcher(registry, routes, duty_resolver=duty.resolver())


@pytest.fixture()
def router(registry, duty, routes, dispatcher):
    return FallbackRouter(
        registry,
        duty,
        routes,
        dispatcher,
        config=load_fallback_config(ROUTING_DIR / "fallback.yaml"),
    )


@pytest.fixture()
def escalation_config():
    return load_escalation_config(SENTINEL_DIR / "escalation.yaml")


@pytest.fixture()
def chain(escalation_config, duty):
    """升级链（接上值班表：接收方按当班人解析）。"""
    return EscalationChain(config=escalation_config, duty_table=duty)


@pytest.fixture()
def wiring(registry, dispatcher, router, chain):
    """接线层：责任通道表、派发器、兜底路由与升级链都接上。"""
    return ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=dispatcher,
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        duty=router.duty_table,
        fallback=router,
        sentinel_threshold=3,
        escalation=chain,
    )


# ---------------------------------------------------------------------------
# 配置：三级顺序与响应时限
# ---------------------------------------------------------------------------


def test_escalation_config_carries_three_levels_with_response_deadlines(
    escalation_config,
) -> None:
    """三级顺序固定：护士长 → 输血科 → 医务科，各级带响应时限。"""
    levels = escalation_config.levels
    assert [item.level for item in levels] == [
        ESCALATION_LEVEL_NURSE_LEAD,
        ESCALATION_LEVEL_BLOOD_BANK,
        ESCALATION_LEVEL_MEDICAL_AFFAIRS,
    ]
    assert [item.label for item in levels] == ["护士长", "输血科", "医务科"]
    assert all(item.response_minutes > 0 for item in levels)
    # 护士长属于责任科室：dept 留空 = 跟着漏环的责任科室走
    assert levels[0].dept == ""
    assert levels[1].dept == "输血科"
    assert levels[2].dept == "医务科"
    assert escalation_config.version
    assert escalation_config.max_level == ESCALATION_LEVEL_MEDICAL_AFFAIRS


@pytest.mark.parametrize(
    "body",
    [
        "levels: []",  # 一个级别都没有
        "levels:\n  - level: 1\n    label: 护士长\n    role: 护士长\n    response_minutes: 0",
        "levels:\n  - level: 1\n    label: 护士长\n    response_minutes: 15",  # 缺 role
        "levels:\n  - level: 1\n    label: 护士长\n    role: 护士长\n    response_minutes: 15\n  - level: 3\n    label: 医务科\n    role: 医务科\n    response_minutes: 60",
    ],
)
def test_invalid_escalation_config_is_refused(tmp_path, body: str) -> None:
    """配置写错**拒绝装载**：不静默按默认值继续跑。

    升级口径错了，等于告警发给了不该发的人——宁可起不来。
    """
    path = tmp_path / "escalation.yaml"
    path.write_text(
        "version: \"escalation-broken-1\"\n" + body + "\n", encoding="utf-8"
    )
    with pytest.raises(EscalationError) as excinfo:
        load_escalation_config(path)
    assert excinfo.value.code == "E_ESCALATION_CONFIG_INVALID"
    assert excinfo.value.field_path
    assert "E_ESCALATION_CONFIG_INVALID" in ESCALATION_ERROR_CODES


def test_escalation_config_without_version_is_refused(tmp_path) -> None:
    """缺 version 直接拒收——「当时是按哪一版口径往上找的」必须说得清。"""
    path = tmp_path / "escalation.yaml"
    path.write_text(
        "levels:\n  - level: 1\n    label: 护士长\n    role: 护士长\n"
        "    response_minutes: 15\n",
        encoding="utf-8",
    )
    with pytest.raises(EscalationError) as excinfo:
        load_escalation_config(path)
    assert excinfo.value.code == "E_ESCALATION_CONFIG_INVALID"
    assert excinfo.value.field_path == "escalation.version"


# ---------------------------------------------------------------------------
# 开升级：带漏环详情
# ---------------------------------------------------------------------------


def test_opening_an_escalation_carries_the_missed_details(chain) -> None:
    """升级请求带漏环详情、袋号、责任科室与已超时时长。

    只发一句「升级了」，护士长不知道该管哪一环——详情必须跟着走。
    """
    outcome = chain.open(
        bag_no="BT-2026-0701",
        seq=3,
        stage="适应证判断",
        dept="普外科",
        reason="适应证判断超时 20 分钟未回传",
        missed={
            "stage": "适应证判断",
            "seq": 3,
            "dept": "普外科",
            "staff_id": "LC-3001",
            "overdue_seconds": 1200,
            "overdue_minutes": 20,
            "deadline_minutes": 30,
            "config_version": "stages-2026.12.03-1",
        },
        at=AT,
    )
    assert outcome.action == "opened"
    assert outcome.level == ESCALATION_LEVEL_NURSE_LEAD
    assert outcome.to_dept == "普外科"  # 护士长跟着责任科室走
    assert outcome.to_staff == ""  # 值班表里没有护士长排班 → 人待定，但不阻断
    assert outcome.due_at == AT + timedelta(minutes=15)

    case = chain.case(outcome.escalation_id)
    assert case is not None
    assert case.bag_no == "BT-2026-0701"
    assert case.stage == "适应证判断"
    assert case.dept == "普外科"
    assert case.missed["overdue_seconds"] == 1200
    assert case.missed["deadline_minutes"] == 30
    assert case.config_version
    assert case.status == CASE_OPEN


def test_receiver_is_resolved_from_the_duty_roster(chain, duty) -> None:
    """二级（输血科）与三级（医务科）按值班表解析当班人。"""
    # 先把链升到二级：手工开一条并让它超时
    opened = chain.open(
        bag_no="BT-2026-0702",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    outcomes = chain.sweep(at=AT + timedelta(minutes=16))
    assert [item.action for item in outcomes] == ["escalated"]
    escalated = outcomes[0]
    assert escalated.level == ESCALATION_LEVEL_BLOOD_BANK
    assert escalated.to_dept == "输血科"
    assert escalated.to_staff == "SX-1001"  # 输血科配血岗白班当班人


def test_staff_unresolved_does_not_block_the_escalation(chain) -> None:
    """找不到人**不能变成不找**：升级照样发，只到岗位（人待定）。"""
    outcome = chain.open(
        bag_no="BT-2026-0703",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    record = outcome.record
    assert record.staff_unassigned is True
    assert record.to_role == "护士长"
    assert record.to_dept == "普外科"


# ---------------------------------------------------------------------------
# 超时自动升级一级
# ---------------------------------------------------------------------------


def test_timeout_escalates_to_the_next_level(chain) -> None:
    """**超时未响应自动升下一级**（本任务的主断言之一）。

    护士长 15 分钟没应答 → 升到输血科；每一跳都留痕，不静默跳过。
    """
    opened = chain.open(
        bag_no="BT-2026-0704",
        seq=2,
        stage="配血",
        dept="普外科",
        reason="配血环节超时 40 分钟未回传",
        at=AT,
    )
    # 还没到时限：不升
    assert chain.sweep(at=AT + timedelta(minutes=14)) == []

    outcomes = chain.sweep(at=AT + timedelta(minutes=16))
    assert len(outcomes) == 1
    escalated = outcomes[0]
    assert escalated.action == "escalated"
    assert escalated.level == ESCALATION_LEVEL_BLOOD_BANK
    assert escalated.label == "输血科"
    assert escalated.to_dept == "输血科"
    assert escalated.record is not None
    assert escalated.record.escalated_from == ESCALATION_LEVEL_NURSE_LEAD

    case = chain.case(opened.escalation_id)
    assert case is not None
    # 每一跳都留痕：一级「已发出」+ 一级「超时」+ 二级「已发出」
    assert [record.status for record in case.records] == [
        RECORD_OPEN,
        RECORD_TIMEOUT,
        RECORD_OPEN,
    ]
    timeout_record = case.records[1]
    assert timeout_record.level == ESCALATION_LEVEL_NURSE_LEAD
    assert "未响应" in timeout_record.response
    assert timeout_record.response_seconds == 60  # 超了 1 分钟
    # 升级单还开着（要等人响应），但当前在等的是二级
    assert case.status == CASE_OPEN
    assert case.pending_level == ESCALATION_LEVEL_BLOOD_BANK


def test_each_level_times_out_only_once(chain) -> None:
    """同一级只记一次超时——巡检按分钟跑，不能每次刷一条记录。"""
    chain.open(
        bag_no="BT-2026-0705",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    first = chain.sweep(at=AT + timedelta(minutes=16))
    assert len(first) == 1
    # 再巡检：二级还没到期，什么都不该发生
    assert chain.sweep(at=AT + timedelta(minutes=20)) == []
    case = chain.cases()[0]
    assert len([r for r in case.records if r.status == RECORD_TIMEOUT]) == 1


def test_top_level_turns_to_manual_handling(chain) -> None:
    """已到最高一级仍没人响应 → **转人工处理**，不静默丢弃。"""
    opened = chain.open(
        bag_no="BT-2026-0706",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    chain.sweep(at=AT + timedelta(minutes=16))  # → 二级
    chain.sweep(at=AT + timedelta(minutes=47))  # → 三级
    top = chain.sweep(at=AT + timedelta(minutes=108))  # 三级也超时
    assert len(top) == 1
    assert top[0].action == "top_level"
    assert top[0].level == ESCALATION_LEVEL_MEDICAL_AFFAIRS

    case = chain.case(opened.escalation_id)
    assert case is not None
    assert case.status == CASE_OPEN  # 仍开着，等人来处理
    assert case.at_top_level is True
    # 最高一级超时只记一次
    assert chain.sweep(at=AT + timedelta(minutes=120)) == []


# ---------------------------------------------------------------------------
# 响应闭环
# ---------------------------------------------------------------------------


def test_response_closes_the_escalation_and_records_the_duration(chain) -> None:
    """**响应后关闭**（本任务的主断言之二）。

    接收方确认或处理完成后升级关闭，记响应人、响应时刻与响应时长——
    「多久没人管」这件事从此说得清。
    """
    opened = chain.open(
        bag_no="BT-2026-0707",
        seq=4,
        stage="输血治疗知情同意",
        dept="普外科",
        reason="输血治疗知情同意超时 25 分钟未回传",
        at=AT,
    )
    responded = chain.respond(
        opened.escalation_id,
        responder="NL-2001",
        response="已通知当班医师补签知情同意",
        dept="普外科",
        at=AT + timedelta(minutes=9),
    )
    assert responded.action == "responded"
    record = responded.record
    assert record is not None
    assert record.status == RECORD_RESPONDED
    assert record.responder == "NL-2001"
    assert record.response == "已通知当班医师补签知情同意"
    assert record.response_seconds == 9 * 60

    case = chain.case(opened.escalation_id)
    assert case is not None
    assert case.status == CASE_CLOSED
    assert case.closed_by == "NL-2001"
    assert case.closed_at == AT + timedelta(minutes=9)
    assert case.pending_level == 0


def test_response_must_carry_a_result(chain) -> None:
    """响应必须写明结果——只有「知道了」的响应事后没法复核。"""
    opened = chain.open(
        bag_no="BT-2026-0708",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    with pytest.raises(EscalationError) as excinfo:
        chain.respond(opened.escalation_id, responder="NL-2001", response="   ", at=AT)
    assert excinfo.value.code == "E_ESCALATION_RESPONSE_REQUIRED"
    assert "E_ESCALATION_RESPONSE_REQUIRED" in ESCALATION_ERROR_CODES


def test_closed_escalation_cannot_be_answered_twice(chain) -> None:
    """已关闭的升级不重复响应。"""
    opened = chain.open(
        bag_no="BT-2026-0709",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    chain.respond(
        opened.escalation_id, responder="NL-2001", response="已处理", at=AT
    )
    with pytest.raises(EscalationError) as excinfo:
        chain.respond(
            opened.escalation_id, responder="YW-2001", response="再处理一次", at=AT
        )
    assert excinfo.value.code == "E_ESCALATION_ALREADY_CLOSED"


def test_unknown_escalation_is_rejected(chain) -> None:
    """找不到的升级单不认——不静默新建一条。"""
    with pytest.raises(EscalationError) as excinfo:
        chain.respond("ESC-不存在-01", responder="YW-2001", response="已处理", at=AT)
    assert excinfo.value.code == "E_ESCALATION_NOT_FOUND"
    assert "E_ESCALATION_NOT_FOUND" in ESCALATION_ERROR_CODES


# ---------------------------------------------------------------------------
# 同一漏环不重复开升级
# ---------------------------------------------------------------------------


def test_same_missed_stage_does_not_open_a_second_escalation(chain) -> None:
    """**同一漏环不重复开多条升级记录**（本任务的主断言之三）。

    键是「袋号 + 环节序号」：同一个漏环只开一条单，第二次进来返回原单。
    """
    first = chain.open(
        bag_no="BT-2026-0710",
        seq=5,
        stage="临床输血",
        dept="普外科",
        reason="临床输血超时 35 分钟未回传",
        at=AT,
    )
    second = chain.open(
        bag_no="BT-2026-0710",
        seq=5,
        stage="临床输血",
        dept="普外科",
        reason="（第二次巡检又报了一次）",
        at=AT + timedelta(minutes=1),
    )
    assert first.action == "opened"
    assert second.action == "existing"
    assert second.escalation_id == first.escalation_id
    assert len(chain.cases()) == 1
    case = chain.case(first.escalation_id)
    assert case is not None
    # 只发过一次：一条「已发出」记录，没有第二条
    assert len(case.records) == 1
    assert case.records[0].status == RECORD_OPEN


def test_different_stage_opens_another_escalation(chain) -> None:
    """不同环节是不同漏环——各自开单，不互相挤掉。"""
    chain.open(
        bag_no="BT-2026-0711",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    chain.open(
        bag_no="BT-2026-0711",
        seq=2,
        stage="配血",
        dept="普外科",
        reason="配血超时",
        at=AT,
    )
    assert len(chain.cases()) == 2
    assert {case.seq for case in chain.cases()} == {1, 2}


# ---------------------------------------------------------------------------
# 记录不可改写
# ---------------------------------------------------------------------------


def test_escalation_records_are_immutable(chain) -> None:
    """升级记录是审计凭据：改字段当场报错。"""
    opened = chain.open(
        bag_no="BT-2026-0712",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    record = opened.record
    assert record is not None
    with pytest.raises(dataclasses.FrozenInstanceError):
        record.response = "改成已处理"  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        record.status = RECORD_RESPONDED  # type: ignore[misc]


def test_ledger_exposes_no_update_or_delete_api(chain) -> None:
    """台账只提供追加口：没有改写、没有删除。"""
    forbidden = {"update", "delete", "remove", "rewrite", "patch"}
    assert forbidden.isdisjoint({name for name in dir(chain) if not name.startswith("_")})
    assert "E_ESCALATION_RECORD_IMMUTABLE" in ESCALATION_ERROR_CODES


# ---------------------------------------------------------------------------
# 接线层：漏环判出即开升级
# ---------------------------------------------------------------------------


def test_missed_stage_opens_an_escalation_through_the_wiring(wiring) -> None:
    """漏环判出来 → **当场开升级**，请求里带漏环详情。

    告警发出去没人管不是结束，是要往上找——这条线接在主链上，不是另开一套。
    """
    chain = make_chain()
    machine = wiring.machine
    machine.start(chain, at=START)
    wiring.track(chain)

    verdict = wiring.judge_missed_stages(chain, at=START + timedelta(minutes=45))
    assert verdict.emitted, "这一环到期未回传，应当判出漏环"

    escalation = wiring.escalation
    assert escalation is not None
    cases = escalation.cases()
    assert len(cases) == 1
    case = cases[0]
    assert case.bag_no == chain.bag_no
    assert case.stage == "用血申请"
    assert case.dept == "普外科"
    assert case.missed["overdue_seconds"] > 0
    assert case.missed["deadline_minutes"] > 0
    assert case.missed["config_version"]
    # 升级状态落在链上，落库后总览与导出物都看得见
    state = chain.fields.get("escalation")
    assert state is not None
    assert state["escalation_id"] == case.escalation_id
    assert state["level"] == ESCALATION_LEVEL_NURSE_LEAD


def test_missed_stage_escalation_is_not_opened_twice(wiring) -> None:
    """同一环节只判一次 → 只开一条升级单，不重复刷。"""
    chain = make_chain()
    wiring.machine.start(chain, at=START)
    wiring.track(chain)

    wiring.judge_missed_stages(chain, at=START + timedelta(minutes=45))
    wiring.judge_missed_stages(chain, at=START + timedelta(minutes=50))
    assert wiring.escalation is not None
    assert len(wiring.escalation.cases()) == 1


def test_fallback_escalation_and_missed_escalation_share_one_case(wiring) -> None:
    """兜底升级与漏环升级**收敛到同一条**（键是袋号 + 环节序号）。"""
    chain = make_chain()
    wiring.machine.start(chain, at=START)
    wiring.track(chain)

    # 兜底路由：把在册通道都置为不可达 → 阶梯走完无人认领 → 触发升级
    registry = wiring.registry
    for channel_id in ("CH-LC-01", "CH-LC-02", "CH-BS-01", "CH-PB-01"):
        registry.probe(channel_id, False, AT, "通道不可达")
    wiring.judge_missed_stages(chain, at=START + timedelta(minutes=45))

    assert wiring.escalation is not None
    cases = wiring.escalation.cases()
    assert len(cases) == 1
    assert cases[0].bag_no == chain.bag_no


# ---------------------------------------------------------------------------
# 事件与受理台接口
# ---------------------------------------------------------------------------


def test_escalation_event_kind_is_registered() -> None:
    """升级事件类型在册（前端按类型订阅）。"""
    assert KIND_ESCALATION in STREAM_EVENT_KINDS
    assert KIND_ESCALATION == "sentinel.escalation"


def test_escalation_ledger_view_lists_open_and_closed(chain) -> None:
    """台账总览：在开与已关分别计数，导出一眼能看清。"""
    opened = chain.open(
        bag_no="BT-2026-0713",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    chain.open(
        bag_no="BT-2026-0714",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    chain.respond(opened.escalation_id, responder="NL-2001", response="已处理", at=AT)
    ledger = chain.to_dict()
    assert ledger["total"] == 2
    assert ledger["open"] == 1
    assert ledger["closed"] == 1
    assert ledger["config_version"]
    assert len(ledger["cases"]) == 2


# ---------------------------------------------------------------------------
# 受理台接口：升级台账 + 响应提交
# ---------------------------------------------------------------------------


@pytest.fixture()
def serve_ctx(tmp_path, monkeypatch):
    """受理台测试实例：独立库文件 + 全套凭据。"""
    from fastapi.testclient import TestClient

    from blood_audit.config import CREDENTIAL_SPECS, load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore

    for key in (spec.env_key for spec in CREDENTIAL_SPECS):
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'escalation.db'}")
    app = build_app(settings, store=store, machine=ChainMachine(load_stage_config()))
    with TestClient(app) as test_client:
        yield test_client, store


def test_escalation_endpoint_lists_the_ledger(serve_ctx) -> None:
    """升级台账接口：给的是「哪袋血、哪一环、升到第几级、等谁、多久没响应」。"""
    client, _ = serve_ctx
    payload = client.get("/api/escalations")
    assert payload.status_code == 200
    body = payload.json()
    assert body["total"] == 0
    assert body["cases"] == []
    assert body["config_version"]


def test_escalation_response_closes_the_case_through_the_api(serve_ctx) -> None:
    """响应提交 → 升级关闭，响应人与响应结果都记上。"""
    client, _ = serve_ctx
    escalation = client.app.state.escalation
    opened = escalation.open(
        bag_no="BT-2026-0715",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    response = client.post(
        f"/api/escalations/{opened.escalation_id}/respond",
        json={
            "responder": "NL-2001",
            "response": "已通知当班医师补录",
            "dept": "普外科",
        },
    )
    assert response.status_code == 200
    assert response.json()["action"] == "responded"
    listed = client.get("/api/escalations").json()
    assert listed["closed"] == 1
    assert listed["open"] == 0


def test_escalation_response_without_a_result_is_refused(serve_ctx) -> None:
    """响应必须写结果——空正文接口直接拒收（422）。"""
    client, _ = serve_ctx
    escalation = client.app.state.escalation
    opened = escalation.open(
        bag_no="BT-2026-0716",
        seq=1,
        stage="用血申请",
        dept="普外科",
        reason="用血申请超时",
        at=AT,
    )
    response = client.post(
        f"/api/escalations/{opened.escalation_id}/respond",
        json={"responder": "NL-2001", "response": ""},
    )
    assert response.status_code == 422


def test_escalation_response_for_an_unknown_case_is_refused(serve_ctx) -> None:
    """找不到的升级单 → 404 与固定码（不静默新建一条）。"""
    client, _ = serve_ctx
    response = client.post(
        "/api/escalations/ESC-不存在-01/respond",
        json={"responder": "YW-2001", "response": "已处理"},
    )
    assert response.status_code == 404
    assert response.json()["code"] == "E_ESCALATION_NOT_FOUND"
