"""M3 值班表与跨班交接：责任方是「这个班次上的那个人」。

上一层的注册表把身份登记清楚了，但默认「这个人一直都在」。现实里责任方跟
班次走：白班的医师和夜班的医师不是同一个人，医务科夜里根本没人值班。

本文件断言五件事：

* **值班表是版本化配置**（``duty.yaml``）：版本、班次、时段、当班人与备份人
  齐全；配置写错当场报错，**不静默按默认值继续跑**。
* **按当前时间解析在岗责任方**：同一科室同一岗位，17:20 是白班的人，
  17:35 就换成夜班的人。
* **跨窗交接**：班次边界前后各留 15 分钟交接窗。边界前离班的人把在途袋次
  按环节列成**交接清单**（袋号、环节、待办、接收人工号），边界后棒切到下一班，
  责任方换成接班的人，两件事都写进事件链，**事件链只增不改**。
* **无人值班不停摆、也不乱派**：此刻没有当班人，该环节**停在原地并标红**，
  并标记进入兜底路由（任务 24）——**不自动派给旁岗**。
* **值班表版本记进事件链**：事后能复核「当时是按哪一版排班把棒交出去的」。
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from blood_audit.models import BagChain, StageNode, StageState
from blood_audit.routing.dispatch import (
    EVENT_NO_ON_DUTY,
    ROUTE_ERROR_CODES,
    STATUS_DISPATCHED,
    STATUS_STAYED,
    Dispatcher,
    load_route_table,
)
from blood_audit.routing.duty import (
    DUTY_ERROR_CODES,
    EVENT_DUTY_HANDOVER,
    EVENT_DUTY_HANDOVER_PREPARE,
    PHASE_HANDOVER_DONE,
    PHASE_HANDOVER_PENDING,
    PHASE_NO_ON_DUTY,
    PHASE_ON_DUTY,
    DutyError,
    DutyTable,
    apply_handover,
    load_duty_table,
    plan_handover,
)
from blood_audit.routing.registry import (
    ChannelRole,
    ResponsibleChannel,
    ResponsibilityRegistry,
)

ROUTING_DIR = Path(__file__).parent.parent / "src" / "blood_audit" / "routing"
DUTY_TABLE = ROUTING_DIR / "duty.yaml"
ROUTE_TABLE = ROUTING_DIR / "route_table.yaml"

# 普外科白班 08:00–17:30，夜班 17:30–08:00；医务科常白班 08:30–17:00
DAY = datetime(2026, 12, 3)
AT_0930 = DAY.replace(hour=9, minute=30)
AT_1720 = DAY.replace(hour=17, minute=20)  # 边界前 10 分钟：交班准备中
AT_1735 = DAY.replace(hour=17, minute=35)  # 边界后 5 分钟：棒已切到夜班
AT_2200 = DAY.replace(hour=22, minute=0)  # 医务科此刻无人值班


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------


@pytest.fixture()
def duty():
    return load_duty_table(DUTY_TABLE)


@pytest.fixture()
def routes():
    return load_route_table(ROUTE_TABLE)


def make_registry() -> ResponsibilityRegistry:
    """普外科临床医师白班 + 夜班两条通道，床旁两条，输血科两条，医务科一条。"""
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
                channel_id="CH-BS-02",
                role=ChannelRole.BEDSIDE,
                staff_id="HL-4101",
                dept="普外科",
                shift="夜班",
            ),
            ResponsibleChannel(
                channel_id="CH-PB-01",
                role=ChannelRole.BLOOD_BANK,
                staff_id="SX-1001",
                dept="输血科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-YW-01",
                role=ChannelRole.MEDICAL_AFFAIRS,
                staff_id="YW-2001",
                dept="医务科",
                shift="常白班",
            ),
        ]
    )


def make_chain(bag_no: str = "BT-2026-0401", dept: str = "普外科") -> BagChain:
    """一条走到「临床输血」这一环、在等床旁回传的袋链。"""
    chain = BagChain(bag_no=bag_no)
    chain.fields["request_no"] = "REQ-2026-0401"
    chain.fields["requesting_dept"] = dept
    chain.fields["priority"] = "常规"
    chain.add_stage(
        StageNode(
            seq=6,
            stage="临床输血",
            state=StageState.TRANSFUSED,
            responsible=None,
            started_at=AT_0930,
        )
    )
    return chain


# ---------------------------------------------------------------------------
# 值班表：版本化配置
# ---------------------------------------------------------------------------


def test_duty_table_is_versioned_and_covers_four_roles(duty):
    assert duty.version == "duty-2026.12.03-1"
    assert duty.handover_window_minutes == 15
    roles = {role for _dept, role in duty.groups()}
    assert roles == {"配血岗", "临床医师", "床旁护理", "医务科"}
    # 每个班次都写清了当班人与备份人
    for shift in duty.shifts:
        assert shift.staff_id
        assert shift.backup_staff_id
        assert shift.channel_id
        assert shift.start != shift.end


def test_duty_table_rejects_invalid_config(tmp_path):
    no_version = tmp_path / "no_version.yaml"
    no_version.write_text("shifts:\n  - {dept: 普外科}\n", encoding="utf-8")
    with pytest.raises(DutyError) as excinfo:
        load_duty_table(no_version)
    assert excinfo.value.code == "E_DUTY_CONFIG_INVALID"
    assert "version" in excinfo.value.field_path

    bad_time = tmp_path / "bad_time.yaml"
    bad_time.write_text(
        "version: v1\nshifts:\n"
        "  - {dept: 普外科, role: 临床医师, shift: 白班, start: '8点', end: '17:30', staff_id: LC-1}\n",
        encoding="utf-8",
    )
    with pytest.raises(DutyError) as excinfo:
        load_duty_table(bad_time)
    assert excinfo.value.code == "E_DUTY_CONFIG_INVALID"

    bad_role = tmp_path / "bad_role.yaml"
    bad_role.write_text(
        "version: v1\nshifts:\n"
        "  - {dept: 普外科, role: 药剂科, shift: 白班, start: '08:00', end: '17:30', staff_id: LC-1}\n",
        encoding="utf-8",
    )
    with pytest.raises(DutyError) as excinfo:
        load_duty_table(bad_role)
    assert "不认识" in str(excinfo.value)

    dup_channel = tmp_path / "dup_channel.yaml"
    dup_channel.write_text(
        "version: v1\nshifts:\n"
        "  - {dept: 普外科, role: 临床医师, shift: 白班, start: '08:00', end: '17:30', staff_id: LC-1, channel_id: CH-1}\n"
        "  - {dept: 普外科, role: 临床医师, shift: 夜班, start: '17:30', end: '08:00', staff_id: LC-2, channel_id: CH-1}\n",
        encoding="utf-8",
    )
    with pytest.raises(DutyError) as excinfo:
        load_duty_table(dup_channel)
    assert "通道身份重复" in str(excinfo.value)


# ---------------------------------------------------------------------------
# 按当前时间解析在岗责任方
# ---------------------------------------------------------------------------


def test_resolve_picks_the_shift_on_duty_at_that_moment(duty):
    day = duty.resolve("普外科", "床旁护理", AT_0930)
    assert day.phase == PHASE_ON_DUTY
    assert day.staff_id == "HL-4001"
    assert day.shift == "白班"

    night = duty.resolve("普外科", "床旁护理", AT_2200)
    assert night.phase == PHASE_ON_DUTY
    assert night.staff_id == "HL-4101"
    assert night.shift == "夜班"


def test_shift_boundary_switches_the_responsible_party(duty):
    """班次边界：17:30 之前是白班，之后是夜班——同一时刻解析出不同的人。"""
    before = duty.resolve("普外科", "临床医师", AT_1720)
    assert before.staff_id == "LC-3001"
    assert before.shift == "白班"

    after = duty.resolve("普外科", "临床医师", AT_1735)
    assert after.staff_id == "LC-3101"
    assert after.shift == "夜班"
    # 边界时刻就是 17:30
    assert after.boundary_at == DAY.replace(hour=17, minute=30)


def test_dispatch_hands_the_baton_to_the_night_shift(duty, routes):
    """派发层接上值班表：同一环节，17:20 派给白班，17:35 派给夜班。"""
    registry = make_registry()
    dispatcher = Dispatcher(registry, routes, duty_resolver=duty.resolver())

    day_chain = make_chain("BT-2026-0402")
    day_outcome = dispatcher.dispatch(day_chain, 6, at=AT_1720)
    assert day_outcome.status == STATUS_DISPATCHED
    assert day_outcome.decision.staff_id == "HL-4001"

    night_chain = make_chain("BT-2026-0403")
    night_outcome = dispatcher.dispatch(night_chain, 6, at=AT_1735)
    assert night_outcome.status == STATUS_DISPATCHED
    assert night_outcome.decision.staff_id == "HL-4101"


# ---------------------------------------------------------------------------
# 跨窗交接：交接清单 + 责任方切班
# ---------------------------------------------------------------------------


def test_handover_list_names_bag_stage_todo_and_receiver(duty, routes):
    """边界前 15 分钟：离班的人把在途袋次列成交接清单交给下一班。"""
    chain = make_chain("BT-2026-0405")
    records = plan_handover([chain], duty, routes, at=AT_1720)

    assert len(records) == 1
    record = records[0]
    assert record.phase == PHASE_HANDOVER_PENDING
    assert record.dept == "普外科"
    assert record.role == "床旁护理"
    assert record.from_staff_id == "HL-4001"
    assert record.to_staff_id == "HL-4101"
    assert record.from_shift == "白班"
    assert record.to_shift == "夜班"
    assert record.duty_version == duty.version

    assert len(record.items) == 1
    item = record.items[0]
    assert item.bag_no == "BT-2026-0405"
    assert item.seq == 6
    assert item.stage == "临床输血"
    assert item.to_staff_id == "HL-4101"
    assert item.todo  # 待办是人能直接念出来的一句话
    assert "回传" in item.todo


def test_handover_switches_responsible_and_leaves_a_trace(duty, routes):
    """边界后 15 分钟：棒切到下一班，责任方换成接班的人，事件链留痕。"""
    chain = make_chain("BT-2026-0406")
    records = plan_handover([chain], duty, routes, at=AT_1735)
    assert len(records) == 1
    record = records[0]
    assert record.phase == PHASE_HANDOVER_DONE
    assert record.to_staff_id == "HL-4101"

    applied = apply_handover(records, [chain], at=AT_1735)
    assert applied[0]["bags"] == ["BT-2026-0406"]
    assert applied[0]["items"] == 1

    # 责任方切到夜班的人
    node = chain.stages[-1]
    assert node.responsible is not None
    assert node.responsible.staff_id == "HL-4101"
    assert node.responsible.shift == "夜班"

    # 事件链留痕：交出方、接班方、值班表版本都在
    handovers = [e for e in chain.events if e.kind == EVENT_DUTY_HANDOVER]
    assert len(handovers) == 1
    detail = handovers[0].detail
    assert detail["from_staff_id"] == "HL-4001"
    assert detail["to_staff_id"] == "HL-4101"
    assert detail["duty_version"] == duty.version
    assert handovers[0].subject == "HL-4001"


def test_handover_prepare_is_recorded_before_the_boundary(duty, routes):
    """边界前：交班准备也留一条事件，交接清单不是凭空出现的。"""
    chain = make_chain("BT-2026-0407")
    records = plan_handover([chain], duty, routes, at=AT_1720)
    apply_handover(records, [chain], at=AT_1720)
    prepared = [e for e in chain.events if e.kind == EVENT_DUTY_HANDOVER_PREPARE]
    assert len(prepared) == 1
    assert prepared[0].detail["to_staff_id"] == "HL-4101"
    # 准备阶段责任方仍是本班的人
    assert chain.stages[-1].responsible is None


def test_handover_event_chain_only_grows(duty, routes):
    """事件链只增不改：原有事件逐字段不变。"""
    chain = make_chain("BT-2026-0408")
    chain.events.append(_seed_event(chain))
    before = [event.to_dict() for event in chain.events]
    records = plan_handover([chain], duty, routes, at=AT_1735)
    apply_handover(records, [chain], at=AT_1735)
    after = [event.to_dict() for event in chain.events]
    assert after[: len(before)] == before
    assert len(after) == len(before) + 1
    assert [event["seq"] for event in after] == list(range(1, len(after) + 1))


def _seed_event(chain: BagChain):
    from blood_audit.models import EventRecord

    return EventRecord(
        seq=1,
        kind="chain.accepted",
        bag_no=chain.bag_no,
        at=AT_0930,
        subject="SX-1001",
    )


def test_handover_skips_closed_chains(duty, routes):
    """已闭环的链没有待办，不进交接清单。"""
    chain = make_chain("BT-2026-0409")
    chain.stages[-1].state = StageState.CLOSED
    records = plan_handover([chain], duty, routes, at=AT_1720)
    assert records == []


# ---------------------------------------------------------------------------
# 无人值班：停在原地标红，交给兜底路由
# ---------------------------------------------------------------------------


def test_no_one_on_duty_stays_red_and_needs_fallback(duty, routes):
    """医务科夜里无人值班：该环节停在原地标红，并标记进入兜底路由。"""
    registry = make_registry()
    dispatcher = Dispatcher(registry, routes, duty_resolver=duty.resolver())
    chain = make_chain("BT-2026-0410")
    outcome = dispatcher.dispatch(chain, 9, at=AT_2200)

    assert outcome.status == STATUS_STAYED
    assert outcome.alert_level == "red"
    assert outcome.reason_code == "E_ROUTE_NO_ON_DUTY"
    assert outcome.decision is None
    # 停在原地，标红，等下一班或兜底路由接手
    assert outcome.fallback_required is True
    assert "没有当班人" in outcome.fallback_reason
    # 不自动派给旁岗
    assert all(attempt.staff_id == "" for attempt in outcome.attempts)
    assert [e.kind for e in chain.events] == [EVENT_NO_ON_DUTY]


def test_no_on_duty_tells_when_the_next_shift_starts(duty):
    """没人值班时要说清楚「等多久有人」——现场要知道这条链要等多久。"""
    resolution = duty.resolve("医务科", "医务科", AT_2200)
    assert resolution.phase == PHASE_NO_ON_DUTY
    assert resolution.staff_id == ""
    assert resolution.has_roster is True
    assert resolution.incoming_shift == "常白班"
    assert resolution.incoming_staff_id == "YW-2001"
    assert resolution.boundary_at == (DAY + timedelta(days=1)).replace(hour=8, minute=30)


def test_department_without_roster_reports_no_on_duty(duty):
    """压根没排班的科室：明确报「无人在岗」，不猜。"""
    resolution = duty.resolve("骨科", "临床医师", AT_0930)
    assert resolution.phase == PHASE_NO_ON_DUTY
    assert resolution.has_roster is False
    assert resolution.staff_id == ""


# ---------------------------------------------------------------------------
# 注册表刷新：值班表是排班，不是故障
# ---------------------------------------------------------------------------


def test_refresh_registry_sets_on_duty_person_online(duty):
    registry = make_registry()
    results = duty.refresh_registry(registry, AT_1735)

    assert registry.get("CH-LC-02").staff_id == "LC-3101"
    assert registry.get("CH-LC-02").online is True
    # 白班那条刷新后离线（它已经下班）
    assert registry.get("CH-LC-01").online is False
    assert registry.get("CH-LC-01").staff_id == "LC-3001"
    # 哨兵状态不受排班刷新影响
    registry.mark_unreachable("CH-LC-02", AT_1735, reason="通道挂了")
    duty.refresh_registry(registry, AT_1735)
    assert registry.get("CH-LC-02").sentinel is True


def test_refresh_registry_reports_every_group(duty):
    registry = make_registry()
    results = duty.refresh_registry(registry, AT_2200)
    by_key = {(item["dept"], item["role"]): item for item in results}
    # 普外科临床医师夜里有人（夜班）
    assert by_key[("普外科", "临床医师")]["staff_id"] == "LC-3101"
    # 医务科夜里没人
    assert by_key[("医务科", "医务科")]["status"] == PHASE_NO_ON_DUTY
    assert by_key[("医务科", "医务科")]["next_staff_id"] == "YW-2001"


# ---------------------------------------------------------------------------
# 错误码表
# ---------------------------------------------------------------------------


def test_duty_error_codes_are_registered():
    for code in ("E_DUTY_CONFIG_INVALID", "E_DUTY_NO_ON_DUTY", "E_DUTY_NO_HANDOFF_TARGET"):
        assert code in DUTY_ERROR_CODES
        assert DUTY_ERROR_CODES[code]["含义"]
        assert DUTY_ERROR_CODES[code]["处置"]
    assert "E_ROUTE_NO_ON_DUTY" in ROUTE_ERROR_CODES


# ---------------------------------------------------------------------------
# 运维通道：一条命令查当班人并列出交接清单
# ---------------------------------------------------------------------------


def test_cli_duty_roster_lists_roster_and_handover(tmp_path, capsys):
    from blood_audit.cli import main

    fixture = (
        Path(__file__).parent / "fixtures" / "bedside_delivery_dirty.csv"
    )
    code = main(
        [
            "duty-roster",
            "--at",
            "2026-12-03 17:20",
            "--input",
            str(fixture),
            "--out-dir",
            str(tmp_path),
        ]
    )
    assert code == 0
    printed = capsys.readouterr().out
    assert "duty-2026.12.03-1" in printed
    assert "跨班交接清单" in printed

    payload = json.loads((tmp_path / "duty-roster.json").read_text(encoding="utf-8"))
    assert payload["duty_version"] == "duty-2026.12.03-1"
    assert payload["handover_window_minutes"] == 15
    # 每个科室岗位一行，交接清单里的每一袋都写明接班人
    assert payload["roster"]
    assert payload["handover_items"]
    for item in payload["handover_items"]:
        assert item["bag_no"]
        assert item["stage"]
        assert item["todo"]
        assert item["to_staff_id"]
    # 科室没排班记录的袋次被单独列出（停在原地标红，等兜底路由）
    assert payload["no_roster_bags"]
    for item in payload["no_roster_bags"]:
        assert item["code"] == "E_DUTY_NO_ON_DUTY"


def test_cli_duty_roster_rejects_bad_time(tmp_path, capsys):
    from blood_audit.cli import main

    code = main(["duty-roster", "--at", "2026/12/03 17:20", "--out-dir", str(tmp_path)])
    assert code == 2
    assert "时刻写法非法" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# 常驻受理台按值班表换人
# ---------------------------------------------------------------------------


def test_resident_service_dispatches_to_the_shift_on_duty(tmp_path, monkeypatch):
    """受理台接上值班表后，棒交给**此刻当班的人**。

    值班表写成「整天一个班」，这样无论测试在几点跑，当班人都是确定的——
    测试不依赖墙上时钟。
    """
    from starlette.testclient import TestClient

    from blood_audit.config import load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream.store import StreamStore

    duty_file = tmp_path / "duty.yaml"
    duty_file.write_text(
        "version: 'duty-test-1'\n"
        "handover_window_minutes: 15\n"
        "shifts:\n"
        "  - {dept: 普外科, role: 临床医师, shift: 常班, start: '00:00', end: '23:59',"
        " staff_id: TEST-ON-DUTY, backup_staff_id: TEST-BAK, channel_id: CH-LC-01}\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("BLOOD_DUTY_TABLE", str(duty_file))
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'duty.db'}")
    app = build_app(settings, store=store)

    with TestClient(app) as client:
        response = client.post(
            "/api/requests",
            json={
                "bag_no": "BT-2026-0910",
                "request_no": "REQ-2026-0910",
                "requesting_dept": "普外科",
                "abo": "O",
                "rhd": "Positive",
                "volume_ml": 400,
                "subject": "SUB-1",
            },
        )
    assert response.status_code == 201
    receipt = response.json()
    assert receipt["responsible"] == "普外科·TEST-ON-DUTY"
    assert receipt["dispatch"]["decision"]["staff_id"] == "TEST-ON-DUTY"
    assert receipt["dispatch"]["decision"]["shift"] == "常班"
