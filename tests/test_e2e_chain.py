"""M10 端到端回归：受理 → 九环节 → 回写 EMR → 导出《临床用血审核记录》。

各模块的单测都绿，**不等于合起来成立**。受理层归出来的袋链、状态机推的
环节、派发器认领的责任方、写回客户端真发出去的报文、导出器排出来的底稿，
这五段必须是**同一条链**——这一套用例把它们串成一条跑一遍，任何一段对不上
都在这里炸出来，而不是等到月底出底稿时才发现。

四组断言：

1. **完整链** —— 一份真实形态的床旁投递表走完九环节；写回 EMR 成功才准进
   已闭环；链上每一环都有责任方与时间戳；底稿的九行环节明细与链状态**逐条
   一致**。
2. **异常链** —— 一条含跳环、重复回传与超时的链走完：跳环被拒并留痕、缺确认
   点停在待确认且后续环节不放行、重复回传只登记一次、超时判漏环并开出升级
   单与院内消息告警。
3. **幂等回归** —— 同一份投递表投递两次，链数与事件数都不变。
4. **一条命令跑完** —— ``scripts/run_e2e.sh`` 输出通过数、失败数与耗时，
   供第 48 条截图前确认全绿。

真实形态的投递表在 ``tests/fixtures/e2e_delivery.csv``：三行表头（标题行 +
分组行 + 字段行）、观察项挂在续行上、袋号带产品编码与科室，两袋次——
一袋资料齐全，一袋缺知情同意签署人。
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

import openpyxl
import pytest
from outbound_stub import StubServer, recorded_requests, reset_requests

from blood_audit.audit.chain_store import AuditChainStore, records_from_events
from blood_audit.audit.export import (
    DETAIL_SHEET_TITLE,
    MAIN_SHEET_TITLE,
    export_audit_records,
)
from blood_audit.chain.machine import (
    ChainMachine,
    ChainTransitionError,
    load_stage_config,
)
from blood_audit.ingest import build_chains
from blood_audit.ingest.bedside_chain import (
    advance_bedside_chain,
    build_stage_events,
)
from blood_audit.ingest.inbox_watcher import (
    DeliveryBatchLedger,
    DeliveryInboxWatcher,
)
from blood_audit.outbound import Deliverer, HttpOutboundTransport
from blood_audit.routing import Dispatcher, default_registry, load_route_table
from blood_audit.sentinel.escalation import EscalationChain
from blood_audit.sentinel.notify import Notifier
from blood_audit.stream.store import StreamStore
from blood_audit.wiring import ChainWiring

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DELIVERY = PROJECT_ROOT / "tests" / "fixtures" / "e2e_delivery.csv"

#: 资料齐全的那一袋：走完九环节应当进已闭环。
HAPPY_BAG = "BT-2026-0601"
#: 缺知情同意签署人的那一袋：链停在待确认，后续环节不放行。
BLOCKED_BAG = "BT-2026-0602"

#: 每一环在**原始记录**里的时刻（底稿上写的就是这些业务时刻）。
_BUSINESS_FIELD = {
    1: "request_at",
    2: "consent_signed_at",
    3: "indication_approved_at",
    5: "issued_at",
    6: "procedure_started_at",
    8: "post_management_at",
}


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------


def _as_dt(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        return datetime.strptime(value.strip(), "%Y-%m-%d %H:%M")
    return None


def _chains() -> list:
    chains, _table = build_chains(DELIVERY)
    return chains


def _chain(bag_no: str):
    for chain in _chains():
        if chain.bag_no == bag_no:
            return chain
    raise AssertionError(f"投递表里没有 {bag_no}")


def _moment(chain, seq: int) -> datetime:
    """这一环在原始记录里的时刻。

    底稿上写的是**业务时刻**（知情同意哪天签的、血哪天发的），不是受理台
    收单的时刻；端到端里推进各环用的时刻必须与之一致，否则导出的环节明细
    与原始记录对不上——那正是审核人复核时要盯的第一件事。
    """
    field = _BUSINESS_FIELD.get(seq)
    if field:
        value = _as_dt(chain.get(field))
        if value is not None:
            return value
    if seq == 4:  # 配血没有独立时间栏，取发血前 5 分钟
        issued = _as_dt(chain.get("issued_at"))
        assert issued is not None
        return issued - timedelta(minutes=5)
    if seq == 7:  # 输中观察取观察条目的最晚时刻
        times = [item.observed_at for item in chain.observations if item.observed_at]
        assert times
        return max(times)
    if seq == 9:  # 临床用血审核在输后管理之后归档
        managed = _as_dt(chain.get("post_management_at"))
        assert managed is not None
        return managed + timedelta(minutes=30)
    raise AssertionError(f"第 {seq} 环没有业务时刻")


def _business_span(chain, seq: int) -> tuple[datetime, datetime]:
    """这一环在原始记录里的**起止**（底稿上写的就是这两个业务时刻）。

    * 临床输血有起止两栏（输血开始 / 输血结束）；
    * 输中观察没有单一时间栏，取观察条目的最早与最晚；
    * 其余环节是点事件，起止同一刻。
    """
    if seq == 6:
        started = _as_dt(chain.get("procedure_started_at"))
        ended = _as_dt(chain.get("procedure_ended_at"))
        assert started is not None and ended is not None
        return started, ended
    if seq == 7:
        times = [item.observed_at for item in chain.observations if item.observed_at]
        assert times
        return min(times), max(times)
    moment = _moment(chain, seq)
    return moment, moment


def _walk(wiring: ChainWiring, chain, *, subject: str = "床旁投递") -> list:
    """按业务时刻把链一路推到第九环。"""
    reports = []
    for seq in range(1, 10):
        report = wiring.advance(
            chain, seq, at=_moment(chain, seq), subject=subject
        )
        reports.append(report)
        if report.status != "advanced":
            break
    return reports


@pytest.fixture(scope="module")
def stub():
    """出站替身：EMR 写回与院内消息告警都真发 HTTP 过去。"""
    with StubServer() as server:
        yield server


def _make_wiring(stub, db_path: Path, *, emr_path: str = "") -> ChainWiring:
    """接起一条完整的接线层：状态机 + 派发器 + 出站 + 落库 + 升级 + 告警。

    ``emr_path`` 用来把写回打到替身服务器的失败通道上（``/client-reject``
    是 4xx 字段校验失败），用来验「写回没成功就不许闭环」。
    """
    registry = default_registry()
    store = StreamStore(url=f"sqlite:///{db_path}")
    deliverer = Deliverer(HttpOutboundTransport())
    return ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=deliverer,
        store=store,
        audit_store=AuditChainStore(engine=store.engine),
        emr_base_url=f"{stub.base_url}{emr_path}",
        emr_token="e2e-token",
        sentinel_threshold=3,
        escalation=EscalationChain(),
        notifier=Notifier(
            deliverer,
            f"{stub.base_url}/webhook/alert",
            window_seconds=60,
            failure_threshold=3,
        ),
    )


@pytest.fixture()
def wiring(stub, tmp_path):
    """接线层：状态机 + 派发器 + 出站 + 落库 + 升级链 + 告警出站全接上。"""
    reset_requests()
    chain_wiring = _make_wiring(stub, tmp_path / "e2e.db")
    yield chain_wiring
    chain_wiring.store.close()


# ---------------------------------------------------------------------------
# 1 · 完整链：真实投递表 → 九环节 → 回写 EMR → 已闭环
# ---------------------------------------------------------------------------


def test_真实投递表走完九环节且写回成功才闭环(wiring: ChainWiring) -> None:
    chain = _chain(HAPPY_BAG)
    reports = _walk(wiring, chain)

    assert [report.status for report in reports] == ["advanced"] * 9
    assert [report.seq for report in reports] == list(range(1, 10))

    # 九个环节节点都在，且**每一环都有责任方与时间戳**
    assert [node.seq for node in chain.stages] == list(range(1, 10))
    for node in chain.stages:
        assert node.responsible is not None, f"第 {node.seq} 环没有责任方"
        assert node.responsible.staff_id, f"第 {node.seq} 环的责任方没有工号"
        assert node.responsible.dept, f"第 {node.seq} 环的责任方没有科室"
        assert node.started_at is not None and node.ended_at is not None
        assert node.started_at == node.ended_at

    # 责任方按环节配置落到不同的岗位与科室：临床 / 输血科 / 医务科
    by_seq = {node.seq: node for node in chain.stages}
    assert by_seq[1].responsible.dept == "普外科"  # 申请科室
    assert by_seq[4].responsible.dept == "输血科"  # 配血岗固定在输血科
    assert by_seq[6].responsible.dept == "普外科"  # 床旁护理跟着申请科室
    assert by_seq[9].responsible.dept == "医务科"  # 审核归档在医务科

    # **写回成功才闭环**：写回报文真发到 EMR（真 socket 真 HTTP）
    posts = [item for item in recorded_requests() if "transfusion/records" in item["path"]]
    assert len(posts) == 1, "输后管理记录应当只写回一次"
    payload = json.loads(posts[0]["body"])
    assert payload["bag_no"] == HAPPY_BAG
    assert payload["writeback_type"] == "输后管理"
    assert payload["record_kind"] == "transfusion_post_management"
    # 写回报文里带九环节时间线（第八环为止），不含患者标识
    assert [item["seq"] for item in payload["stages"]] == list(range(1, 9))
    assert "patient_ref" not in payload
    assert len(payload["observations"]) == 3

    # 写回成功 → 链才准进已闭环
    assert chain.state.value == "已闭环"
    written = wiring.writebacks.latest(HAPPY_BAG)
    assert written is not None and written.written
    assert written.writeback_type == "输后管理"


def test_回写失败时链不进已闭环(stub, tmp_path: Path) -> None:
    """闭环口径的反面：写回没成功，链停在输后管理，标「待回写」。"""
    reset_requests()
    # 写回打到替身服务器的 4xx 通道：对端拒收（字段校验失败）
    failing = _make_wiring(stub, tmp_path / "fail.db", emr_path="/client-reject")
    chain = _chain(HAPPY_BAG)
    for seq in range(1, 9):
        report = failing.advance(
            chain, seq, at=_moment(chain, seq), subject="床旁投递"
        )
        assert report.status == "advanced", f"第 {seq} 环没推进：{report.reason}"

    # 第 8 环触发的写回被对端拒收 → 链停在输后管理，不进已闭环
    assert chain.state.value == "输后管理"
    written = failing.writebacks.latest(HAPPY_BAG)
    assert written is not None and not written.written

    report = failing.advance(chain, 9, at=_moment(chain, 9), subject="床旁投递")
    assert report.status == "blocked"
    assert report.code == "E_WRITEBACK_PENDING"
    assert chain.state.value != "已闭环"

    failing.store.close()


# ---------------------------------------------------------------------------
# 2 · 导出审核记录：与链状态逐条一致
# ---------------------------------------------------------------------------


def _sheet_rows(path: Path, title: str) -> list[dict]:
    workbook = openpyxl.load_workbook(path)
    assert title in workbook.sheetnames, f"导出物里没有「{title}」这张表"
    worksheet = workbook[title]
    headers = [cell.value for cell in worksheet[1]]
    return [
        {headers[index]: cell.value for index, cell in enumerate(row)}
        for row in worksheet.iter_rows(min_row=2)
    ]


def test_导出的环节明细与链状态逐条一致(wiring: ChainWiring, tmp_path: Path) -> None:
    chain = _chain(HAPPY_BAG)
    _walk(wiring, chain)

    target = tmp_path / "临床用血审核记录.xlsx"
    summary = export_audit_records(
        [chain],
        target,
        now=_moment(chain, 9),
        source_label="床旁投递表",
        source_path=DELIVERY,
    )
    assert summary.bags == 1

    # 主表：每袋一行，闭环状态与链状态一致
    main_rows = _sheet_rows(target, MAIN_SHEET_TITLE)
    assert len(main_rows) == 1
    assert main_rows[0]["袋号"] == HAPPY_BAG
    assert main_rows[0]["申请单号"] == "BL-2026-0601"
    assert main_rows[0]["申请科室"] == "普外科"
    assert main_rows[0]["闭环状态"] == chain.state.value == "已闭环"
    assert main_rows[0]["环节配置版本"] == "stages-2026.12.03-1"

    # 明细表：每袋九行，序号 1..9 齐备
    detail_rows = _sheet_rows(target, DETAIL_SHEET_TITLE)
    assert len(detail_rows) == 9
    assert [row["环节序号"] for row in detail_rows] == list(range(1, 10))

    config = load_stage_config()
    nodes = {node.seq: node for node in chain.stages}
    for row in detail_rows:
        seq = int(row["环节序号"])
        node = nodes[seq]
        spec = config.by_seq(seq)
        assert row["环节名"] == spec.stage
        # 责任方与链上节点逐条一致
        assert row["责任科室"] == node.responsible.dept
        assert row["责任人工号"] == node.responsible.staff_id
        assert row["责任岗位"] == spec.role
        # 起止时刻与原始记录的业务时刻一致（底稿写业务时刻，不写收单时刻）
        start, end = _business_span(chain, seq)
        assert row["开始时间"] == start.strftime("%Y-%m-%d %H:%M:%S")
        assert row["结束时间"] == end.strftime("%Y-%m-%d %H:%M:%S")
        # 逐行可点回：每条都有来源坐标
        assert row["来源行号"]
        assert row["来源坐标"]

    # 底稿里没有患者可识别信息
    raw = target.read_bytes()
    assert "住院号" not in raw.decode("utf-8", errors="ignore")


# ---------------------------------------------------------------------------
# 3 · 异常链：跳环 + 重复回传 + 超时
# ---------------------------------------------------------------------------


def test_跳必审环节被拒且链不前进(wiring: ChainWiring) -> None:
    chain = _chain(BLOCKED_BAG)
    report = wiring.advance(chain, 1, at=_moment(chain, 1), subject="床旁投递")
    assert report.status == "advanced"

    before = len(chain.stages)
    with pytest.raises(ChainTransitionError) as excinfo:
        wiring.advance(chain, 3, at=_moment(chain, 3), subject="床旁投递")
    error = excinfo.value
    assert error.code == "E_SKIP_FORBIDDEN"
    assert "输血治疗知情同意" in error.render()
    assert len(chain.stages) == before, "跳环被拒时链不能多出环节节点"


def test_缺确认点停在待确认且后续环节不放行(wiring: ChainWiring) -> None:
    chain = _chain(BLOCKED_BAG)
    wiring.advance(chain, 1, at=_moment(chain, 1), subject="床旁投递")

    # 第 2 环的院内确认点没落实（缺知情同意签署人）→ 落节点但停在待确认
    report = wiring.advance(chain, 2, at=_moment(chain, 2), subject="床旁投递")
    assert report.code == "E_CONFIRMATION_MISSING"
    assert "知情同意签署人" in report.reason
    assert chain.state.value == "待确认"

    # 第 3 环不放行：上一环的确认点还没落实
    blocked = wiring.advance(chain, 3, at=_moment(chain, 3), subject="床旁投递")
    assert blocked.status == "held"
    assert blocked.code == "E_CONFIRMATION_MISSING"
    assert [node.seq for node in chain.stages] == [1, 2]


def test_重复回传只登记一次且重复事实留痕(wiring: ChainWiring) -> None:
    chain = _chain(BLOCKED_BAG)
    wiring.advance(chain, 1, at=_moment(chain, 1), subject="床旁投递")
    first = wiring.advance(chain, 2, at=_moment(chain, 2), subject="床旁投递")
    assert first.code == "E_CONFIRMATION_MISSING"

    nodes_before = len(chain.stages)
    events_before = len(chain.events)

    # 同一环节再回传一次（同键同内容）→ 幂等命中，只登记一次
    again = wiring.advance(
        chain, 2, at=_moment(chain, 2) + timedelta(seconds=90), subject="床旁投递"
    )
    assert again.status == "duplicate"
    assert len(chain.stages) == nodes_before, "重复回传不能长出第二个节点"

    # 重复事实不丢弃：次数与两次到达时间差进事件链
    duplicates = [
        record
        for record in chain.events[events_before:]
        if record.kind == "chain.stage.duplicate"
    ]
    assert len(duplicates) == 1
    detail = duplicates[0].detail
    assert detail["repeat_count"] == 1
    assert detail["arrival_delta_seconds"] == 90
    assert detail["idempotency_key"].startswith(f"{BLOCKED_BAG}:stage:2")
    assert detail["first_node_id"]


def test_超时判漏环并开出升级单与院内消息告警(wiring: ChainWiring) -> None:
    chain = _chain(BLOCKED_BAG)
    wiring.advance(chain, 1, at=_moment(chain, 1), subject="床旁投递")
    wiring.advance(chain, 2, at=_moment(chain, 2), subject="床旁投递")

    # 审核岗巡检的时刻：知情同意这一环的 60 分钟时限早就过了
    overdue_at = _moment(chain, 2) + timedelta(minutes=180)
    verdict = wiring.judge_missed_stages(chain, at=overdue_at)

    assert verdict.missed, "超了时却没判出漏环"
    missed = verdict.missed[0]
    assert missed.seq == 2
    assert missed.stage == "输血治疗知情同意"
    assert missed.dept == "普外科"
    assert missed.overdue_minutes >= 100
    assert verdict.emitted, "漏环判出来必须留痕"

    # 升级单开了，且带漏环详情
    assert wiring.escalation is not None
    cases = wiring.escalation.cases()
    assert len(cases) == 1
    assert cases[0].bag_no == BLOCKED_BAG
    assert cases[0].seq == 2
    assert cases[0].is_open
    assert "超时" in cases[0].reason

    # 告警真的发到院内消息群（真 HTTP 出站）
    alerts = [item for item in recorded_requests() if "webhook/alert" in item["path"]]
    assert len(alerts) == 1
    body = alerts[0]["body"]
    assert BLOCKED_BAG in body
    assert "普外科" in body

    # 漏环事件进回流事件流（受理台上屏的那一条）
    stream_kinds = [event.kind for event in wiring.store.events_after(0)]
    assert "missed.ring" in stream_kinds

    # 链上事件链只增不改，且有漏环判定这一条
    missed_events = [
        record for record in chain.events if record.kind == "chain.missed.detected"
    ]
    assert len(missed_events) == 1
    assert missed_events[0].detail["seq"] == 2
    assert missed_events[0].detail["dept"] == "普外科"

    # 同一环节再巡检一次不重复上屏
    again = wiring.judge_missed_stages(chain, at=overdue_at + timedelta(minutes=5))
    assert not again.emitted


# ---------------------------------------------------------------------------
# 4 · 幂等回归：同一份投递表投递两次
# ---------------------------------------------------------------------------


def test_同一份投递表投递两次链数与事件数不变(tmp_path: Path) -> None:
    """床旁把同一张回传单丢了两遍——链数与事件数都不能翻倍。"""
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    store = StreamStore(url=f"sqlite:///{tmp_path / 'inbox.db'}")
    audit_store = AuditChainStore(engine=store.engine)
    ledger = DeliveryBatchLedger(store.engine)
    machine = ChainMachine()
    watcher = DeliveryInboxWatcher(inbox, ledger=ledger, sink=_sink_factory(
        store, audit_store, machine
    ))

    def deliver() -> None:
        shutil.copy(DELIVERY, inbox / DELIVERY.name)

    # 第一次投递：文件刚落地先记一轮，下一轮确认大小不再变才受理
    deliver()
    watcher.poll()
    report = watcher.poll()
    accepted = [item for item in report.outcomes if item.accepted]
    assert len(accepted) == 1
    assert list(accepted[0].bag_nos) == [HAPPY_BAG, BLOCKED_BAG]

    chains_after_first = store.chain_count(include_terminal=True)
    events_after_first = store.count_events()
    assert chains_after_first == 2
    assert events_after_first > 0

    # 第二次投递：同一个文件、同一批内容 → 认得出「已接收过」
    deliver()
    watcher.poll()
    second = watcher.poll()
    duplicates = [item for item in second.outcomes if item.duplicate]
    assert len(duplicates) == 1, "同一份投递表重投应被认成重复投递"
    assert list(duplicates[0].bag_nos) == [HAPPY_BAG, BLOCKED_BAG]

    # 链数与事件数都不变
    assert store.chain_count(include_terminal=True) == chains_after_first
    assert store.count_events() == events_after_first

    store.close()


def _sink_factory(store: StreamStore, audit_store: AuditChainStore, machine: ChainMachine):
    """投递目录的受理回调：袋子接进主链，判定与环节推进一并落库。"""

    def sink(chains, file_name: str, batch_id: str) -> None:
        moment = datetime.now()
        for chain in chains:
            report = advance_bedside_chain(
                chain,
                machine,
                at=moment,
                subject="床旁投递",
                file_name=file_name,
                batch_id=batch_id,
            )
            events = build_stage_events(
                chain,
                report,
                at=moment,
                config_version=machine.version,
                subject="床旁投递",
            )
            with store.session() as session, session.begin():
                store.apply_chain(chain, events, at=moment, session=session)
                if events:
                    audit_store.apply_transition(
                        chain,
                        records_from_events(events),
                        at=moment,
                        session=session,
                    )

    return sink


# ---------------------------------------------------------------------------
# 5 · 一条命令跑完并输出结论
# ---------------------------------------------------------------------------


def test_端到端套件可一条命令跑完并输出结论(tmp_path: Path) -> None:
    """``scripts/run_e2e.sh`` 跑完要给出**通过数 / 失败数 / 耗时**。

    这里用一份最小 JUnit 结果喂给结论脚本，验证它读得懂、说得清；真实跑
    一遍由 ``bash scripts/run_e2e.sh`` 完成（退出码 0 + 同样一行结论）。
    """
    runner = PROJECT_ROOT / "scripts" / "run_e2e.sh"
    reporter = PROJECT_ROOT / "scripts" / "e2e_report.py"
    assert runner.is_file(), "缺 scripts/run_e2e.sh"
    assert reporter.is_file(), "缺 scripts/e2e_report.py"
    assert os.access(runner, os.X_OK), "scripts/run_e2e.sh 应当可直接执行"

    junit = tmp_path / "e2e-junit.xml"
    junit.write_text(
        """<?xml version="1.0" encoding="utf-8"?>
<testsuites>
  <testsuite name="pytest" errors="0" failures="0" skipped="0" tests="3" time="1.234">
    <testcase classname="tests.test_e2e_chain" name="test_ok" time="0.5"/>
    <testcase classname="tests.test_e2e_chain" name="test_ok2" time="0.4"/>
    <testcase classname="tests.test_e2e_chain" name="test_ok3" time="0.334"/>
  </testsuite>
</testsuites>
""",
        encoding="utf-8",
    )
    report = tmp_path / "e2e-run.md"
    result = subprocess.run(
        [
            sys.executable,
            str(reporter),
            "--junit",
            str(junit),
            "--out",
            str(report),
        ],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert "通过" in result.stdout and "失败" in result.stdout and "耗时" in result.stdout
    assert report.is_file()
    content = report.read_text(encoding="utf-8")
    assert "3" in content and "通过" in content


def test_结论脚本报出失败条数并以非零退出(tmp_path: Path) -> None:
    reporter = PROJECT_ROOT / "scripts" / "e2e_report.py"
    junit = tmp_path / "e2e-junit.xml"
    junit.write_text(
        """<?xml version="1.0" encoding="utf-8"?>
<testsuites>
  <testsuite name="pytest" errors="0" failures="1" skipped="0" tests="2" time="0.5">
    <testcase classname="tests.test_e2e_chain" name="test_ok" time="0.2"/>
    <testcase classname="tests.test_e2e_chain" name="test_bad" time="0.3">
      <failure message="boom">traceback</failure>
    </testcase>
  </testsuite>
</testsuites>
""",
        encoding="utf-8",
    )
    result = subprocess.run(
        [sys.executable, str(reporter), "--junit", str(junit)],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
    )
    assert result.returncode == 1, "有失败时结论脚本必须以非零退出"
    assert "失败 1" in result.stdout
