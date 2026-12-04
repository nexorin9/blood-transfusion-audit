"""M1 脱敏中间件与日志泄漏扫描。

患者姓名与住院号**只允许出现在一个地方**：受理瞬间算出一个 ``patient_ref``
就算完。模型层把这条纪律做成了结构保证（明细表列白名单里根本没有这两个
字段），但结构保证管不住三条还会漏的路——本条任务把它们逐条堵上，并给一条
**可复跑的泄漏扫描用例**：

* **入站**：原始记录里夹着的姓名与住院号，在受理第一步就被摘掉；
* **日志与异常**：登记过的原值在自由文本里一律替换成占位符；
* **事件链与导出**：事件锚点只存坐标，导出物逐格脱敏。

扫描的四处落点：**日志文件 / 事件表 / 导出 xlsx / SSE 负载**——这四处是
「脱敏漏了会真的被人看见」的地方。

**关于后 4 位**：``patient_ref`` 按规格保留住院号**后 4 位**（供人工核对），
这是设计内的、允许留的人工核对位。本条断言的是**全号**不出现；后 4 位出现
不算泄漏。
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest
from sqlalchemy import text

from blood_audit.errors import IngestError
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.ingest.redact import (
    LOG_FIELD_WHITELIST,
    PLACEHOLDER_ADMISSION,
    PLACEHOLDER_NAME,
    REF_SALT_ENV,
    Redactor,
    current_redactor,
    current_salt,
    patient_ref_for,
    redact_record,
    reset_redactor,
    scrub_exception,
    scrub_payload,
    write_log_line,
    write_redacted_xlsx,
)
from blood_audit.models import BagChain, ChainIssue
from blood_audit.stream.events import stage_advanced_event
from blood_audit.stream.store import StreamStore

#: 样本患者标识。**刻意用真实长度**（住院号 13 位、姓名 3 个字），
#: 免得短样本被「太短不替换」的门槛挡掉，扫描就白扫了。
PATIENT_NAME = "欧阳明"
ADMISSION_NO = "ZY202601000123"


@pytest.fixture(autouse=True)
def _clean_redactor():
    """每个用例前后清空进程级脱敏器，登记表不跨用例残留。"""
    reset_redactor()
    yield
    reset_redactor()


def _raw_record() -> dict[str, str]:
    """一份夹着患者标识的原始记录（三种取数形态的键名都可能出现）。"""
    return {
        "bag_no": "BT-20260001",
        "患者姓名": PATIENT_NAME,
        "住院号": ADMISSION_NO,
        "requesting_dept": "普外科",
        "issued_at": "2026-02-04 10:00",
    }


def _assert_no_raw_values(blob: str, where: str) -> None:
    assert PATIENT_NAME not in blob, f"{where} 仍含患者姓名原值"
    assert ADMISSION_NO not in blob, f"{where} 仍含住院号原值"


# ---------------------------------------------------------------------------
# 入站剥离
# ---------------------------------------------------------------------------


def test_入站剥离_标识字段不进袋链_算出脱敏标识():
    """原始记录里的姓名与住院号，在受理第一步就被摘掉。"""
    clean, patient_ref = redact_record(_raw_record())

    assert "患者姓名" not in clean
    assert "住院号" not in clean
    assert clean["bag_no"] == "BT-20260001"
    assert patient_ref.startswith("0123-")
    assert PATIENT_NAME not in json.dumps(clean, ensure_ascii=False)
    assert ADMISSION_NO not in json.dumps(clean, ensure_ascii=False)


def test_入站剥离_规范化后袋链里没有姓名与住院号():
    """三种取数形态共用的规范化入口，产出的袋链同样没有标识字段。"""
    chain = normalize_chain(_raw_record(), source_row=12, source_kind="file")

    assert chain.patient_ref
    assert chain.patient_ref.startswith("0123-")
    payload = json.dumps(chain.to_dict(), ensure_ascii=False)
    _assert_no_raw_values(payload, "袋链对外形态")
    assert "patient_ref" in chain.to_dict()


def test_登记后自由文本里的原值被替换成占位符():
    """登记过的原值在备注、消息这类自由文本里一律替换。"""
    chain = normalize_chain(_raw_record(), source_row=12, source_kind="file")
    assert PATIENT_NAME in current_redactor().registered()

    scrubbed = current_redactor().scrub_text(
        f"患者{PATIENT_NAME}（住院号 {ADMISSION_NO}）床旁回传备注"
    )
    assert PLACEHOLDER_NAME in scrubbed
    assert PLACEHOLDER_ADMISSION in scrubbed
    _assert_no_raw_values(scrubbed, "自由文本")
    # 脱敏不能把有用的诊断信息一起抹掉
    assert "床旁回传备注" in scrubbed
    assert chain.bag_no == "BT-20260001"


def test_值太短的敏感值不做整体替换():
    """一个字的姓名满地都是，整体替换会把中文正文抹花。"""
    redactor = Redactor(salt="salt-x")
    assert redactor.register("王") == ""
    assert redactor.scrub_text("王主任查房") == "王主任查房"


# ---------------------------------------------------------------------------
# 日志与异常
# ---------------------------------------------------------------------------


def test_异常消息与值回显先过脱敏器():
    """值回显还得有（现场靠它定位哪一格坏了），但不能把患者姓名回显出去。"""
    normalize_chain(_raw_record(), source_row=12, source_kind="file")

    error = IngestError(
        "这一格填的不是科室",
        field_path="rows[12].requesting_dept",
        value=PATIENT_NAME,
        expected="科室名",
        source="投递表第 12 行",
        bag_no="BT-20260001",
    )
    _assert_no_raw_values(error.render(), "异常渲染文本")
    _assert_no_raw_values(json.dumps(error.to_dict(), ensure_ascii=False), "异常载荷")
    assert PLACEHOLDER_NAME in error.render()
    # 定位信息一点都不能少
    assert "rows[12].requesting_dept" in error.render()
    assert "投递表第 12 行" in error.render()
    assert "BT-20260001" in error.render()


def test_异常消息脱敏不带堆栈也不带原始报文():
    normalize_chain(_raw_record(), source_row=12, source_kind="file")
    error = IngestError(
        f"解码失败：{PATIENT_NAME} {ADMISSION_NO}",
        field_path="file.bytes[0:4]",
        value=ADMISSION_NO,
    )
    message = scrub_exception(error)
    _assert_no_raw_values(message, "异常脱敏文本")
    assert "Traceback" not in message
    assert "File \"" not in message


def test_结构化日志按白名单落字段且值已脱敏(tmp_path: Path):
    """白名单外的字段不落盘；白名单内的值过脱敏器。"""
    normalize_chain(_raw_record(), source_row=12, source_kind="file")
    log_path = tmp_path / "logs" / "blood-audit.jsonl"

    record = write_log_line(
        log_path,
        "ingest.accepted",
        bag_no="BT-20260001",
        stage="用血申请",
        message=f"受理 {PATIENT_NAME}（{ADMISSION_NO}）",
        patient_name=PATIENT_NAME,  # 白名单外：必须不落
        admission_no=ADMISSION_NO,  # 白名单外：必须不落
    )

    assert "patient_name" not in record
    assert "admission_no" not in record
    assert record["bag_no"] == "BT-20260001"
    assert record["event"] == "ingest.accepted"

    content = log_path.read_text(encoding="utf-8")
    _assert_no_raw_values(content, "日志文件")
    # 一行一个 JSON 对象
    lines = [line for line in content.splitlines() if line.strip()]
    assert len(lines) == 1
    assert json.loads(lines[0])["event"] == "ingest.accepted"


def test_日志白名单字段都在册():
    """白名单里的每个字段名都是代码里真会用的字段（防止白名单与实现漂移）。"""
    for field in ("event", "level", "ts", "bag_no", "stage", "code", "message"):
        assert field in LOG_FIELD_WHITELIST


# ---------------------------------------------------------------------------
# 事件链 / 审计链 / SSE 负载
# ---------------------------------------------------------------------------


def test_事件详情过脱敏器_事件表与SSE负载都不含原值(tmp_path: Path):
    """事件详情是事件链、审计链与 SSE 帧的共同来源，过一道就都干净。"""
    normalize_chain(_raw_record(), source_row=12, source_kind="file")

    event = stage_advanced_event(
        "BT-20260001",
        at=datetime(2026, 2, 4, 10, 5),
        seq=1,
        stage="用血申请",
        state="申请",
        extra={"备注": f"{PATIENT_NAME} 床旁签了字（{ADMISSION_NO}）"},
    )
    _assert_no_raw_values(json.dumps(event.to_dict(), ensure_ascii=False), "SSE 载荷")

    store = StreamStore(f"sqlite:///{tmp_path / 'audit.db'}")
    store.append_event(event)
    stored = store.events_after(0)
    assert len(stored) == 1
    _assert_no_raw_values(
        json.dumps(stored[0].to_dict(), ensure_ascii=False), "事件表读回"
    )

    # 直接查库里的原始文本列，确认不是「读回来才洗掉的」
    with store.engine.connect() as connection:
        rows = connection.execute(text("SELECT detail FROM stream_event")).all()
    for row in rows:
        _assert_no_raw_values(str(row[0]), "事件表 detail 列")

    # 袋链对外形态（接口响应 / chain.json）同样不含原值
    chain = normalize_chain(_raw_record(), source_row=12, source_kind="file")
    chain.add_issue(
        ChainIssue(
            code="E_VALUE_FORMAT",
            field_path="requesting_dept",
            message=f"这一格填的是 {PATIENT_NAME}",
            value=PATIENT_NAME,
        )
    )
    _assert_no_raw_values(json.dumps(chain.to_dict(), ensure_ascii=False), "袋链载荷")


def test_袋链问题清单的值回显也过脱敏器():
    """床旁表把姓名填进了科室栏——回显原值等于把患者标识挂到错误消息上。"""
    normalize_chain(_raw_record(), source_row=12, source_kind="file")
    chain = BagChain(bag_no="BT-20260001")
    chain.add_issue(
        ChainIssue(
            code="E_VALUE_FORMAT",
            field_path="requesting_dept",
            message=f"这一格填的是 {PATIENT_NAME}",
            value=PATIENT_NAME,
        )
    )
    issue = chain.issues[0]
    assert PATIENT_NAME not in issue.value
    assert PATIENT_NAME not in issue.message
    assert PLACEHOLDER_NAME in issue.message


# ---------------------------------------------------------------------------
# 导出物
# ---------------------------------------------------------------------------


def test_导出xlsx逐格脱敏(tmp_path: Path):
    """导出物是要发给医务科、贴进审核底稿的东西，不能靠调用方自觉。"""
    normalize_chain(_raw_record(), source_row=12, source_kind="file")
    path = write_redacted_xlsx(
        tmp_path / "临床用血审核记录.xlsx",
        [
            (
                "主表",
                ["袋号", "申请科室", "脱敏患者标识", "备注"],
                [
                    [
                        "BT-20260001",
                        "普外科",
                        current_redactor().patient_ref(ADMISSION_NO),
                        f"{PATIENT_NAME}（{ADMISSION_NO}）床旁签署",
                    ]
                ],
            )
        ],
    )

    from openpyxl import load_workbook

    workbook = load_workbook(path)
    cells = [
        str(cell.value)
        for sheet in workbook.worksheets
        for row in sheet.iter_rows()
        for cell in row
        if cell.value is not None
    ]
    blob = " ".join(cells)
    _assert_no_raw_values(blob, "导出 xlsx")
    assert PLACEHOLDER_NAME in blob
    # 袋号与脱敏标识照常在表里——不能把有用的东西一起脱掉
    assert "BT-20260001" in blob


# ---------------------------------------------------------------------------
# 稳定哈希
# ---------------------------------------------------------------------------


def test_同一住院号两次归一得同一脱敏标识():
    first = patient_ref_for(ADMISSION_NO)
    second = patient_ref_for(ADMISSION_NO)
    assert first == second
    assert first.startswith("0123-")


def test_不同住院号不碰撞():
    refs = {patient_ref_for(f"ZY2026010001{index:02d}") for index in range(50)}
    assert len(refs) == 50


def test_换盐后哈希变化():
    """盐是环境变量；换盐会让历史 patient_ref 全变，因此盐必须固定留档。"""
    before = patient_ref_for(ADMISSION_NO)
    reset_redactor()
    after = Redactor(salt="另一个盐").patient_ref(ADMISSION_NO)
    assert before != after
    # 后 4 位不变（人工核对位），哈希部分变
    assert before.split("-")[0] == after.split("-")[0]
    assert before.split("-")[1] != after.split("-")[1]


def test_哈希盐从环境变量读(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv(REF_SALT_ENV, "院内固定盐")
    reset_redactor()
    assert current_salt() == "院内固定盐"
    ref = patient_ref_for(ADMISSION_NO)
    reset_redactor()
    monkeypatch.setenv(REF_SALT_ENV, "院内另一个盐")
    assert patient_ref_for(ADMISSION_NO) != ref


# ---------------------------------------------------------------------------
# 泄漏扫描（四处落点一起扫）
# ---------------------------------------------------------------------------


def test_泄漏扫描_日志事件表导出xlsx与SSE负载四处均无原值(tmp_path: Path):
    """一条用例把四处落点一起扫完——这是「判得对」之外的「不漏出去」。"""
    # ① 入站：原始记录夹着姓名与住院号
    chain = normalize_chain(_raw_record(), source_row=12, source_kind="file")
    event = stage_advanced_event(
        chain.bag_no,
        at=datetime(2026, 2, 4, 10, 5),
        seq=1,
        stage="用血申请",
        state="申请",
        extra={"备注": f"{PATIENT_NAME} 备注（{ADMISSION_NO}）"},
    )

    # ② 日志文件
    log_path = tmp_path / "logs" / "leak-scan.jsonl"
    write_log_line(
        log_path,
        "ingest.accepted",
        bag_no=chain.bag_no,
        message=f"受理 {PATIENT_NAME}（{ADMISSION_NO}）",
    )

    # ③ 事件表
    store = StreamStore(f"sqlite:///{tmp_path / 'leak.db'}")
    store.append_event(event)

    # ④ 导出 xlsx
    xlsx_path = write_redacted_xlsx(
        tmp_path / "审核记录.xlsx",
        [("主表", ["袋号", "备注"], [[chain.bag_no, f"{PATIENT_NAME} {ADMISSION_NO}"]])],
    )

    # ⑤ SSE 负载（受理台推给浏览器的那一帧）
    sse_frame = (
        f"id: {event.seq}\n"
        f"event: {event.kind}\n"
        f"group: {event.group}\n"
        f"data: {json.dumps(event.to_dict(), ensure_ascii=False)}\n\n"
    )

    _assert_no_raw_values(log_path.read_text(encoding="utf-8"), "日志文件")
    _assert_no_raw_values(sse_frame, "SSE 负载")
    _assert_no_raw_values(
        json.dumps(event.to_dict(), ensure_ascii=False), "事件载荷"
    )
    with store.engine.connect() as connection:
        rows = connection.execute(
            text("SELECT detail, anchor FROM stream_event")
        ).all()
    for row in rows:
        _assert_no_raw_values(f"{row[0]} {row[1]}", "事件表")

    from openpyxl import load_workbook

    workbook = load_workbook(xlsx_path)
    blob = " ".join(
        str(cell.value)
        for sheet in workbook.worksheets
        for row in sheet.iter_rows()
        for cell in row
        if cell.value is not None
    )
    _assert_no_raw_values(blob, "导出 xlsx")
    _assert_no_raw_values(json.dumps(chain.to_dict(), ensure_ascii=False), "袋链载荷")


def test_脱敏后的载荷结构不被破坏():
    """脱敏是改值，不是改结构——字段该在还在，键名不该被误伤。"""
    normalize_chain(_raw_record(), source_row=12, source_kind="file")
    cleaned = scrub_payload(
        {
            "bag_no": "BT-20260001",
            "requesting_dept": "普外科",
            "nested": {"备注": f"{PATIENT_NAME} 已签"},
            "rows": [f"第 1 行 {ADMISSION_NO}"],
        }
    )
    assert cleaned["bag_no"] == "BT-20260001"
    assert cleaned["requesting_dept"] == "普外科"
    assert "nested" in cleaned and "rows" in cleaned
    _assert_no_raw_values(json.dumps(cleaned, ensure_ascii=False), "脱敏载荷")
