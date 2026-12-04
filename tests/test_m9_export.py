"""M9 《临床用血审核记录》导出：审核底稿能不能直接交出去。

审核底稿是本产品**最外层的产物**——医务科拿去当月度审核底稿。因此这一条
的验收不只看「文件生成了」，而看三件事：

* **行数对得上**：主表每袋一行，行数与输入袋次数一致（少一行就是漏了一袋，
  底稿就废了）；
* **九环节齐备**：明细表每袋九行，序号 1..9 一个不缺（缺行＝审核人看不出
  「这一环压根没走」）；
* **点得回原始记录**：每条判定带来源坐标（哪一行、哪一栏），且导出文件里的
  锚点**真能点**——不是写着坐标点不动。

另加脱敏（导出物里没有患者姓名与住院号）、演练排除与 CLI 端到端。
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import openpyxl
import pytest

from blood_audit.audit.export import (
    DETAIL_SHEET_TITLE,
    MAIN_SHEET_TITLE,
    REJECTION_SHEET_TITLE,
    VERDICT_SHEET_TITLE,
    build_detail_rows,
    export_audit_records,
    stage_timeline,
)
from blood_audit.chain.machine import load_stage_config
from blood_audit.ingest import build_chains
from blood_audit.ingest.redact import current_redactor, reset_redactor
from blood_audit.models import BagChain, StageNode, StageState

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DELIVERY = PROJECT_ROOT / "tests" / "fixtures" / "bedside_delivery_dirty.csv"

#: 样本患者标识。刻意用真实长度（住院号 13 位、姓名 3 个字），免得短样本被
#: 脱敏器的门槛挡掉，扫描就白扫了。
PATIENT_NAME = "欧阳明"
ADMISSION_NO = "ZY202601000123"


@pytest.fixture(autouse=True)
def _clean_redactor():
    reset_redactor()
    yield
    reset_redactor()


def _chains() -> list[BagChain]:
    chains, _table = build_chains(DELIVERY)
    return chains


def _sheet(path: Path, title: str):
    workbook = openpyxl.load_workbook(path)
    assert title in workbook.sheetnames, f"导出物里没有「{title}」这张表"
    worksheet = workbook[title]
    headers = [cell.value for cell in worksheet[1]]
    rows = [
        {headers[index]: cell.value for index, cell in enumerate(row)}
        for row in worksheet.iter_rows(min_row=2)
    ]
    return headers, rows, worksheet


@pytest.fixture()
def exported(tmp_path: Path) -> Path:
    target = tmp_path / "临床用血审核记录.xlsx"
    summary = export_audit_records(
        _chains(),
        target,
        source_label="床旁投递表",
        source_path=DELIVERY,
    )
    assert summary.bags == len(_chains())
    return target


# ---------------------------------------------------------------------------
# 1 · 行数与袋次一致
# ---------------------------------------------------------------------------


def test_主表每袋一行且行数与输入袋次数一致(exported: Path) -> None:
    chains = _chains()
    headers, rows, _sheet_obj = _sheet(exported, MAIN_SHEET_TITLE)
    assert len(rows) == len(chains), "主表行数与输入袋次数对不上"
    assert [row["袋号"] for row in rows] == [chain.bag_no for chain in chains]
    # 主表必备列：袋号、申请单号、申请科室、闭环状态、系统判定、审核结论栏
    for column in (
        "袋号",
        "申请单号",
        "申请科室",
        "闭环状态",
        "系统判定",
        "审核结论",
    ):
        assert column in headers, f"主表缺「{column}」列"
    # 各环节起止：九环 × 起止两列都在
    stage_columns = [name for name in headers if "·起" in str(name) or "·止" in str(name)]
    assert len(stage_columns) == 18, f"各环节起止列数不对：{len(stage_columns)}"


def test_导出行数与输入袋次数一致_库路径(tmp_path: Path) -> None:
    """从库里导出的那一条路，行数同样要对得上。"""
    from blood_audit.stream.store import StreamStore
    from blood_audit.wiring import rebuild_chain

    chains = _chains()
    store = StreamStore(url=f"sqlite:///{tmp_path / 'audit.db'}")
    with store.session() as session, session.begin():
        from blood_audit.stream.store import upsert_chain_state

        for chain in chains:
            upsert_chain_state(session, chain)
    snapshots = store.load_chains(include_terminal=True, include_drill=True)
    restored = [rebuild_chain(snapshot) for snapshot in snapshots]
    store.close()

    target = tmp_path / "库导出.xlsx"
    summary = export_audit_records(restored, target)
    assert summary.bags == len(chains)
    _headers, rows, _obj = _sheet(target, MAIN_SHEET_TITLE)
    assert len(rows) == len(chains)


# ---------------------------------------------------------------------------
# 2 · 明细表每袋九环节齐备
# ---------------------------------------------------------------------------


def test_明细表每袋九环节齐备(exported: Path) -> None:
    chains = _chains()
    headers, rows, _obj = _sheet(exported, DETAIL_SHEET_TITLE)
    assert len(rows) == len(chains) * 9, "明细表行数不是「袋次数 × 九环节」"

    config = load_stage_config()
    expected_stages = [spec.stage for spec in config.stages]
    for chain in chains:
        bag_rows = [row for row in rows if row["袋号"] == chain.bag_no]
        assert len(bag_rows) == 9, f"{chain.bag_no} 的环节行数不是 9"
        assert [row["环节序号"] for row in bag_rows] == list(range(1, 10))
        assert [row["环节名"] for row in bag_rows] == expected_stages

    # 必备列：环节序号、环节名、责任科室与工号、开始与结束时间、时长、时限、
    # 是否超时、判定与依据原文锚点
    for column in (
        "环节序号",
        "环节名",
        "责任科室",
        "责任人工号",
        "开始时间",
        "结束时间",
        "时长(分钟)",
        "时限(分钟)",
        "是否超时",
        "判定",
        "依据原文锚点",
    ):
        assert column in headers, f"明细表缺「{column}」列"


def test_未走到的环节也给一行占位(exported: Path) -> None:
    """链没走到的环节也占一行——审核人看得出「压根没走」，不是「表里漏了」。"""
    _headers, rows, _obj = _sheet(exported, DETAIL_SHEET_TITLE)
    pending = [row for row in rows if row["开始时间"] in (None, "")]
    assert pending, "全部环节都有起止时间，说明占位行没落"
    for row in pending:
        assert row["是否超时"] == "—"
        assert row["环节名"]


# ---------------------------------------------------------------------------
# 3 · 逐行可点回原始坐标
# ---------------------------------------------------------------------------


def test_每条判定都能定位回原始记录(exported: Path) -> None:
    """明细行的来源坐标要能定位回投递表的**物理行号**。"""
    _headers, rows, _obj = _sheet(exported, DETAIL_SHEET_TITLE)
    for row in rows:
        label = str(row["来源坐标"] or "")
        assert label.startswith("投递表第 "), f"来源坐标不对：{label}"
        assert str(row["来源类型"]) == "投递表"
        assert int(row["来源行号"]) > 0
        # 坐标指向的物理行号不能超出投递表的行数
        assert int(row["来源行号"]) <= 60


def test_主表袋号点得进环节明细(exported: Path) -> None:
    """主表袋号带真超链接，点进去就是这一袋的环节明细首行。"""
    _headers, rows, worksheet = _sheet(exported, MAIN_SHEET_TITLE)
    bag_column = [cell.value for cell in worksheet[1]].index("袋号") + 1
    links = 0
    for index, row in enumerate(rows, start=2):
        cell = worksheet.cell(row=index, column=bag_column)
        assert cell.hyperlink is not None, f"第 {index} 行的袋号没有超链接"
        target = cell.hyperlink.target or cell.hyperlink.location or ""
        assert DETAIL_SHEET_TITLE in target
        links += 1
    assert links == len(rows)


def test_明细来源坐标点得回原始投递表(exported: Path) -> None:
    """明细表的来源坐标是真链接，指向原始那张投递表。"""
    _headers, rows, worksheet = _sheet(exported, DETAIL_SHEET_TITLE)
    column = [cell.value for cell in worksheet[1]].index("来源坐标") + 1
    cell = worksheet.cell(row=2, column=column)
    assert cell.hyperlink is not None
    target = cell.hyperlink.target or cell.hyperlink.location or ""
    assert "bedside_delivery_dirty.csv" in target
    assert target.startswith("file://")


def test_判定与依据表带规则编号与锚点(exported: Path) -> None:
    """判定要能说清是哪条规则、依据在哪。"""
    _headers, rows, _obj = _sheet(exported, VERDICT_SHEET_TITLE)
    assert rows, "判定与依据表是空的"
    for row in rows:
        assert row["袋号"]
        assert row["判定"]
        assert row["规则编号"], "判定没有规则编号，审核人没法复核依据"
        if row["判定"] != "（拒判）":
            assert str(row["依据原文锚点"] or ""), "判定没有依据锚点"
            assert str(row["依据原文锚点"]).startswith("投递表第 ")


# ---------------------------------------------------------------------------
# 4 · 脱敏
# ---------------------------------------------------------------------------


def test_导出物不含患者姓名与住院号(tmp_path: Path) -> None:
    """导出物是要发给医务科的，姓名与住院号不能出现——包括自由文本格。"""
    redactor = current_redactor()
    chain = BagChain(bag_no="BT-2026-9001", source_kind="file")
    chain.source_rows.append(12)
    chain.field_rows["consent_signed_at"] = 12
    chain.fields.update(
        {
            "bag_no": "BT-2026-9001",
            "requesting_dept": "普外科",
            "consent_signed_at": "2026-01-03 08:05:00",
            "note": f"{PATIENT_NAME}（{ADMISSION_NO}）床旁签署",
        }
    )
    chain.patient_ref = redactor.patient_ref(ADMISSION_NO)
    chain.fields["patient_ref"] = chain.patient_ref

    target = tmp_path / "脱敏.xlsx"
    export_audit_records([chain], target, source_label="床旁投递表")

    blob = target.read_bytes()
    for secret in (PATIENT_NAME.encode("utf-8"), ADMISSION_NO.encode("utf-8")):
        assert secret not in blob, f"导出物里漏了患者标识：{secret!r}"

    _headers, rows, _obj = _sheet(target, MAIN_SHEET_TITLE)
    assert rows[0]["患者脱敏标识"], "脱敏标识这一格是空的"
    assert ADMISSION_NO not in str(rows[0]["患者脱敏标识"])


# ---------------------------------------------------------------------------
# 5 · 超时按业务时刻算
# ---------------------------------------------------------------------------


def test_超时按底稿上的业务时刻判定() -> None:
    """观察晚于时限才算超时——按底稿上的时刻算，审核人自己能复核。"""
    config = load_stage_config()
    chain = BagChain(bag_no="BT-2026-9101", source_kind="file")
    chain.add_stage(
        StageNode(
            seq=1,
            stage="用血申请",
            state=StageState.REQUESTED,
            started_at=None,
        )
    )
    chain.fields["issued_at"] = "2026-01-03 08:20:00"
    chain.fields["procedure_started_at"] = "2026-01-03 09:10:00"
    chain.fields["procedure_ended_at"] = "2026-01-03 13:10:00"

    timeline = {row.seq: row for row in stage_timeline(chain, config)}
    transfusion = timeline[6]
    assert transfusion.started_at is not None
    assert transfusion.deadline_minutes == 120
    assert transfusion.duration_minutes == 240
    assert transfusion.timed_out is True
    assert transfusion.overdue_minutes == 120


# ---------------------------------------------------------------------------
# 6 · 演练默认排除
# ---------------------------------------------------------------------------


def test_演练袋次默认排除_显式纳入才可见(tmp_path: Path) -> None:
    """演练记录不是真实用血单，默认不进审核底稿。"""
    chains = _chains()
    drill = BagChain(bag_no="DRILL-2026-0001", source_kind="drill")
    drill.fields["requesting_dept"] = "普外科"
    mixed = chains[:1] + [drill]

    target = tmp_path / "排除演练.xlsx"
    summary = export_audit_records(mixed, target)
    assert summary.bags == 1
    _headers, rows, _obj = _sheet(target, MAIN_SHEET_TITLE)
    assert [row["袋号"] for row in rows] == [chains[0].bag_no]

    target_all = tmp_path / "含演练.xlsx"
    summary_all = export_audit_records(mixed, target_all, include_drill=True)
    assert summary_all.bags == 2
    _headers, rows_all, _obj = _sheet(target_all, MAIN_SHEET_TITLE)
    assert "DRILL-2026-0001" in [row["袋号"] for row in rows_all]


# ---------------------------------------------------------------------------
# 7 · CLI 端到端
# ---------------------------------------------------------------------------


def test_CLI一条命令出底稿(tmp_path: Path) -> None:
    target = tmp_path / "底稿.xlsx"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "blood_audit.cli",
            "export",
            "--input",
            str(DELIVERY),
            "--out",
            str(target),
        ],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert "审核记录导出完成" in result.stdout
    assert target.exists()
    workbook = openpyxl.load_workbook(target)
    assert workbook.sheetnames == [
        MAIN_SHEET_TITLE,
        DETAIL_SHEET_TITLE,
        VERDICT_SHEET_TITLE,
    ]


# ---------------------------------------------------------------------------
# 8 · 明细行的构建口径
# ---------------------------------------------------------------------------


def test_明细行按袋分组且顺序稳定() -> None:
    """明细行必须逐袋连续、逐袋九行——不合并、不打乱顺序。"""
    chains = _chains()
    config = load_stage_config()
    headers, rows, first_row = build_detail_rows(chains, config)
    assert headers[0] == "袋号"
    seen: list[str] = []
    for row in rows:
        bag_no = row[0]
        if not seen or seen[-1] != bag_no:
            seen.append(bag_no)
    assert seen == [chain.bag_no for chain in chains]
    assert first_row[chains[0].bag_no] == 2
    assert first_row[chains[1].bag_no] == 11


# ---------------------------------------------------------------------------
# 9 · 准入拒收附页
# ---------------------------------------------------------------------------


def test_准入拒收作为附页随底稿一起交(tmp_path: Path) -> None:
    """被拒的申请没进链，但它仍是这个月的临床用血——底稿里要有答案。"""
    from blood_audit.stream.store import StreamStore

    store = StreamStore(url=f"sqlite:///{tmp_path / 'audit.db'}")
    store.record_admission_rejection(
        {
            "rejection_no": "ADJ-20261204-0001",
            "at": "2026-12-04 09:12:00",
            "code": "E_ADMISSION_CAPACITY_EXCEEDED",
            "reason": "在途袋次已达 2 条（上限 2 条）",
            "basis": "院内运营口径：输血科在途袋次承接上限 2 条",
            "bag_no": "BT-2026-9003",
            "request_no": "BL-2026-9003",
            "requesting_dept": "普外科",
            "priority": "常规",
            "emergency": False,
            "in_flight": 2,
            "emergency_in_flight": 0,
            "limit": 2,
            "capacity": 2,
            "policy_version": "admission-2026.12.03-1",
        }
    )
    rejections = store.list_admission_rejections(limit=0)
    store.close()
    assert len(rejections) == 1

    target = tmp_path / "带拒收附页.xlsx"
    summary = export_audit_records(_chains(), target, rejections=rejections)
    assert summary.rejection_rows == 1

    headers, rows, _obj = _sheet(target, REJECTION_SHEET_TITLE)
    assert len(rows) == 1
    row = rows[0]
    assert row["袋号"] == "BT-2026-9003"
    assert row["错误码"] == "E_ADMISSION_CAPACITY_EXCEEDED"
    assert "上限 2 条" in str(row["拒绝原因"])
    assert row["当时在途数"] == 2
    assert row["当时在途上限"] == 2
    assert row["口径版本"] == "admission-2026.12.03-1"
    # 拒收附页里不该有患者标识
    assert ADMISSION_NO not in str(row)


def test_没有拒收时不带那张附页(tmp_path: Path) -> None:
    target = tmp_path / "无拒收.xlsx"
    summary = export_audit_records(_chains(), target)
    assert summary.rejection_rows == 0
    import openpyxl

    workbook = openpyxl.load_workbook(target)
    assert REJECTION_SHEET_TITLE not in workbook.sheetnames
