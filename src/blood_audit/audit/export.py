"""《临床用血审核记录》导出：能直接进医务科月度审核底稿的 xlsx。

产物去向决定产品是否被用。按袋号导出的这一份，是审核岗每月交给医务科的
那份**底稿**——医务科不再回头翻纸质记录本、不再让信息科导一张只读视图凑
合，而是拿到一份**九环节齐备、每条判定都能点回原始记录**的表。

三张表：

====================  ====================================================
``临床用血审核记录``  **主表，每袋一行**：袋号 / 申请单号 / 申请科室 /
                    九个环节各��起止 / 闭环状态 / 系统判定 / 审核结论栏
``环节明细``          **每袋九行**：环节序号、环节名、责任科室与工号、
                    开始与结束时间、时长、时限、是否超时、判定与依据锚点
``判定与依据``        每条判定一行：规则编号、依据原文锚点、来源坐标
====================  ====================================================

**逐行可点回**是这一份底稿的关键。审核人看到「输血中观察 超时 42 分钟」，
要能立刻知道说的是哪张单子的哪一行——因此每条依据都带**来源坐标**：

* 投递表来源 → ``投递表第 9 行 · 输血治疗知情同意签署时间``（行号 + 字段名）
* FHIR 来源 → ``FHIR ServiceRequest/SR-2026-0001 · request.authoredOn``

坐标不止写在单元格里：xlsx 里还落**真超链接**——主表袋号点进去跳到该袋的
环节明细，明细表的来源坐标点进去打开原始投递表 / FHIR 资源。审核底稿是给
人用的，不是给机器读的。

**脱敏**：导出物只含袋号与脱敏 ``patient_ref``，不含患者姓名与住院号。
每一格的值都过 :mod:`blood_audit.ingest.redact` 的脱敏器再落盘——不靠调用
方自觉。

对应源产品 ``rust/src/engine-core-client/src/lib.rs`` 导出面上的
``EngineCoreStreamDelivery``（**分组不合并、顺序交付**的类型职责）：导出物
也是一份**有序、逐条、不合并**的交付记录——九环节按序号排、判定按规则序排，
导出两次应当逐字节一致。源 ``client/stream.rs`` 本轮未摘录，语义参照 +
本项目自己实现并自测。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

from ..chain.machine import StageConfig, StageSpec, load_stage_config
from ..chain.rules import assess, stage_states
from ..drill_scope import is_drill_record
from ..ingest.redact import write_redacted_xlsx
from ..models import FIELD_LABELS, BagChain, parse_iso_datetime

__all__ = [
    "DETAIL_SHEET_TITLE",
    "ExportSummary",
    "MAIN_SHEET_TITLE",
    "SourceCoord",
    "StageRow",
    "VERDICT_SHEET_TITLE",
    "build_detail_rows",
    "build_main_rows",
    "build_verdict_rows",
    "export_audit_records",
    "stage_timeline",
]


MAIN_SHEET_TITLE = "临床用血审核记录"
DETAIL_SHEET_TITLE = "环节明细"
VERDICT_SHEET_TITLE = "判定与依据"
REJECTION_SHEET_TITLE = "准入拒收"

#: 来源类型 → 底稿上写给人看的叫法
_SOURCE_KIND_LABELS: dict[str, str] = {
    "file": "投递表",
    "bedside_delivery": "投递表",
    "fhir": "FHIR",
    "sql": "只读视图",
    "gold": "金标准",
    "drill": "演练",
    "manual": "链上记录",
}

#: 环节齐备性三态（与判定内核同一份口径，见 :func:`blood_audit.chain.rules.stage_states`）
_COMPLETE = "齐备"
_NOT_JUDGE = "不由本来源作证"
_DIRTY = "值脏·判不了"


# ---------------------------------------------------------------------------
# 来源坐标
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SourceCoord:
    """一条依据在原始记录里的位置。

    **只存坐标不存原始值**——与受理层、事件链、审计链同一个口径。坐标本身
    就是「哪一行、哪一栏」，不泄露任何患者标识。
    """

    kind: str = ""
    row: int = 0
    field: str = ""
    resource: str = ""
    label: str = ""

    @property
    def row_text(self) -> str:
        return str(self.row) if self.row else ""

    @property
    def field_label(self) -> str:
        if not self.field:
            return ""
        return FIELD_LABELS.get(self.field, self.field)

    def anchor(self) -> str:
        """人看的锚点文本：``投递表第 9 行 · 输血治疗知情同意签署时间``。"""
        if not self.label:
            return ""
        if not self.field_label:
            return self.label
        return f"{self.label} · {self.field_label}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "row": self.row,
            "field": self.field,
            "resource": self.resource,
            "label": self.label,
        }


def _source_coord(chain: BagChain, field_name: str = "") -> SourceCoord:
    """算出这条链（或某一栏）在原始记录里的坐标。"""
    raw_ref = chain.fields.get("record_ref")
    ref: Mapping[str, Any] = raw_ref if isinstance(raw_ref, Mapping) else {}
    kind = str(chain.source_kind or "").strip()

    row = 0
    if field_name:
        candidate = chain.field_rows.get(field_name)
        if isinstance(candidate, int) and candidate:
            row = candidate
    if not row and chain.source_rows:
        row = chain.source_rows[0]

    resource = str(ref.get("resource") or "").strip()
    if not resource and kind == "fhir":
        resource = str(chain.fields.get("source_resource") or "").strip()

    kind_label = _SOURCE_KIND_LABELS.get(kind, kind or "链上记录")
    if resource:
        label = f"FHIR {resource}"
    elif row:
        label = f"{kind_label}第 {row} 行"
    else:
        label = "链上记录"

    return SourceCoord(
        kind=kind_label,
        row=row,
        field=field_name or "",
        resource=resource,
        label=label,
    )


# ---------------------------------------------------------------------------
# 环节时间线
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class StageRow:
    """一个环节在底稿上的一行。"""

    seq: int
    stage: str
    role: str = ""
    dept: str = ""
    staff_id: str = ""
    started_at: datetime | None = None
    ended_at: datetime | None = None
    duration_minutes: int | None = None
    deadline_minutes: int = 0
    timed_out: bool | None = None
    overdue_minutes: int = 0
    state: str = ""
    completeness: str = ""
    verdict: str = ""
    basis_anchor: str = ""
    source: SourceCoord = SourceCoord()
    note: str = ""
    config_version: str = ""

    def start_text(self) -> str:
        return _fmt(self.started_at)

    def end_text(self) -> str:
        return _fmt(self.ended_at)

    def duration_text(self) -> str:
        return "" if self.duration_minutes is None else str(self.duration_minutes)

    def timeout_text(self) -> str:
        if self.timed_out is None:
            return "—"
        if self.timed_out:
            return f"是（超时 {self.overdue_minutes} 分钟）"
        return "否"

    def responsible_text(self) -> str:
        if not self.dept and not self.staff_id:
            return ""
        if not self.staff_id:
            return f"{self.dept}（当班人未定）"
        return f"{self.dept}·{self.staff_id}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "stage": self.stage,
            "role": self.role,
            "dept": self.dept,
            "staff_id": self.staff_id,
            "started_at": _fmt(self.started_at),
            "ended_at": _fmt(self.ended_at),
            "duration_minutes": self.duration_minutes,
            "deadline_minutes": self.deadline_minutes,
            "timed_out": self.timed_out,
            "overdue_minutes": self.overdue_minutes,
            "state": self.state,
            "completeness": self.completeness,
            "verdict": self.verdict,
            "basis_anchor": self.basis_anchor,
            "source": self.source.to_dict(),
            "note": self.note,
            "config_version": self.config_version,
        }


def _fmt(value: datetime | None) -> str:
    return value.isoformat(sep=" ") if value else ""


def _as_dt(value: Any) -> datetime | None:
    """把字段值认成时刻。

    受理层落进袋链的时间已经是 ``datetime``；但从库里重建的链、以及别的入口
    塞进来的链，时间可能还是字符串——这里宽松认一次，认不出就当**没有这一
    栏**（不静默纠正：把 ``2026/1/3`` 当成 2026-01-03 会把错误的时间带进
    审核底稿）。
    """
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        return parse_iso_datetime(value)
    return None


def _business_times(
    chain: BagChain, spec: StageSpec, node: Any
) -> tuple[datetime | None, datetime | None]:
    """这一环在**原始记录**里的起止（业务时刻）。

    底稿上写的是**业务时刻**，不是受理台的收单时刻：知情同意是哪天签的、
    血是哪天发的、输血是哪天开始哪时结束的——审核人看的是这些。受理台在什
    么时候收到这条回传是系统内部的事，不该出现在临床用血审核记录上。

    取值顺序：

    1. 该环节在配置里登记的时间栏（``time_field`` / ``end_time_field``），
       取的是**原始记录里的值**；
    2. 输中观察没有单一时间栏，取观察条目的**最早与最晚**时刻；
    3. 原始记录没这一栏（配血、临床用血审核），才回落到链上节点的起止——
       那已经是这条链在系统里留下的唯一时间痕迹。

    点事件的环节（只登记了一个时间栏，如发血）起止取同一刻。
    """
    start = _as_dt(chain.get(spec.time_field)) if spec.time_field else None
    end = _as_dt(chain.get(spec.end_time_field)) if spec.end_time_field else None
    point_event = start is not None and not spec.end_time_field

    if spec.required_observation_items and start is None:
        observed = [
            item.observed_at for item in chain.observations if item.observed_at
        ]
        if observed:
            start = min(observed)
            end = max(observed)
            point_event = False

    if end is None and point_event:
        end = start
    if start is None and node is not None:
        start = _as_dt(node.started_at)
    if end is None and node is not None:
        end = _as_dt(node.ended_at)
    return start, end


def stage_timeline(
    chain: BagChain,
    config: StageConfig,
    *,
    now: datetime | None = None,
) -> list[StageRow]:
    """把一条袋链摊成**九环节**的时间线。

    九行**恒定**——链还没走到的环节也给一行（占位），审核人一眼能看出「这一
    环压根没走」而不是「表里漏了」。

    **超时判定口径**：时限取自环节配置版本（受理时快照的那一版），到期时刻
    按**底稿上写的起**加时限算——审核人拿同一份记录能自己复核，不必相信系统
    的一句话。还在链上（没做完）的环节按导出时刻算。
    """
    moment = now or datetime.now()
    states = stage_states(chain, config)
    nodes = {node.seq: node for node in chain.stages}
    verdict = assess(chain, config).verdict
    config_version = str(chain.fields.get("config_version") or config.version)

    rows: list[StageRow] = []
    for spec in config.stages:
        node = nodes.get(spec.seq)
        start, end = _business_times(chain, spec, node)

        emergency = chain.request.emergency
        deadline = (
            spec.emergency_deadline_minutes if emergency else spec.deadline_minutes
        )
        due = start + timedelta(minutes=deadline) if start is not None else None

        duration: int | None = None
        if start is not None and end is not None:
            duration = int((end - start).total_seconds() // 60)

        timed_out: bool | None = None
        overdue = 0
        if due is not None:
            if end is not None:
                timed_out = end > due
            else:
                timed_out = moment > due
            if timed_out:
                reference = end or moment
                overdue = max(0, int((reference - due).total_seconds() // 60))

        dept = ""
        staff_id = ""
        if node is not None and node.responsible is not None:
            dept = node.responsible.dept
            staff_id = node.responsible.staff_id
        elif spec.dept_from == "fixed":
            dept = spec.dept

        completeness = _completeness_text(states.get(spec.stage))
        field_name = spec.time_field or ""
        rows.append(
            StageRow(
                seq=spec.seq,
                stage=spec.stage,
                role=spec.role,
                dept=dept,
                staff_id=staff_id,
                started_at=start,
                ended_at=end,
                duration_minutes=duration,
                deadline_minutes=deadline,
                timed_out=timed_out,
                overdue_minutes=overdue,
                state=node.state.value if node is not None else "",
                completeness=completeness,
                verdict=(verdict.verdict if verdict and verdict.stage == spec.stage else ""),
                basis_anchor=(
                    verdict.basis_anchor if verdict and verdict.stage == spec.stage else ""
                ),
                source=_source_coord(chain, field_name),
                note=node.note if node is not None else "",
                config_version=config_version,
            )
        )
    return rows


def _completeness_text(state: Any) -> str:
    if not isinstance(state, tuple) or not state:
        return ""
    kind = str(state[0])
    if kind == _COMPLETE:
        return _COMPLETE
    if kind == "不判":
        return _NOT_JUDGE
    if kind == "值脏":
        return _DIRTY
    return kind


# ---------------------------------------------------------------------------
# 三张表的行
# ---------------------------------------------------------------------------


def build_main_rows(
    chains: Sequence[BagChain],
    config: StageConfig,
    *,
    now: datetime | None = None,
) -> tuple[list[str], list[list[Any]]]:
    """主表：**每袋一行**。"""
    moment = now or datetime.now()
    headers: list[str] = [
        "序号",
        "袋号",
        "申请单号",
        "申请科室",
        "优先级",
        "患者脱敏标识",
        "血型ABO",
        "血型RhD",
        "容量(ml)",
    ]
    for spec in config.stages:
        headers.append(f"{spec.seq}{spec.stage}·起")
        headers.append(f"{spec.seq}{spec.stage}·止")
    headers.extend(
        [
            "闭环状态",
            "系统判定",
            "审核结论",
            "判定依据锚点",
            "环节配置版本",
            "来源坐标",
            "导出时间",
        ]
    )

    rows: list[list[Any]] = []
    for index, chain in enumerate(chains, start=1):
        timeline = stage_timeline(chain, config, now=moment)
        by_seq = {row.seq: row for row in timeline}
        assessment = assess(chain, config)
        verdict = assessment.verdict
        request = chain.request
        bag = chain.bag

        row: list[Any] = [
            index,
            chain.bag_no,
            request.request_no,
            request.requesting_dept,
            request.priority,
            chain.patient_ref or "",
            bag.abo,
            bag.rhd,
            bag.collection_volume if bag.collection_volume is not None else "",
        ]
        for spec in config.stages:
            stage_row = by_seq.get(spec.seq)
            row.append(stage_row.start_text() if stage_row else "")
            row.append(stage_row.end_text() if stage_row else "")
        source = _source_coord(chain)
        row.extend(
            [
                chain.state.value,
                verdict.verdict if verdict else "",
                "",  # 审核结论栏：留给医务科的人写
                verdict.basis_anchor if verdict else "",
                str(chain.fields.get("config_version") or config.version),
                source.label,
                moment.strftime("%Y-%m-%d %H:%M"),
            ]
        )
        rows.append(row)
    return headers, rows


def build_detail_rows(
    chains: Sequence[BagChain],
    config: StageConfig,
    *,
    now: datetime | None = None,
) -> tuple[list[str], list[list[Any]], dict[str, int]]:
    """环节明细表：**每袋九行**。返回 ``(表头, 行, 每袋首行行号)``。"""
    moment = now or datetime.now()
    headers = [
        "袋号",
        "环节序号",
        "环节名",
        "责任岗位",
        "责任科室",
        "责任人工号",
        "开始时间",
        "结束时间",
        "时长(分钟)",
        "时限(分钟)",
        "是否超时",
        "环节齐备性",
        "判定",
        "依据原文锚点",
        "来源类型",
        "来源坐标",
        "来源行号",
        "来源字段",
        "来源资源",
        "环节配置版本",
        "环节留痕",
    ]
    rows: list[list[Any]] = []
    first_row: dict[str, int] = {}
    for chain in chains:
        for stage_row in stage_timeline(chain, config, now=moment):
            source = stage_row.source
            first_row.setdefault(chain.bag_no, len(rows) + 2)  # +2：表头占第 1 行
            rows.append(
                [
                    chain.bag_no,
                    stage_row.seq,
                    stage_row.stage,
                    stage_row.role,
                    stage_row.dept,
                    stage_row.staff_id,
                    stage_row.start_text(),
                    stage_row.end_text(),
                    stage_row.duration_text(),
                    stage_row.deadline_minutes,
                    stage_row.timeout_text(),
                    stage_row.completeness,
                    stage_row.verdict,
                    stage_row.basis_anchor,
                    source.kind,
                    source.label,
                    source.row_text,
                    source.field_label,
                    source.resource,
                    stage_row.config_version,
                    stage_row.note,
                ]
            )
    return headers, rows, first_row


def build_verdict_rows(
    chains: Sequence[BagChain],
    config: StageConfig,
    *,
    now: datetime | None = None,
) -> tuple[list[str], list[list[Any]]]:
    """判定与依据表：每条判定 / 拒判一行。"""
    headers = [
        "袋号",
        "判定",
        "规则编号",
        "环节",
        "依据原文锚点",
        "来源类型",
        "来源坐标",
        "来源行号",
        "来源字段",
        "来源资源",
        "说明",
        "拒判理由类别",
        "处置建议",
    ]
    rows: list[list[Any]] = []
    for chain in chains:
        assessment = assess(chain, config)
        verdict = assessment.verdict
        refusal = assessment.refusal
        if verdict is None and refusal is None:
            continue
        source = _source_coord(chain)
        if verdict is not None:
            rows.append(
                [
                    chain.bag_no,
                    verdict.verdict,
                    verdict.rule_id,
                    verdict.stage,
                    verdict.basis_anchor,
                    source.kind,
                    source.label,
                    source.row_text,
                    source.field_label,
                    source.resource,
                    verdict.detail,
                    "",
                    "由责任科室补齐缺项后重新审核",
                ]
            )
        if refusal is not None:
            rows.append(
                [
                    chain.bag_no,
                    "（拒判）",
                    refusal.rule_id,
                    "",
                    refusal.source_anchor,
                    source.kind,
                    source.label,
                    source.row_text,
                    FIELD_LABELS.get(refusal.field_path, refusal.field_path),
                    source.resource,
                    refusal.reason,
                    refusal.reason_class,
                    "转人工核对，系统不替人下结论",
                ]
            )
    return headers, rows


# ---------------------------------------------------------------------------
# 导出
# ---------------------------------------------------------------------------


def build_rejection_rows(
    rejections: Sequence[Mapping[str, Any]],
) -> tuple[list[str], list[list[Any]]]:
    """准入拒收附页：每条拒收一行。

    被拒的申请**没进链**——但它仍然是这个月的临床用血。医务科问「这条为什么
    没进来」时，底稿里能直接看到拒收依据、当时的在途数与上限，不必再回头
    查另一本台账。

    台账是**只增不改**的凭据，这里只读不改。
    """
    headers = [
        "拒收编号",
        "拒收时间",
        "袋号",
        "申请单号",
        "申请科室",
        "优先级",
        "急救",
        "错误码",
        "拒绝原因",
        "拒收依据",
        "当时在途数",
        "当时急救在途数",
        "当时在途上限",
        "常规承接能力",
        "口径版本",
    ]
    rows: list[list[Any]] = []
    for item in rejections:
        rows.append(
            [
                item.get("rejection_no", ""),
                item.get("at", ""),
                item.get("bag_no", ""),
                item.get("request_no", ""),
                item.get("requesting_dept", ""),
                item.get("priority", ""),
                "是" if item.get("emergency") else "否",
                item.get("code", ""),
                item.get("reason", ""),
                item.get("basis", ""),
                item.get("in_flight", ""),
                item.get("emergency_in_flight", ""),
                item.get("limit", ""),
                item.get("capacity", ""),
                item.get("policy_version", ""),
            ]
        )
    return headers, rows


@dataclass(frozen=True)
class ExportSummary:
    """一次导出的运行摘要。"""

    out_path: str
    bags: int = 0
    main_rows: int = 0
    detail_rows: int = 0
    verdict_rows: int = 0
    rejection_rows: int = 0
    exported_at: str = ""
    config_version: str = ""
    source_label: str = ""
    sheets: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "out_path": self.out_path,
            "bags": self.bags,
            "main_rows": self.main_rows,
            "detail_rows": self.detail_rows,
            "verdict_rows": self.verdict_rows,
            "rejection_rows": self.rejection_rows,
            "exported_at": self.exported_at,
            "config_version": self.config_version,
            "source_label": self.source_label,
            "sheets": list(self.sheets),
        }


def _source_link(
    source: SourceCoord,
    *,
    source_path: Path | str | None,
    fhir_base_url: str = "",
) -> str:
    """原始记录的可点开链接（点不到就返回空串，不给死链）。"""
    if source_path:
        return Path(source_path).resolve().as_uri()
    if fhir_base_url and source.resource:
        return f"{fhir_base_url.rstrip('/')}/{source.resource}"
    return ""


def export_audit_records(
    chains: Sequence[BagChain],
    out_path: Path | str,
    *,
    now: datetime | None = None,
    config: StageConfig | None = None,
    source_label: str = "",
    source_path: Path | str | None = None,
    fhir_base_url: str = "",
    include_drill: bool = False,
    rejections: Sequence[Mapping[str, Any]] = (),
) -> ExportSummary:
    """导出《临床用血审核记录》xlsx。

    * **默认排除演练袋次**——演练记录不是真实用血单，不该出现在审核底稿里；
      要看演练现场时显式打开 ``include_drill``。
    * 每一格的值过脱敏器再落盘，导出物里没有患者姓名与住院号。
    * 主表袋号与明细表来源坐标落**真超链接**：点得回去。
    * ``rejections`` 非空时多带一张「准入拒收」附页：被拒的申请没进链，但它
      仍然是这个月的临床用血，医务科问「这条为什么没进来」时底稿里就有答案。
    """
    moment = now or datetime.now()
    stage_config = config or load_stage_config()

    selected = [
        chain
        for chain in chains
        if include_drill
        or not is_drill_record(
            {"bag_no": chain.bag_no, "source_kind": chain.source_kind}
        )
    ]

    main_headers, main_rows = build_main_rows(selected, stage_config, now=moment)
    detail_headers, detail_rows, first_detail_row = build_detail_rows(
        selected, stage_config, now=moment
    )
    verdict_headers, verdict_rows = build_verdict_rows(
        selected, stage_config, now=moment
    )
    rejection_headers, rejection_rows = build_rejection_rows(rejections)

    hyperlinks: dict[tuple[str, int, int], str] = {}

    # 主表袋号 → 该袋的环节明细首行（跳进明细看九环节）
    for offset, chain in enumerate(selected):
        row_no = offset + 2  # 表头占第 1 行
        target_row = first_detail_row.get(chain.bag_no)
        if target_row:
            hyperlinks[(MAIN_SHEET_TITLE, row_no, 2)] = (
                f"#'{DETAIL_SHEET_TITLE}'!A{target_row}"
            )

    # 明细表来源坐标 → 原始记录（投递表文件 / FHIR 资源）
    source_link = _source_link(
        _source_coord(selected[0]) if selected else SourceCoord(),
        source_path=source_path,
        fhir_base_url=fhir_base_url,
    )
    if source_link:
        for offset, _row in enumerate(detail_rows):
            row_no = offset + 2
            hyperlinks[(DETAIL_SHEET_TITLE, row_no, 16)] = source_link

    target = Path(out_path)
    write_redacted_xlsx(
        target,
        [
            (MAIN_SHEET_TITLE, main_headers, main_rows),
            (DETAIL_SHEET_TITLE, detail_headers, detail_rows),
            (VERDICT_SHEET_TITLE, verdict_headers, verdict_rows),
        ]
        + (
            [(REJECTION_SHEET_TITLE, rejection_headers, rejection_rows)]
            if rejection_rows
            else []
        ),
        hyperlinks=hyperlinks,
        column_widths={
            (MAIN_SHEET_TITLE, 2): 22,
            (MAIN_SHEET_TITLE, 3): 20,
            (MAIN_SHEET_TITLE, 4): 14,
            (DETAIL_SHEET_TITLE, 1): 22,
            (DETAIL_SHEET_TITLE, 3): 20,
            (DETAIL_SHEET_TITLE, 14): 42,
            (DETAIL_SHEET_TITLE, 16): 26,
            (VERDICT_SHEET_TITLE, 1): 22,
            (VERDICT_SHEET_TITLE, 5): 42,
            (REJECTION_SHEET_TITLE, 1): 22,
            (REJECTION_SHEET_TITLE, 9): 40,
            (REJECTION_SHEET_TITLE, 10): 46,
        },
    )

    return ExportSummary(
        out_path=str(target),
        bags=len(selected),
        main_rows=len(main_rows),
        detail_rows=len(detail_rows),
        verdict_rows=len(verdict_rows),
        rejection_rows=len(rejection_rows),
        exported_at=moment.strftime("%Y-%m-%d %H:%M:%S"),
        config_version=stage_config.version,
        source_label=source_label,
        sheets=(MAIN_SHEET_TITLE, DETAIL_SHEET_TITLE, VERDICT_SHEET_TITLE)
        + ((REJECTION_SHEET_TITLE,) if rejection_rows else ()),
    )
