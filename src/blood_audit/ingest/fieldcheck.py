"""字段级必填校验与缺失诊断：现场只说「导入失败」是不够的。

受理层拿到一张投递表、一组视图行或一个 FHIR Bundle 之后，真正要回答的是
**三件具体的事**，而不是一句「这批数据有问题」：

1. **缺列** —— 这一栏这个来源**根本没有**（床旁表本就不带「适应证判断签字」，
   那是临床侧系统的事；说成「没填」会变成天天响的假警报）；
2. **值空** —— 栏在，但这一格没填；
3. **类型不符** —— 栏在、值也在，但写法不对（``2026/1/3`` 不是 ISO8601 时间）。

还有第四件常被忽略的：**单位**。容量的单位是 ml 还是 L，栏名里写没写清楚，
决定了这一栏填的是 200 还是 2000——单位不明就报出来，别让人自己猜。

**按环节归集，不逐字段刷屏**：一条链九个环节、二十来个必填项，全缺就是二十来
条错误刷到审核岗眼前，没人看。这里按**环节**归集：一环缺几项就归成一条，
字段细节挂在下面——「配血：血型ABO、容量(ml)（值空）」一句话能看完。

**这一层不产出判定结论**：漏环 / 缺知情同意是判定内核（:mod:`blood_audit.chain.
rules`）的事，那里有制度依据与人工确认点。本层只回答「数据本身齐不齐、
哪一格不对」，**并解释判定内核为什么这么判**——两层的口径必须一致，
:mod:`blood_audit.chain.rules` 里每个环节的必填项都是本层必填集的子集
（回归测试守着这件事）。

**错误对象统一**：每条诊断都能落成
:class:`~blood_audit.errors.IngestError`——带**袋号**（能解析出来时）、字段路径、
期望形态、实际值回显与来源坐标（FHIR 资源 id / 视图列名 / 投递表行号）。
这与源产品统一报文编解码层的错误口径一致：**错误要带类型名与值回显**，
只回一句「导入失败」，现场根本不知道错在哪一行。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

from ..errors import IngestError
from ..models import BagChain

__all__ = [
    "CODE_COLUMN_ABSENT",
    "CODE_REQUIRED_MISSING",
    "CODE_TYPE_MISMATCH",
    "CODE_UNIT_MISSING",
    "CODE_VALUE_EMPTY",
    "FIELD_SPECS",
    "STAGE_REQUIRED_FIELDS",
    "FieldGap",
    "FieldSpec",
    "SourceLayout",
    "StageGap",
    "ValidationReport",
    "layout_from_chain",
    "validate_chain",
    "validate_chains",
]

#: 该来源没有这一列（这一环不由本来源作证）
CODE_COLUMN_ABSENT = "E_FIELD_COLUMN_ABSENT"
#: 类型不符（期望 ISO8601 时间，实得 2026/1/3）
CODE_TYPE_MISMATCH = "E_FIELD_TYPE_MISMATCH"
#: 必填字段这一格是空的
CODE_VALUE_EMPTY = "E_FIELD_VALUE_EMPTY"
#: 带单位的字段没标明单位
CODE_UNIT_MISSING = "E_FIELD_UNIT_MISSING"
#: 某一环节的必填项没齐（**按环节归集**的那一条）
CODE_REQUIRED_MISSING = "E_FIELD_REQUIRED_MISSING"


@dataclass(frozen=True)
class FieldSpec:
    """一个字段的规格：叫什么、什么形态、什么单位。"""

    name: str
    label: str
    kind: str  # text / timestamp / number / boolean
    unit: str = ""
    expected: str = ""

    @property
    def expected_text(self) -> str:
        """人读的期望形态（错误文案里直接念给现场听）。"""
        if self.expected:
            return self.expected
        if self.kind == "timestamp":
            return "ISO8601 时间 YYYY-MM-DD HH:MM"
        if self.kind == "number":
            return f"整数（{self.unit}）" if self.unit else "整数"
        if self.kind == "boolean":
            return "是 / 否"
        return "文本"


#: 受理层要盯的字段规格（规范字段名 → 规格）。
#:
#: 这里只登记**有形态要求**的字段（时间、数值、布尔、带单位的）；纯文本字段
#: 只登记一个规格，期望形态是「文本」。
FIELD_SPECS: dict[str, FieldSpec] = {
    "bag_no": FieldSpec("bag_no", "袋号", "text"),
    "request_no": FieldSpec("request_no", "申请单号", "text"),
    "requesting_dept": FieldSpec("requesting_dept", "申请科室", "text"),
    "abo": FieldSpec("abo", "血型ABO", "text"),
    "rhd": FieldSpec("rhd", "血型RhD", "text"),
    "volume_ml": FieldSpec(
        "volume_ml", "容量(ml)", "number", unit="ml", expected="整数（ml）"
    ),
    "crossmatch_result": FieldSpec("crossmatch_result", "配血结果", "text"),
    "issued_at": FieldSpec("issued_at", "发血时间", "timestamp"),
    "issued_by": FieldSpec("issued_by", "发血人", "text"),
    "consent_signed_at": FieldSpec("consent_signed_at", "知情同意签署时间", "timestamp"),
    "consent_signed_by": FieldSpec("consent_signed_by", "知情同意签署人", "text"),
    "indication_approved_by": FieldSpec("indication_approved_by", "适应证判断签字", "text"),
    "indication_approved_at": FieldSpec("indication_approved_at", "适应证判断时间", "timestamp"),
    "procedure_started_at": FieldSpec("procedure_started_at", "输血开始时间", "timestamp"),
    "procedure_ended_at": FieldSpec("procedure_ended_at", "输血结束时间", "timestamp"),
    "procedure_performed_by": FieldSpec("procedure_performed_by", "输血执行人", "text"),
    "post_management_at": FieldSpec("post_management_at", "输后管理时间", "timestamp"),
    "post_management_by": FieldSpec("post_management_by", "输后管理人", "text"),
}

#: 环节 → 该环节的必填字段（**受理层口径**，按环节归集用）。
#:
#: 环节名与 :mod:`blood_audit.chain.stages` 的九环节一致（配置里的 ``stage``），
#: 因此诊断出来的「这一环缺什么」能直接和判定内核的落点对上。
#:
#: 口径说明：
#:
#: * **袋号 / 申请单号 / 申请科室**归「用血申请」——没有它们就认不出这是哪一袋；
#: * **ABO / RhD / 配血结果**归「配血」——配血不做血型就等于没做；
#: * **容量**归「取血发血」——发出去的血是多少毫升要落得住；
#: * **输血起止**归「临床输血」；
#: * 「输血中观察」不在这里：观察条目（输注速度 / 患者反应 / 血压）是**逐条**
#:   的记录，不是袋链字段，另由判定内核按环节配置查。
STAGE_REQUIRED_FIELDS: dict[str, tuple[str, ...]] = {
    "用血申请": ("bag_no", "request_no", "requesting_dept"),
    "输血治疗知情同意": ("consent_signed_at", "consent_signed_by"),
    "适应证判断": ("indication_approved_by", "indication_approved_at"),
    "配血": ("abo", "rhd", "crossmatch_result"),
    "取血发血": ("issued_at", "issued_by", "volume_ml"),
    "临床输血": ("procedure_started_at", "procedure_ended_at"),
    "输血中观察": (),
    "输血后管理": ("post_management_at", "post_management_by"),
    "临床用血审核": (),
}


@dataclass(frozen=True)
class SourceLayout:
    """一个来源**实际提供了什么**。

    * ``present`` —— 来源里存在的规范字段名（列在不在、扩展在不在）。
      不在里面的字段不是「没填」，是「这一栏这个来源没有」；
    * ``coordinates`` —— 规范字段名 → 来源坐标（视图列 / 资源 id / 栏名），
      报错时用它指回原始记录；
    * ``units`` —— 规范字段名 → 来源**声明**的单位（栏名里写了 ml 才算数）。
    """

    kind: str
    label: str
    present: frozenset[str] = frozenset()
    coordinates: Mapping[str, str] = field(default_factory=dict)
    units: Mapping[str, str] = field(default_factory=dict)
    config_version: str = ""

    def coordinate(self, name: str) -> str:
        return self.coordinates.get(name, self.label)


@dataclass(frozen=True)
class FieldGap:
    """一条字段级诊断。"""

    field: str
    label: str
    code: str
    stage: str
    field_path: str
    expected: str
    value: Any
    source: str
    severity: str
    message: str

    def to_error(self, bag_no: str = "", target_type: str = "") -> IngestError:
        """落成统一错误对象（带袋号、字段路径、期望、值回显、来源）。"""
        return IngestError(
            self.message,
            code=self.code,
            field_path=self.field_path,
            value=self.value,
            expected=self.expected,
            target_type=target_type or None,
            source=self.source or None,
            bag_no=bag_no,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "field": self.field,
            "label": self.label,
            "code": self.code,
            "stage": self.stage,
            "field_path": self.field_path,
            "expected": self.expected,
            "value": self.value,
            "source": self.source,
            "severity": self.severity,
            "message": self.message,
        }


@dataclass(frozen=True)
class StageGap:
    """一个环节的缺项（**一条链一个环节一条**，字段细节挂在下面）。"""

    stage: str
    gaps: tuple[FieldGap, ...]

    @property
    def labels(self) -> tuple[str, ...]:
        return tuple(gap.label for gap in self.gaps)

    @property
    def blocking(self) -> bool:
        """有没有「这一格真的坏了」的问题（缺列只是来源不作证，不算）。"""
        return any(gap.severity == "error" for gap in self.gaps)

    @property
    def message(self) -> str:
        """人读的一句话：这一环缺哪几项、分别是什么毛病。"""
        parts = [f"{gap.label}（{gap.message}）" for gap in self.gaps]
        return f"「{self.stage}」缺 {len(self.gaps)} 项：" + "、".join(parts)


@dataclass(frozen=True)
class ValidationReport:
    """一条链的字段级诊断结果。"""

    bag_no: str
    source_kind: str
    gaps: tuple[FieldGap, ...] = ()
    stage_gaps: tuple[StageGap, ...] = ()

    @property
    def errors(self) -> list[IngestError]:
        """按环节归集后的错误对象（**一个环节一条**）。"""
        collected: list[IngestError] = []
        for stage_gap in self.stage_gaps:
            if not stage_gap.blocking:
                continue
            blocking = [gap for gap in stage_gap.gaps if gap.severity == "error"]
            error = IngestError(
                stage_gap.message,
                code=CODE_REQUIRED_MISSING,
                field_path=f"stage.{stage_gap.stage}",
                value="、".join(
                    f"{gap.label}={gap.value!r}" for gap in blocking
                ),
                expected="、".join(
                    FIELD_SPECS[gap.field].label
                    for gap in stage_gap.gaps
                    if gap.field in FIELD_SPECS
                )
                or stage_gap.stage,
                target_type=self.source_kind or None,
                source=stage_gap.gaps[0].source if stage_gap.gaps else None,
                bag_no=self.bag_no,
            )
            collected.append(error)
        return collected

    @property
    def error_codes(self) -> tuple[str, ...]:
        """本条链上出现过的全部字段级错误码（含环节归集那条）。"""
        codes = [gap.code for gap in self.gaps]
        codes.extend(error.code for error in self.errors)
        return tuple(dict.fromkeys(codes))

    @property
    def has_blocking(self) -> bool:
        return any(stage_gap.blocking for stage_gap in self.stage_gaps)

    def gaps_of(self, code: str) -> tuple[FieldGap, ...]:
        return tuple(gap for gap in self.gaps if gap.code == code)

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "source_kind": self.source_kind,
            "has_blocking": self.has_blocking,
            "error_codes": list(self.error_codes),
            "gaps": [gap.to_dict() for gap in self.gaps],
            "stage_gaps": [
                {
                    "stage": stage_gap.stage,
                    "blocking": stage_gap.blocking,
                    "message": stage_gap.message,
                    "labels": list(stage_gap.labels),
                    "gaps": [gap.to_dict() for gap in stage_gap.gaps],
                }
                for stage_gap in self.stage_gaps
            ],
        }


def layout_from_chain(chain: BagChain, *, kind: str = "", label: str = "") -> SourceLayout:
    """从袋链本身推一份来源版图（**兜底用**）。

    ``chain.covered_fields`` 就是「这个来源能作证哪些规范字段」——三种取数形态
    都已经登记好了。覆盖范围为空时按**完整袋链**处理（九环节都可查）。
    """
    present = chain.covered_fields or frozenset()
    coordinates = {
        name: f"第 {row} 行" for name, row in chain.field_rows.items()
    }
    return SourceLayout(
        kind=kind or chain.source_kind or "unknown",
        label=label or (chain.source_kind or "来源"),
        present=present,
        coordinates=coordinates,
    )


def _valued_fields(chain: BagChain) -> set[str]:
    """这一条链上**填了值**的字段（原值非空才算）。"""
    return {
        name
        for name, raw in chain.fields_raw.items()
        if str(raw or "").strip()
    }


def validate_chain(
    chain: BagChain,
    *,
    layout: SourceLayout | None = None,
    stages: Mapping[str, tuple[str, ...]] | None = None,
) -> ValidationReport:
    """查一条链的字段齐备性。

    参数
    ----
    chain:
        已归一化的袋链。
    layout:
        来源版图（哪些栏在、坐标、单位）。省略时从袋链自身推一份。
    stages:
        环节必填集。省略时用 :data:`STAGE_REQUIRED_FIELDS`。
    """
    source = layout or layout_from_chain(chain)
    required = stages if stages is not None else STAGE_REQUIRED_FIELDS
    valued = _valued_fields(chain)
    # 「这个来源能作证哪些字段」以**袋链自己登记的覆盖范围**为准——那是受理
    # 层落链时按资源/列算出来的，比来源级版图更贴这一条链（同一个 Bundle 里
    # 别袋的资源不作证这一袋）。袋链没登记时才退回来源版图。
    present = chain.covered_fields or source.present or frozenset()

    gaps: list[FieldGap] = []
    by_stage: dict[str, list[FieldGap]] = {}

    for stage, names in required.items():
        for name in names:
            spec = FIELD_SPECS.get(name)
            if spec is None:  # pragma: no cover - 词表与必填集不同步时的护栏
                continue
            gap = _check_field(chain, source, stage, name, spec, valued, present)
            if gap is None:
                continue
            gaps.append(gap)
            by_stage.setdefault(stage, []).append(gap)

    stage_gaps = tuple(
        StageGap(stage=stage, gaps=tuple(items))
        for stage, items in by_stage.items()
    )
    return ValidationReport(
        bag_no=chain.bag_no,
        source_kind=source.kind or chain.source_kind or "",
        gaps=tuple(gaps),
        stage_gaps=stage_gaps,
    )


def _check_field(
    chain: BagChain,
    source: SourceLayout,
    stage: str,
    name: str,
    spec: FieldSpec,
    valued: set[str],
    present: frozenset[str],
) -> FieldGap | None:
    """查一个字段，返回诊断（没问题就返回 None）。"""
    row = chain.field_rows.get(name)
    if row is None and chain.source_rows:
        # 这一格是空的，适配器没记行号 → 退回这一袋的第一行（袋级字段所在行）
        row = chain.source_rows[0]
    coordinate = source.coordinate(name)

    # ① 这一栏这个来源根本没有 → 缺列（warn：这一环不由本来源作证）
    if present and name not in present:
        return FieldGap(
            field=name,
            label=spec.label,
            code=CODE_COLUMN_ABSENT,
            stage=stage,
            field_path=f"header.{name}",
            expected=spec.label,
            value="",
            source=coordinate or source.label,
            severity="warn",
            message="该来源没有这一列",
        )

    # ② 栏在但没填 → 值空（error）
    if name not in valued:
        return FieldGap(
            field=name,
            label=spec.label,
            code=CODE_VALUE_EMPTY,
            stage=stage,
            field_path=f"rows[{row}].{name}" if row else f"bag.{name}",
            expected=spec.expected_text,
            value=chain.fields_raw.get(name, ""),
            source=coordinate or source.label,
            severity="error",
            message="这一格没填",
        )

    # ③ 填了但解析不出来 → 类型不符（error）
    if name in chain.fields_raw and name not in chain.fields:
        raw = chain.fields_raw.get(name, "")
        return FieldGap(
            field=name,
            label=spec.label,
            code=CODE_TYPE_MISMATCH,
            stage=stage,
            field_path=f"rows[{row}].{name}" if row else f"bag.{name}",
            expected=spec.expected_text,
            value=raw,
            source=coordinate or source.label,
            severity="error",
            message=f"期望 {spec.expected_text}，实得 {raw!r}",
        )

    # ④ 带单位的字段，单位没标明 → 单位缺失（error）
    if spec.unit and not _unit_declared(source, name, spec):
        return FieldGap(
            field=name,
            label=spec.label,
            code=CODE_UNIT_MISSING,
            stage=stage,
            field_path=f"unit.{name}",
            expected=f"单位 {spec.unit}",
            value=chain.fields_raw.get(name, ""),
            source=coordinate or source.label,
            severity="error",
            message=f"单位没标明，期望 {spec.unit}",
        )

    return None


def _unit_declared(source: SourceLayout, name: str, spec: FieldSpec) -> bool:
    """来源有没有把这个字段的单位说清楚。"""
    declared = str(source.units.get(name, "")).strip().lower()
    if declared:
        return spec.unit.lower() in declared
    return False


def validate_chains(
    chains: Iterable[BagChain],
    *,
    layout: SourceLayout | None = None,
) -> list[ValidationReport]:
    """查一批链（同一来源共用一份版图）。"""
    return [validate_chain(chain, layout=layout) for chain in chains]
