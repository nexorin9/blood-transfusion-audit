"""环节状态机：九环节配置 · 11 状态迁移 · 必审与确认点 · 幂等键 · 作废与不良反应分支。

一条袋链在屏上从「申请」走到「已闭环」，中间**九个环节**由
``stages.yaml`` 定义（版本化配置，本院增减走配置不改码）。本模块管的是
**这条链能不能这么走**：

1. **迁移合法性**：11 个状态之间的迁移表写死在这里。往回走、跨两环硬跳、
   终态再推进——一律被拒，返回固定错误码（``E_ILLEGAL_TRANSITION``），
   **不静默忽略**。静默忽略等于把一条断链当成正常链往下走。
2. **必审与确认点**：``required`` 且 ``allow_skip=false`` 的环节**不可跳**；
   允许跳的环节跳过时必须留痕（理由 + 审批人），留痕不全链**停在待确认**，
   不自动放行。两处院内人工确认点（输血治疗知情同意签署、适应证判断医师
   签字）缺任一，链停在待确认——**不自动代签、不自动放行**。
3. **幂等键**：床旁网络不好就会重发。回传幂等键 = ``袋号 + 环节序号``，
   发血幂等键 = ``袋号 + 发血事件号``。命中键**只登记一次**，重复事实记进
   事件链（不是丢弃）；同袋二次发血被唯一键**拒绝并留痕**。
4. **两条分支**：作废分支（撤销未发血的申请、误发袋次作废后链不再推进）与
   不良反应分支（链上出现不良反应强制开处置分支，未填处置记录分支不关闭）。

**链上不做临床判断**：本模块只管「环能不能跳、时间对不对得上、谁该负责」，
不输出诊断或治疗建议，不对适应证的临床合理性下结论（R9 不可判定）。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Mapping

from ..models import BagChain, EventRecord, ResponsibleParty, StageNode, StageState
from .branches import (
    ADVERSE_REPORT_DEPT,
    adverse_record,
    adverse_record_complete,
    chain_dispensed,
    classify_void_kind,
    merge_adverse_record,
    missing_adverse_fields,
    resolve_void_kind,
    void_kind_label,
)
from .errors import ChainTransitionError
from .idempotency import (
    CONFLICT_CODE,
    KIND_DISPENSE,
    KIND_SKIP,
    KIND_STAGE,
    REGISTRY_KEY,
    STATUS_CONFLICT,
    IdempotencyDecision,
    IdempotencyRegistry,
    dispense_key,
    stage_content,
    stage_key,
)

__all__ = [
    "BASIS_CONFIRMED",
    "BASIS_PENDING",
    "CHAIN_ERROR_CODES",
    "DEFAULT_BASELINE_PATH",
    "DEFAULT_STAGES_PATH",
    "EVENT_ADVERSE_CLOSED",
    "EVENT_ADVERSE_DISPOSITION_RECORDED",
    "EVENT_ADVERSE_HELD",
    "EVENT_ADVERSE_OPENED",
    "EVENT_ADVERSE_REPORTED",
    "EVENT_AMBIGUITY_DETECTED",
    "EVENT_DISPENSE_REJECTED",
    "EVENT_DISPENSE_RECORDED",
    "EVENT_IDEMPOTENCY_CONFLICT",
    "EVENT_IDEMPOTENCY_RESOLVED",
    "EVENT_STAGE_ADVANCED",
    "EVENT_STAGE_DUPLICATE",
    "EVENT_STAGE_HELD",
    "EVENT_STAGE_SKIPPED",
    "EVENT_VOIDED",
    "EVENT_VOID_REJECTED",
    "ORIGIN_HOSPITAL_LOCAL",
    "ORIGIN_INSTITUTIONAL",
    "STATUS_ADVANCED",
    "STATUS_DUPLICATE",
    "STATUS_HELD",
    "Ambiguity",
    "AdvanceOutcome",
    "BaselineConfig",
    "BaselineStage",
    "ChainMachine",
    "ChainTransitionError",
    "DispenseOutcome",
    "IdempotencyDecision",
    "RemovedStage",
    "StageConfig",
    "StageSpec",
    "TRANSITIONS",
    "duplicate_count",
    "load_baseline",
    "load_stage_config",
    "transition_targets",
]

#: 环节配置（九环节清单）的默认位置
DEFAULT_STAGES_PATH = Path(__file__).parent / "stages.yaml"

#: 制度基线（环节底账）的默认位置——**不可随院内口径改动**
DEFAULT_BASELINE_PATH = Path(__file__).parent / "stages.base.yaml"

#: 环节来源：制度环节
ORIGIN_INSTITUTIONAL = "institutional"
#: 环节来源：**本院自增环节**（不在制度基线里，依据待补）
ORIGIN_HOSPITAL_LOCAL = "hospital-local"
#: 合法环节来源
STAGE_ORIGINS: frozenset[str] = frozenset({ORIGIN_INSTITUTIONAL, ORIGIN_HOSPITAL_LOCAL})

#: 依据状态：依据已核
BASIS_CONFIRMED = "confirmed"
#: 依据状态：**依据待补**
BASIS_PENDING = "pending"
#: 合法依据状态
BASIS_STATUSES: frozenset[str] = frozenset({BASIS_CONFIRMED, BASIS_PENDING})

# —— 事件类型（写进事件链的 kind）——
EVENT_STAGE_ADVANCED = "chain.stage.advanced"
EVENT_STAGE_HELD = "chain.stage.held"
EVENT_STAGE_SKIPPED = "chain.stage.skipped"
EVENT_STAGE_DUPLICATE = "chain.stage.duplicate"
EVENT_DISPENSE_RECORDED = "chain.dispense.recorded"
EVENT_DISPENSE_REJECTED = "chain.dispense.rejected"
EVENT_VOIDED = "chain.voided"
#: 作废后仍有回传被拒——**拒绝的事实与原因留痕**（审核岗据此看见「作废之后
#: 还有人往这条链上回传」，那正是误发袋次还在床旁的信号）
EVENT_VOID_REJECTED = "chain.void.rejected"
EVENT_ADVERSE_OPENED = "chain.adverse.opened"
#: 不良反应已上报输血科（上报对象 / 上报时间 / 上报人一并落链）
EVENT_ADVERSE_REPORTED = "chain.adverse.reported"
#: 不良反应处置记录登记（发现时间 / 发现人 / 处置措施 / 处置时间 / 转归）
EVENT_ADVERSE_DISPOSITION_RECORDED = "chain.adverse.disposition.recorded"
#: 想关分支但处置记录没填齐——记下缺哪几样，分支不关闭
EVENT_ADVERSE_HELD = "chain.adverse.held"
EVENT_ADVERSE_CLOSED = "chain.adverse.closed"
EVENT_AMBIGUITY_DETECTED = "chain.ambiguity.detected"
#: 幂等内容冲突：同键两次回传内容对不上 → 挂起等人工裁定
EVENT_IDEMPOTENCY_CONFLICT = "chain.idempotency.conflict"
#: 幂等内容冲突已裁定 → 冲突解除
EVENT_IDEMPOTENCY_RESOLVED = "chain.idempotency.resolved"

# —— 结论状态 ——
STATUS_ADVANCED = "advanced"  # 环节推进成功
STATUS_HELD = "held"  # 停在待确认（缺确认点 / 跳环留痕不全 / 时序反转）
STATUS_DUPLICATE = "duplicate"  # 幂等命中：重复投递只登记一次

#: 状态迁移表：状态 → 允许迁移到的状态。
#:
#: 九环主线之外只开三条旁路：**不良反应处置中**（强制开、处置完续走）、
#: **已作废**（不可逆）与主线上的终态 **已闭环**。
TRANSITIONS: dict[StageState, tuple[StageState, ...]] = {
    StageState.REQUESTED: (
        StageState.PENDING_CONFIRM,
        StageState.ADVERSE_HANDLING,
        StageState.VOIDED,
    ),
    StageState.PENDING_CONFIRM: (
        StageState.APPROVED,
        StageState.ADVERSE_HANDLING,
        StageState.VOIDED,
    ),
    StageState.APPROVED: (
        StageState.CROSSMATCHED,
        StageState.ADVERSE_HANDLING,
        StageState.VOIDED,
    ),
    StageState.CROSSMATCHED: (
        StageState.DISPENSED,
        StageState.ADVERSE_HANDLING,
        StageState.VOIDED,
    ),
    StageState.DISPENSED: (
        StageState.TRANSFUSED,
        StageState.ADVERSE_HANDLING,
        StageState.VOIDED,
    ),
    StageState.TRANSFUSED: (
        StageState.OBSERVED,
        StageState.ADVERSE_HANDLING,
        StageState.VOIDED,
    ),
    StageState.OBSERVED: (
        StageState.POST_MANAGED,
        StageState.ADVERSE_HANDLING,
        StageState.VOIDED,
    ),
    StageState.POST_MANAGED: (
        StageState.CLOSED,
        StageState.ADVERSE_HANDLING,
        StageState.VOIDED,
    ),
    StageState.ADVERSE_HANDLING: (
        StageState.POST_MANAGED,
        StageState.VOIDED,
    ),
    StageState.CLOSED: (),
    StageState.VOIDED: (),
}

#: 状态机层的固定错误码（码不随文案变；前端、导出物、导出错误码表引用同一张表）
CHAIN_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_CHAIN_CONFIG_INVALID": {
        "含义": "环节配置非法（序号跳号、时限非正、状态不认识、确认点拼错）",
        "处置": "核对 chain/stages.yaml 的 seq / deadline_minutes / state / confirmation_point 四处配置",
    },
    "E_ILLEGAL_TRANSITION": {
        "含义": "环节迁移不合法（往回走、跨环硬跳、终态再推进）",
        "处置": "按九环节顺序补齐缺失环节；确需跳环走跳环留痕（理由 + 审批人）",
    },
    "E_SKIP_FORBIDDEN": {
        "含义": "该环节是必审环节，不允许跳",
        "处置": "补齐该环节记录；本院口径确需豁免时改 stages.yaml 并升版本号",
    },
    "E_SKIP_TRACE_MISSING": {
        "含义": "跳环留痕不全（缺跳过理由或缺审批人）",
        "处置": "补上理由与审批人后重新提交；链已停在待确认，未放行后续环节",
    },
    "E_CONFIRMATION_MISSING": {
        "含义": "院内人工确认点缺失（知情同意签署 / 适应证判断医师签字）",
        "处置": "由医务人员本人签署或签字；系统不代签、不自动放行后续环节",
    },
    "E_STAGE_ORDER_INVERTED": {
        "含义": "环节时间序反转（后一环的时点早于前一环）",
        "处置": "核对本环节与上一环的原始记录时间，更正后重新提交",
    },
    "E_DUPLICATE_DISPENSE": {
        "含义": "同一袋号第二条发血事件（一袋两发），被唯一键拒绝",
        "处置": "由输血科核对这袋血到底发给了谁；拒绝事实已留痕，链不自动推进",
    },
    "E_CHAIN_VOIDED": {
        "含义": "链已作废，不可再推进",
        "处置": "作废不可逆；若属误作废，另起新袋次并写明原因",
    },
    "E_VOID_KIND_UNKNOWN": {
        "含义": "作废类别不认识",
        "处置": "只允许「撤销未发血的申请」与「误发袋次作废」两类",
    },
    "E_VOID_DISPENSED": {
        "含义": "链已发血，不能按「撤销未发血的申请」作废",
        "处置": "改用「误发袋次作废」，写明误发原因与召回情况",
    },
    "E_VOID_KIND_MISMATCH": {
        "含义": "链还没发血，谈不上「误发」",
        "处置": "改用「撤销未发血的申请」作废",
    },
    "E_VOID_AFTER_CLOSED": {
        "含义": "链已闭环，审核底稿已出，不能再作废",
        "处置": "底稿已归档；确有记录错误由医务科走更正流程，不在链上抹除",
    },
    "E_VOID_AFTER_TRANSFUSION": {
        "含义": "血已输进患者，不能作废",
        "处置": "改走不良反应处置分支：开分支并登记处置记录",
    },
    "E_ADVERSE_OPEN": {
        "含义": "不良反应处置分支未关闭，常规环节暂停",
        "处置": "先补齐不良反应处置记录（措施 + 时间 + 转归）再继续主链",
    },
    "E_ADVERSE_NOT_HANDLED": {
        "含义": "不良反应处置记录未填齐，分支不关闭",
        "处置": "按报错里的缺项清单补齐（发现时间 / 发现人 / 处置措施 / 处置时间 / 转归）",
    },
    "E_AMBIGUOUS_REQUEST_BINDING": {
        "含义": "同一袋号对应两条用血申请，申请单号与袋号绑定不唯一",
        "处置": "由输血科裁定这条袋次属于哪张申请单；系统不猜、不自动取一条",
    },
    "E_AMBIGUOUS_BAG_SPLIT": {
        "含义": "同一申请出两袋且无分单依据",
        "处置": "由输血科补分单依据（两袋号与去向）后裁定；系统不猜",
    },
    "E_PATIENT_REF_MISMATCH": {
        "含义": "同一袋次各段落的脱敏患者标识不一致（串单）",
        "处置": "由责任科室核对挂错的是哪一段记录，更正后重新回传",
    },
    CONFLICT_CODE: {
        "含义": "同一幂等键的两次回传内容对不上（漏改后重发，或发错了袋）",
        "处置": "挂起等责任科室裁定；裁定前链停在当前环节，系统不自动取任何一边",
    },
}


# 硬拒绝错误类 ChainTransitionError 已搬到 :mod:`blood_audit.chain.errors`：
# 旁路规则模块 :mod:`blood_audit.chain.branches` 也要抛同一种错误，留在本模块
# 就得反向 import，形成循环导入。本模块仍从 ``.errors`` 再导出一次，
# 老写法 ``from ...machine import ChainTransitionError`` 不受影响。


# ---------------------------------------------------------------------------
# 环节配置（版本化）
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RemovedStage:
    """本院**减掉**的一个环节的留痕。

    减环节必须写**理由**与**审批人**——没有理由的删除在装载时就被拒掉
    （制度上的必审环节尤其不许悄悄删）。留痕落在**本院这一版配置**里，
    制度基线本身不动：底账是制度的，删不得。
    """

    stage: str
    reason: str
    approved_by: str
    #: 在哪一版减掉的
    removed_in_version: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "stage": self.stage,
            "reason": self.reason,
            "approved_by": self.approved_by,
            "removed_in_version": self.removed_in_version,
        }


@dataclass(frozen=True)
class BaselineStage:
    """制度基线里的一个环节（只记「有这一环」与「是否必审」）。"""

    seq: int
    stage: str
    required: bool = True


@dataclass(frozen=True)
class BaselineConfig:
    """制度基线：临床用血审核要求有哪几个环节的底账。

    底账**不随院内口径改动**——本院增环节、减环节都只在 ``stages.yaml``
    那一侧留痕，底账用来比对「增了什么、减了什么」。
    """

    version: str
    effective_from: str
    basis: str
    stages: tuple[BaselineStage, ...]
    source_path: str = ""

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(item.stage for item in self.stages)

    def required_names(self) -> tuple[str, ...]:
        return tuple(item.stage for item in self.stages if item.required)

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "effective_from": self.effective_from,
            "basis": self.basis,
            "source_path": self.source_path,
            "stages": [
                {"seq": item.seq, "stage": item.stage, "required": item.required}
                for item in self.stages
            ],
        }


@dataclass(frozen=True)
class StageSpec:
    """一个环节的口径：谁负责、多久走完、能不能跳、缺了会怎样。"""

    seq: int
    stage: str
    state: StageState
    role: str
    dept_from: str
    dept: str
    deadline_minutes: int
    emergency_deadline_minutes: int
    required: bool
    allow_skip: bool
    confirmation_point: str
    missing_consequence: str
    basis: str
    time_field: str = ""
    end_time_field: str = ""
    #: 本环的必填观察项（输中观察用；其余环节为空）。**院内口径，依据待补**。
    required_observation_items: tuple[str, ...] = ()
    #: 环节来源：institutional（制度环节）/ hospital-local（**本院自增环节**）。
    #: 不在制度基线里的环节必须标 hospital-local，否则装载时拒收。
    origin: str = ORIGIN_INSTITUTIONAL
    #: 依据状态：confirmed（依据已核）/ pending（**依据待补**）。
    basis_status: str = BASIS_CONFIRMED
    #: 前置依赖：这些环节必须在本环**之前**完成（序号必须小于本环 seq）。
    depends_on: tuple[int, ...] = ()

    @property
    def is_hospital_local(self) -> bool:
        """本环是否本院自增（导出物上标「院内配置（依据待补）」）。"""
        return self.origin == ORIGIN_HOSPITAL_LOCAL

    def resolve_dept(self, chain: BagChain) -> str:
        """解析这一环该落到哪个科室（与路由表同一套取法）。"""
        if self.dept_from == "request_dept":
            return chain.request.requesting_dept
        return self.dept

    def anchor(self, version: str) -> str:
        """配置来源坐标：配置文件 + 版本 + 环节序号。

        事件锚点只存坐标、不存原始值——和受理层、路由层一个口径。
        """
        return f"stages.yaml#{version}/stages/seq={self.seq}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "stage": self.stage,
            "state": self.state.value,
            "role": self.role,
            "dept_from": self.dept_from,
            "dept": self.dept,
            "deadline_minutes": self.deadline_minutes,
            "emergency_deadline_minutes": self.emergency_deadline_minutes,
            "required": self.required,
            "allow_skip": self.allow_skip,
            "confirmation_point": self.confirmation_point,
            "missing_consequence": self.missing_consequence,
            "basis": self.basis,
            "time_field": self.time_field,
            "end_time_field": self.end_time_field,
            "required_observation_items": list(self.required_observation_items),
            "origin": self.origin,
            "basis_status": self.basis_status,
            "depends_on": list(self.depends_on),
        }


@dataclass(frozen=True)
class StageConfig:
    """版本化的九环节配置。

    ``version`` 随每次迁移记进事件链——事后能复核「当时是按哪一版口径判的」。
    """

    version: str
    effective_from: str
    basis: str
    stages: tuple[StageSpec, ...]
    source_path: str = ""
    #: 本版跟哪份制度基线比对增减
    baseline_version: str = ""
    #: 本院**减掉**的环节留痕（理由 + 审批人 + 在哪一版减的）
    removed_stages: tuple[RemovedStage, ...] = ()

    def by_seq(self, seq: int) -> StageSpec:
        for spec in self.stages:
            if spec.seq == seq:
                return spec
        raise ChainTransitionError(
            f"环节配置 {self.version} 里没有序号为 {seq} 的环节",
            code="E_CHAIN_CONFIG_INVALID",
            field_path=f"stages.seq={seq}",
            value=seq,
            source=self.source_path,
        )

    def by_stage(self, stage: str) -> StageSpec:
        for spec in self.stages:
            if spec.stage == stage:
                return spec
        raise ChainTransitionError(
            f"环节配置 {self.version} 里没有环节 {stage!r}",
            code="E_CHAIN_CONFIG_INVALID",
            field_path=f"stages.stage={stage}",
            value=stage,
            source=self.source_path,
        )

    @property
    def first(self) -> StageSpec:
        return self.stages[0]

    @property
    def last(self) -> StageSpec:
        return self.stages[-1]

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "effective_from": self.effective_from,
            "basis": self.basis,
            "source_path": self.source_path,
            "baseline_version": self.baseline_version,
            "removed_stages": [item.to_dict() for item in self.removed_stages],
            "stages": [spec.to_dict() for spec in self.stages],
        }


#: 合法的人工确认点
CONFIRMATION_POINTS: frozenset[str] = frozenset({"", "consent", "indication"})

#: 合法的责任科室取法
DEPT_SOURCES: frozenset[str] = frozenset({"request_dept", "fixed"})


def load_baseline(path: Path | str | None = None) -> BaselineConfig:
    """读制度基线（环节底账）。

    底账只有三件事：制度要求有哪几个环节、每一环是不是必审、依据是什么。
    **底账不随院内口径改动**——本院增减环节的留痕落在 ``stages.yaml`` 那一侧。
    """
    import yaml

    baseline_path = Path(path) if path else DEFAULT_BASELINE_PATH
    if not baseline_path.exists():
        raise ChainTransitionError(
            f"制度基线不存在：{baseline_path}",
            code="E_CHAIN_CONFIG_INVALID",
            field_path="baseline.file",
            value=str(baseline_path),
            source=str(baseline_path),
        )
    raw = yaml.safe_load(baseline_path.read_text(encoding="utf-8")) or {}
    version = str(raw.get("version") or "").strip()
    if not version:
        raise ChainTransitionError(
            "制度基线缺 version",
            code="E_CHAIN_CONFIG_INVALID",
            field_path="baseline.version",
            value=raw.get("version"),
            source=str(baseline_path),
        )
    entries = list(raw.get("stages") or [])
    if not entries:
        raise ChainTransitionError(
            "制度基线里一个环节都没有",
            code="E_CHAIN_CONFIG_INVALID",
            field_path="baseline.stages",
            value=[],
            source=str(baseline_path),
        )
    stages: list[BaselineStage] = []
    for index, item in enumerate(entries):
        where = f"baseline.stages[{index}]"
        seq = item.get("seq")
        stage = str(item.get("stage") or "").strip()
        if not isinstance(seq, int) or seq <= 0:
            raise ChainTransitionError(
                f"制度基线环节序号非法：{seq!r}",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.seq",
                value=seq,
                source=str(baseline_path),
            )
        if not stage:
            raise ChainTransitionError(
                f"制度基线第 {seq} 条缺 stage",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.stage",
                value=stage,
                source=str(baseline_path),
            )
        stages.append(
            BaselineStage(seq=seq, stage=stage, required=bool(item.get("required", True)))
        )
    names = [item.stage for item in stages]
    if len(set(names)) != len(names):
        raise ChainTransitionError(
            f"制度基线环节名重复：{names}",
            code="E_CHAIN_CONFIG_INVALID",
            field_path="baseline.stages.stage",
            value=names,
            source=str(baseline_path),
        )
    return BaselineConfig(
        version=version,
        effective_from=str(raw.get("effective_from") or ""),
        basis=str(raw.get("basis") or ""),
        stages=tuple(stages),
        source_path=str(baseline_path),
    )


def load_stage_config(
    path: Path | str | None = None,
    *,
    baseline: BaselineConfig | None = None,
    use_sibling_baseline: bool = True,
) -> StageConfig:
    """读并校验九环节配置。

    校验不通过一律抛 :class:`ChainTransitionError`（``E_CHAIN_CONFIG_INVALID``），
    **不静默按默认值继续跑**——环节口径错了，判定与时限全跟着错。

    校验分两层：

    1. **单表校验**：序号连续、时限为正、急救时限不大于常规时限、确认点合法、
       前置依赖序号必须小于本环（不得把后置环节设为前置环节的必审前置）。
    2. **增减校验**（拿到制度基线时）：不在基线里的环节必须标
       ``origin: hospital-local``（院内配置，依据待补）；基线里的环节不见了，
       必须在 ``removed_stages`` 里写明理由与审批人——**没有理由的删除不许
       发生**，制度上的必审环节尤其不许悄悄删。
    """
    import yaml

    config_path = Path(path) if path else DEFAULT_STAGES_PATH
    if not config_path.exists():
        raise ChainTransitionError(
            f"环节配置不存在：{config_path}",
            code="E_CHAIN_CONFIG_INVALID",
            field_path="stages.file",
            value=str(config_path),
            source=str(config_path),
        )
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    version = str(raw.get("version") or "").strip()
    if not version:
        raise ChainTransitionError(
            "环节配置缺 version",
            code="E_CHAIN_CONFIG_INVALID",
            field_path="stages.version",
            value=raw.get("version"),
            source=str(config_path),
        )
    entries = list(raw.get("stages") or [])
    if not entries:
        raise ChainTransitionError(
            "环节配置里一个环节都没有",
            code="E_CHAIN_CONFIG_INVALID",
            field_path="stages.stages",
            value=[],
            source=str(config_path),
        )

    specs: list[StageSpec] = []
    for index, item in enumerate(entries):
        where = f"stages.stages[{index}]"
        seq = item.get("seq")
        stage = str(item.get("stage") or "").strip()
        state_text = str(item.get("state") or "").strip()
        role = str(item.get("role") or "").strip()
        dept_from = str(item.get("dept_from") or "").strip()
        dept = str(item.get("dept") or "").strip()
        deadline = item.get("deadline_minutes")
        emergency = item.get("emergency_deadline_minutes")
        required = bool(item.get("required"))
        allow_skip = bool(item.get("allow_skip"))
        confirmation = str(item.get("confirmation_point") or "").strip()
        origin = str(item.get("origin") or ORIGIN_INSTITUTIONAL).strip()
        basis_status = str(item.get("basis_status") or BASIS_CONFIRMED).strip()
        basis = str(item.get("basis") or "").strip()
        depends_on_raw = item.get("depends_on") or []

        if not isinstance(seq, int) or seq <= 0:
            raise ChainTransitionError(
                f"环节序号非法：{seq!r}",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.seq",
                value=seq,
                source=str(config_path),
            )
        if not stage:
            raise ChainTransitionError(
                f"环节 {seq} 缺 stage",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.stage",
                value=stage,
                source=str(config_path),
            )
        if state_text not in StageState.values():
            raise ChainTransitionError(
                f"环节 {stage} 的状态 {state_text!r} 不在 11 状态里",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.state",
                value=state_text,
                source=str(config_path),
            )
        if not role:
            raise ChainTransitionError(
                f"环节 {stage} 缺 role",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.role",
                value=role,
                source=str(config_path),
            )
        if dept_from not in DEPT_SOURCES:
            raise ChainTransitionError(
                f"环节 {stage} 的 dept_from 取值 {dept_from!r} 不认识"
                "（只允许 request_dept 或 fixed）",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.dept_from",
                value=dept_from,
                source=str(config_path),
            )
        if dept_from == "fixed" and not dept:
            raise ChainTransitionError(
                f"环节 {stage} 的 dept_from=fixed，必须写死 dept",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.dept",
                value=dept,
                source=str(config_path),
            )
        if not isinstance(deadline, int) or deadline <= 0:
            raise ChainTransitionError(
                f"环节 {stage} 的时限必须是正整数分钟，实得 {deadline!r}",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.deadline_minutes",
                value=deadline,
                source=str(config_path),
            )
        if not isinstance(emergency, int) or emergency <= 0:
            raise ChainTransitionError(
                f"环节 {stage} 的急救时限必须是正整数分钟，实得 {emergency!r}",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.emergency_deadline_minutes",
                value=emergency,
                source=str(config_path),
            )
        if emergency > deadline:
            raise ChainTransitionError(
                f"环节 {stage} 的急救时限 {emergency} 不能大于常规时限 {deadline}",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.emergency_deadline_minutes",
                value=emergency,
                source=str(config_path),
            )
        if confirmation not in CONFIRMATION_POINTS:
            raise ChainTransitionError(
                f"环节 {stage} 的确认点 {confirmation!r} 不认识"
                "（只允许空、consent、indication）",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.confirmation_point",
                value=confirmation,
                source=str(config_path),
            )
        if origin not in STAGE_ORIGINS:
            raise ChainTransitionError(
                f"环节 {stage} 的 origin 取值 {origin!r} 不认识"
                f"（只允许 {ORIGIN_INSTITUTIONAL} 或 {ORIGIN_HOSPITAL_LOCAL}）",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.origin",
                value=origin,
                source=str(config_path),
            )
        if basis_status not in BASIS_STATUSES:
            raise ChainTransitionError(
                f"环节 {stage} 的 basis_status 取值 {basis_status!r} 不认识"
                f"（只允许 {BASIS_CONFIRMED} 或 {BASIS_PENDING}）",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.basis_status",
                value=basis_status,
                source=str(config_path),
            )
        if origin == ORIGIN_HOSPITAL_LOCAL and basis_status == BASIS_CONFIRMED and not basis:
            raise ChainTransitionError(
                f"院内增环节「{stage}」标了依据已核却没有依据文号："
                "要么补上本院依据，要么把 basis_status 改成 pending（依据待补）",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.basis",
                value=basis,
                source=str(config_path),
            )
        depends_on: list[int] = []
        if not isinstance(depends_on_raw, (list, tuple)):
            raise ChainTransitionError(
                f"环节 {stage} 的 depends_on 必须是序号列表，实得 {depends_on_raw!r}",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.depends_on",
                value=depends_on_raw,
                source=str(config_path),
            )
        for dep in depends_on_raw:
            if not isinstance(dep, int) or dep <= 0:
                raise ChainTransitionError(
                    f"环节 {stage} 的 depends_on 序号非法：{dep!r}",
                    code="E_CHAIN_CONFIG_INVALID",
                    field_path=f"{where}.depends_on",
                    value=dep,
                    source=str(config_path),
                )
            depends_on.append(dep)
        specs.append(
            StageSpec(
                seq=seq,
                stage=stage,
                state=StageState(state_text),
                role=role,
                dept_from=dept_from,
                dept=dept,
                deadline_minutes=deadline,
                emergency_deadline_minutes=emergency,
                required=required,
                allow_skip=allow_skip,
                confirmation_point=confirmation,
                missing_consequence=str(item.get("missing_consequence") or ""),
                basis=basis,
                time_field=str(item.get("time_field") or "").strip(),
                end_time_field=str(item.get("end_time_field") or "").strip(),
                required_observation_items=tuple(
                    str(item_name).strip()
                    for item_name in (item.get("required_observation_items") or ())
                    if str(item_name).strip()
                ),
                origin=origin,
                basis_status=basis_status,
                depends_on=tuple(depends_on),
            )
        )

    seqs = sorted(spec.seq for spec in specs)
    if len(set(seqs)) != len(seqs):
        raise ChainTransitionError(
            f"环节序号重复：{seqs}",
            code="E_CHAIN_CONFIG_INVALID",
            field_path="stages.stages.seq",
            value=seqs,
            source=str(config_path),
        )
    if seqs != list(range(1, len(seqs) + 1)):
        raise ChainTransitionError(
            f"环节序号必须从 1 连续排下去，实得 {seqs}",
            code="E_CHAIN_CONFIG_INVALID",
            field_path="stages.stages.seq",
            value=seqs,
            source=str(config_path),
        )
    specs.sort(key=lambda spec: spec.seq)

    # —— 减环节留痕：理由 + 审批人，一项都不能少 ——
    removed: list[RemovedStage] = []
    for index, item in enumerate(raw.get("removed_stages") or []):
        where = f"stages.removed_stages[{index}]"
        name = str(item.get("stage") or "").strip()
        reason = str(item.get("reason") or "").strip()
        approved_by = str(item.get("approved_by") or "").strip()
        if not name:
            raise ChainTransitionError(
                "removed_stages 里有一条没写环节名",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.stage",
                value=name,
                source=str(config_path),
            )
        if not reason:
            raise ChainTransitionError(
                f"减环节「{name}」必须写理由：没有理由的删除不予受理，"
                "请在 stages.yaml 的 removed_stages 里写明为什么本院不设这一环",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.reason",
                value=reason,
                source=str(config_path),
            )
        if not approved_by:
            raise ChainTransitionError(
                f"减环节「{name}」必须写审批人：留痕要能查到是谁批的",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"{where}.approved_by",
                value=approved_by,
                source=str(config_path),
            )
        removed.append(
            RemovedStage(
                stage=name,
                reason=reason,
                approved_by=approved_by,
                removed_in_version=str(item.get("removed_in_version") or version),
            )
        )

    # —— 前置依赖合法性：不得把后置环节设为前置环节的必审前置 ——
    known_seqs = {spec.seq for spec in specs}
    stage_by_seq = {spec.seq: spec for spec in specs}
    for spec in specs:
        for dep in spec.depends_on:
            if dep not in known_seqs:
                raise ChainTransitionError(
                    f"环节「{spec.stage}」依赖的前置环节序号 {dep} 在配置里不存在",
                    code="E_CHAIN_CONFIG_INVALID",
                    field_path=f"stages.stages[seq={spec.seq}].depends_on",
                    value=dep,
                    source=str(config_path),
                )
            if dep >= spec.seq:
                later = stage_by_seq[dep]
                raise ChainTransitionError(
                    f"环节「{spec.stage}」（第 {spec.seq} 环）把后置环节"
                    f"「{later.stage}」（第 {dep} 环）设成了必审前置，配置非法："
                    "前置环节的序号必须小于本环",
                    code="E_CHAIN_CONFIG_INVALID",
                    field_path=f"stages.stages[seq={spec.seq}].depends_on",
                    value=dep,
                    source=str(config_path),
                )

    # —— 院内增减的口径校验（拿到制度基线时才做）——
    if baseline is None and use_sibling_baseline:
        sibling = config_path.parent / DEFAULT_BASELINE_PATH.name
        if sibling.exists():
            baseline = load_baseline(sibling)
    if baseline is not None:
        _validate_local_customisation(specs, removed, baseline, config_path)

    declared_baseline = str(raw.get("baseline_version") or "").strip()
    if not declared_baseline and baseline is not None:
        declared_baseline = baseline.version
    return StageConfig(
        version=version,
        effective_from=str(raw.get("effective_from") or ""),
        basis=str(raw.get("basis") or ""),
        stages=tuple(specs),
        source_path=str(config_path),
        baseline_version=declared_baseline,
        removed_stages=tuple(removed),
    )


def _validate_local_customisation(
    specs: list[StageSpec],
    removed: list[RemovedStage],
    baseline: BaselineConfig,
    config_path: Path,
) -> None:
    """院内增减的口径校验：增环节要标院内配置，减环节要写理由。

    没有理由地删掉一个（尤其是制度必审的）环节，等于把「这一环不存在」
    悄悄变成「这一环没人做」——审核底稿上就补不回来了。所以这一步在
    **装载时**就拦住，而不是等到导出审核记录时才发现。
    """
    base_names = set(baseline.names)
    config_names = {spec.stage for spec in specs}
    removed_by_stage = {item.stage: item for item in removed}

    # 增环节：不在制度基线里的，必须标「院内配置」
    for spec in specs:
        if spec.stage in base_names:
            continue
        if spec.origin != ORIGIN_HOSPITAL_LOCAL:
            raise ChainTransitionError(
                f"环节「{spec.stage}」不在制度基线里，必须标 "
                f"origin: {ORIGIN_HOSPITAL_LOCAL}（院内配置，依据待补）",
                code="E_CHAIN_CONFIG_INVALID",
                field_path=f"stages.stages[seq={spec.seq}].origin",
                value=spec.origin,
                source=str(config_path),
            )

    # 留痕里的环节名必须在基线里（否则是写错了名字）——先查这个，
    # 因为「名字写错」是根因：改对名字，下面那条「无理由删环节」也就消了
    for removal in removed:
        if removal.stage not in base_names:
            raise ChainTransitionError(
                f"removed_stages 里的「{removal.stage}」不在制度基线里，"
                "检查是不是写错了环节名",
                code="E_CHAIN_CONFIG_INVALID",
                field_path="stages.removed_stages.stage",
                value=removal.stage,
                source=str(config_path),
            )

    # 减环节：基线里的环节不见了，必须有留痕
    for base_stage in baseline.stages:
        if base_stage.stage in config_names:
            continue
        removal = removed_by_stage.get(base_stage.stage)
        if removal is None:
            if base_stage.required:
                raise ChainTransitionError(
                    f"不允许无理由删必审环节「{base_stage.stage}」："
                    "要么留在 stages 里，要么在 removed_stages 里写明理由与审批人",
                    code="E_CHAIN_CONFIG_INVALID",
                    field_path="stages.removed_stages",
                    value=base_stage.stage,
                    source=str(config_path),
                )
            raise ChainTransitionError(
                f"环节「{base_stage.stage}」不见了，但 removed_stages 里没有留痕："
                "减环节必须写理由 + 审批人",
                code="E_CHAIN_CONFIG_INVALID",
                field_path="stages.removed_stages",
                value=base_stage.stage,
                source=str(config_path),
            )


# ---------------------------------------------------------------------------
# 结论对象
# ---------------------------------------------------------------------------


@dataclass
class AdvanceOutcome:
    """一次环节推进的结论。

    三种走向：**advanced**（推进成功）、**held**（停在待确认，等人或等裁定）、
    **duplicate**（幂等命中，重复投递只登记一次）。
    """

    bag_no: str
    seq: int
    stage: str
    status: str
    code: str
    reason: str
    state: StageState
    config_version: str = ""
    node: StageNode | None = None
    duplicate_count: int = 0
    detail: dict[str, Any] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.status == STATUS_ADVANCED

    @property
    def held(self) -> bool:
        return self.status == STATUS_HELD

    @property
    def duplicate(self) -> bool:
        return self.status == STATUS_DUPLICATE

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "status": self.status,
            "code": self.code,
            "reason": self.reason,
            "state": self.state.value,
            "config_version": self.config_version,
            "duplicate_count": self.duplicate_count,
            "node": self.node.to_dict() if self.node else None,
            "detail": dict(self.detail),
        }


@dataclass
class DispenseOutcome:
    """一次发血登记的结论。"""

    bag_no: str
    status: str
    code: str
    reason: str
    idempotency_key: str = ""
    duplicate_count: int = 0
    event_no: str = ""

    @property
    def recorded(self) -> bool:
        return self.status == STATUS_ADVANCED

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "status": self.status,
            "code": self.code,
            "reason": self.reason,
            "idempotency_key": self.idempotency_key,
            "duplicate_count": self.duplicate_count,
            "event_no": self.event_no,
        }


@dataclass(frozen=True)
class Ambiguity:
    """一条歧义：两个来源说法打架，系统不猜，挂起等人裁定。"""

    code: str
    reason: str
    field_path: str = ""
    value: Any = None
    source_anchor: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "reason": self.reason,
            "field_path": self.field_path,
            "value": self.value,
            "source_anchor": self.source_anchor,
        }


def transition_targets(state: StageState) -> tuple[StageState, ...]:
    """某个状态允许迁移到的状态集合。"""
    return TRANSITIONS.get(state, ())


def duplicate_count(chain: BagChain) -> int:
    """这条链上被幂等拦下的重复次数（从事件链重算，不另存计数）。"""
    return sum(1 for event in chain.events if event.kind == EVENT_STAGE_DUPLICATE)


def _iso_text(value: Any) -> str:
    """时间 → ``YYYY-MM-DD HH:MM``；不是时间就照原样留字符串，空值留空串。"""
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if value is None:
        return ""
    return str(value)


# ---------------------------------------------------------------------------
# 状态机
# ---------------------------------------------------------------------------


class ChainMachine:
    """把一条袋链在九个环节上推着走，并对每一步负责。

    参数
    ----
    config:
        版本化的九环节配置。默认读包内的 ``stages.yaml``。
    resolver:
        可选的责任方解析钩子，签名 ``(chain, spec) -> ResponsibleParty | None``。
        值班表与兜底路由任务接入后由它给出具体当班人；本模块在钩子缺席时
        只归属到**科室**（人未定），**不猜人**。
    exempt_emergency_confirmation:
        急救用血是否豁免前置审批（R3）。**默认关闭**：豁免是业务决定，不是
        默认行为——开了才生效，且豁免必须在节点备注与事件链里留痕。
    """

    def __init__(
        self,
        config: StageConfig | None = None,
        *,
        resolver: Callable[[BagChain, StageSpec], ResponsibleParty | None] | None = None,
        exempt_emergency_confirmation: bool = False,
        registry: Any | None = None,
    ) -> None:
        self._config = config or load_stage_config()
        self._resolver = resolver
        self._exempt_emergency_confirmation = exempt_emergency_confirmation
        #: 多版本配置注册表（可选）。接上之后，在途链按**受理时快照**的
        #: 配置版本判定口径——配置改了，不影响已经在跑的链。
        self._registry = registry

    # -- 只读视图 ---------------------------------------------------------

    @property
    def config(self) -> StageConfig:
        return self._config

    @property
    def version(self) -> str:
        return self._config.version

    @property
    def registry(self) -> Any | None:
        return self._registry

    def attach_registry(self, registry: Any | None) -> None:
        """挂上版本注册表（让在途链能按受理时的快照版本判定）。"""
        self._registry = registry

    def config_for(self, chain: BagChain) -> StageConfig:
        """这条链该按哪一版配置判定。

        链在**受理时**把当时生效的配置版本快照下来（``chain.fields``
        里的 ``config_version``）。之后院内改了配置、升了版本号，
        在途链仍按快照那一版判定——否则一条跑了半天的链会中途换口径，
        前半段按旧规则、后半段按新规则，审核记录没法复核。

        快照版本在注册表里找不到（归档被删）时**退回当前版本**，并把
        实际生效的版本号照实写进事件，不假装还是老口径。
        """
        if self._registry is None:
            return self._config
        snapshot = str((chain.fields or {}).get("config_version") or "").strip()
        if not snapshot:
            return self._config
        resolved = self._registry.by_version(snapshot)
        if resolved is None:
            return self._config
        return resolved

    def snapshot_config(self, chain: BagChain) -> str:
        """受理时把当时生效的配置版本快照到链上。

        幂等：链上已有快照就不覆盖——受理过一次就该一直按那一版判。
        """
        chain.fields.setdefault("config_version", self._config.version)
        chain.fields.setdefault("config_effective_from", self._config.effective_from)
        return str(chain.fields.get("config_version") or self._config.version)

    def spec(self, seq: int) -> StageSpec:
        return self._config.by_seq(seq)

    def current_seq(self, chain: BagChain) -> int:
        """当前环节序号；链还没起步时是 0。"""
        return chain.stages[-1].seq if chain.stages else 0

    # -- 起链 -------------------------------------------------------------

    def start(
        self,
        chain: BagChain,
        *,
        at: datetime | None = None,
        source_anchor: str = "",
        subject: str = "",
    ) -> AdvanceOutcome:
        """起链：把第一个环节（用血申请）落成链上第一个节点。

        起链是**受理时刻**——这里把当时生效的配置版本快照到链上，之后
        配置改了也不影响这条链的判定口径。
        """
        moment = at or datetime.now()
        if chain.stages:
            node = chain.stages[-1]
            return AdvanceOutcome(
                bag_no=chain.bag_no,
                seq=node.seq,
                stage=node.stage,
                status=STATUS_ADVANCED,
                code="",
                reason="链已在进行中",
                state=node.state,
                config_version=self.config_for(chain).version,
                node=node,
            )
        self.snapshot_config(chain)
        cfg = self.config_for(chain)
        spec = cfg.first
        node = self._append_node(
            chain,
            spec,
            state=spec.state,
            started_at=moment,
            ended_at=moment,
            responsible=self._resolve_responsible(chain, spec),
            source_anchor=source_anchor or spec.anchor(cfg.version),
            note="用血申请进链",
            idempotency_key=self.stage_idempotency_key(chain, spec.seq),
        )
        # 第一环也要登记幂等键：重投同一张申请单不会长出第二个节点
        self._register_stage(
            chain, self.idempotency_registry(chain), spec, node=node, at=moment
        )
        self._append_event(
            chain,
            "chain.started",
            subject=subject,
            at=moment,
            field_path=node.source_anchor,
            detail={
                "seq": spec.seq,
                "stage": spec.stage,
                "state": spec.state.value,
                "config_version": cfg.version,
                "config_effective_from": cfg.effective_from,
                "basis": spec.basis,
            },
        )
        return AdvanceOutcome(
            bag_no=chain.bag_no,
            seq=spec.seq,
            stage=spec.stage,
            status=STATUS_ADVANCED,
            code="",
            reason="用血申请进链",
            state=spec.state,
            config_version=cfg.version,
            node=node,
        )

    # -- 推进 -------------------------------------------------------------

    def advance(
        self,
        chain: BagChain,
        seq: int,
        *,
        at: datetime | None = None,
        source_anchor: str = "",
        subject: str = "",
        skip_reason: str = "",
        skip_approved_by: str = "",
        responsible: ResponsibleParty | None = None,
    ) -> AdvanceOutcome:
        """把链推进到第 ``seq`` 环。

        * 正常推进：只允许走到**下一个**环节；
        * 跳环：``seq`` 比下一个大时，被跳过的环节必须都允许跳，且必须带
          **跳过理由 + 审批人**；留痕不全则链停在待确认；
        * 重复回传：同一环节再回传一次（幂等键命中）**只登记一次**，
          重复事实记进事件链；
        * 非法迁移（往回走、终态再推进、必审环节被跳）**被拒并返回固定错误码**。
        """
        moment = at or datetime.now()
        # 在途链按**受理时快照**的配置版本判定口径（配置改了不影响在跑的链）
        cfg = self.config_for(chain)
        spec = cfg.by_seq(seq)
        current_node = chain.stages[-1] if chain.stages else None

        # 作废后不可再推进（拒绝的事实先留痕，再抛）
        if chain.state == StageState.VOIDED:
            self._reject_after_void(
                chain,
                action="advance",
                reason="链已作废，不可再推进",
                at=moment,
                subject=subject,
                field_path=f"stages.seq={seq}",
                detail={"seq": seq, "stage": spec.stage},
            )
        # 不良反应分支未关闭时，常规环节暂停
        if chain.state == StageState.ADVERSE_HANDLING:
            raise ChainTransitionError(
                "不良反应处置分支未关闭，常规环节暂停",
                code="E_ADVERSE_OPEN",
                field_path=f"chain.state={chain.state.value}",
                value=chain.state.value,
                source=current_node.source_anchor if current_node else "",
            )

        expected = self.current_seq(chain) + 1
        if not chain.stages:
            if seq != cfg.first.seq:
                raise ChainTransitionError(
                    f"链还没起步，第一环只能是第 {cfg.first.seq} 环",
                    code="E_ILLEGAL_TRANSITION",
                    field_path=f"stages.seq={seq}",
                    value=seq,
                    source="",
                )
            return self.start(
                chain, at=moment, source_anchor=source_anchor, subject=subject
            )

        # 同一环再回传一次 → 幂等命中
        if seq == self.current_seq(chain):
            key = self.stage_idempotency_key(chain, seq)
            registry = self.idempotency_registry(chain)
            decision = registry.register(
                key,
                kind=KIND_STAGE,
                bag_no=chain.bag_no,
                content=stage_content(chain, spec),
                at=moment,
                seq=seq,
                stage=spec.stage,
                responsible_dept=spec.resolve_dept(chain),
            )
            self._save_registry(chain, registry)
            if decision.status == STATUS_CONFLICT:
                # 同键不同内容 → 挂起等人工裁定，不自动取任何一边
                return self._hold_idempotency_conflict(
                    chain,
                    seq=seq,
                    spec=spec,
                    decision=decision,
                    at=moment,
                    subject=subject,
                )
            if decision.duplicate:
                count = decision.duplicate_count
                self._append_event(
                    chain,
                    EVENT_STAGE_DUPLICATE,
                    subject=subject,
                    at=moment,
                    field_path=key,
                    detail={
                        "seq": seq,
                        "stage": spec.stage,
                        "idempotency_key": key,
                        "repeat_count": count,
                        "reason": "同一环节重复回传，只登记一次",
                        # 首次登记的节点标识：审核岗能直接点回第一次那一环
                        "first_node_id": decision.first_node_id,
                        "first_seen_at": decision.first_seen_at.isoformat(sep=" ")
                        if decision.first_seen_at
                        else "",
                        "last_seen_at": decision.last_seen_at.isoformat(sep=" ")
                        if decision.last_seen_at
                        else "",
                        # 两次到达的时间差：重发有多快，看得见
                        "arrival_delta_seconds": decision.arrival_delta_seconds,
                        "content_hash": decision.content_hash,
                        "hint": decision.hint,
                    },
                )
                return AdvanceOutcome(
                    bag_no=chain.bag_no,
                    seq=seq,
                    stage=spec.stage,
                    status=STATUS_DUPLICATE,
                    code="",
                    reason="同一环节重复回传，只登记一次",
                    state=chain.state,
                    config_version=cfg.version,
                    duplicate_count=count,
                    detail={
                        "idempotency_key": key,
                        "first_node_id": decision.first_node_id,
                        "arrival_delta_seconds": decision.arrival_delta_seconds,
                        "hint": decision.hint,
                    },
                )

        # 往回走 → 非法迁移
        if seq < expected:
            raise ChainTransitionError(
                f"环节序号不能往回走：当前在第 {self.current_seq(chain)} 环，"
                f"不能退回第 {seq} 环",
                code="E_ILLEGAL_TRANSITION",
                field_path=f"stages.seq={seq}",
                value=seq,
                source=current_node.source_anchor if current_node else "",
            )

        # 跨环硬跳 → 被跳过的环节逐个判定
        skipped: list[StageSpec] = []
        if seq > expected:
            skipped = [
                cfg.by_seq(index)
                for index in range(expected, seq)
            ]
            for skipped_spec in skipped:
                if skipped_spec.required and not skipped_spec.allow_skip:
                    raise ChainTransitionError(
                        f"「{skipped_spec.stage}」是必审环节，不允许跳"
                        "（缺这一环的记录，审核底稿上补不回来）",
                        code="E_SKIP_FORBIDDEN",
                        field_path=f"stages.seq={skipped_spec.seq}",
                        value=skipped_spec.stage,
                        source=skipped_spec.anchor(cfg.version),
                    )
            if not skip_reason.strip() or not skip_approved_by.strip():
                return self._hold(
                    chain,
                    seq=seq,
                    spec=spec,
                    code="E_SKIP_TRACE_MISSING",
                    reason=(
                        f"跳环留痕不全：{'缺跳过理由' if not skip_reason.strip() else ''}"
                        f"{'缺审批人' if not skip_approved_by.strip() else ''}；"
                        "链停在待确认，不自动放行后续环节"
                    ),
                    at=moment,
                    subject=subject,
                    detail={
                        "skipped": [
                            {"seq": item.seq, "stage": item.stage}
                            for item in skipped
                        ],
                        "skip_reason": skip_reason,
                        "skip_approved_by": skip_approved_by,
                    },
                )

        # 上一环的人工确认点没落实 → 不放行
        if current_node is not None:
            current_spec = cfg.by_seq(current_node.seq)
            satisfied, missing = self._confirmation_satisfied(chain, current_spec)
            if not satisfied:
                return self._hold(
                    chain,
                    seq=seq,
                    spec=spec,
                    code="E_CONFIRMATION_MISSING",
                    reason=(
                        f"「{current_spec.stage}」的院内确认点未落实（{missing}），"
                        "链停在待确认，不自动放行后续环节"
                    ),
                    at=moment,
                    subject=subject,
                    detail={
                        "blocking_seq": current_node.seq,
                        "blocking_stage": current_spec.stage,
                        "confirmation_point": current_spec.confirmation_point,
                        "missing": missing,
                    },
                )

        # 目标环节的人工确认点未落实 → 落节点但停在待确认
        satisfied, missing = self._confirmation_satisfied(chain, spec)
        target_state = spec.state if satisfied else StageState.PENDING_CONFIRM
        # 急救豁免（R3）：豁免了就要在节点备注与事件链里留痕，不留空白
        exemption = self._emergency_exemption(chain, spec)

        # 环节时序：后一环的时点不能早于前一环
        inverted = self._order_inverted(chain, spec)
        if inverted:
            return self._hold(
                chain,
                seq=seq,
                spec=spec,
                code="E_STAGE_ORDER_INVERTED",
                reason=inverted,
                at=moment,
                subject=subject,
                detail={"seq": seq, "stage": spec.stage},
            )

        # 先把被跳过的环节补成节点（带跳环留痕），再落目标环节
        registry = self.idempotency_registry(chain)
        for skipped_spec in skipped:
            skipped_node = self._append_node(
                chain,
                cfg.by_seq(skipped_spec.seq),
                state=skipped_spec.state,
                started_at=moment,
                ended_at=moment,
                responsible=self._resolve_responsible(chain, skipped_spec),
                source_anchor=skipped_spec.anchor(cfg.version),
                note=(
                    f"跳环：{skip_reason.strip()}（审批人 {skip_approved_by.strip()}）"
                ),
                idempotency_key=self.skip_idempotency_key(
                    chain, skipped_spec.seq, skip_reason, skip_approved_by
                ),
            )
            registry.register(
                self.skip_idempotency_key(
                    chain, skipped_spec.seq, skip_reason, skip_approved_by
                ),
                kind=KIND_SKIP,
                bag_no=chain.bag_no,
                content={
                    "reason": skip_reason.strip(),
                    "approved_by": skip_approved_by.strip(),
                },
                at=moment,
                seq=skipped_spec.seq,
                node_id=skipped_node.node_id,
                stage=skipped_spec.stage,
                responsible_dept=skipped_spec.resolve_dept(chain),
            )
            self._append_event(
                chain,
                EVENT_STAGE_SKIPPED,
                subject=skip_approved_by.strip(),
                at=moment,
                field_path=skipped_spec.anchor(cfg.version),
                detail={
                    "seq": skipped_spec.seq,
                    "stage": skipped_spec.stage,
                    "skip_reason": skip_reason.strip(),
                    "skip_approved_by": skip_approved_by.strip(),
                    "config_version": cfg.version,
                    "basis": skipped_spec.basis,
                },
            )

        node = self._append_node(
            chain,
            spec,
            state=target_state,
            started_at=moment,
            ended_at=moment,
            responsible=responsible or self._resolve_responsible(chain, spec),
            source_anchor=source_anchor or spec.anchor(cfg.version),
            note=(
                exemption
                if exemption
                else ("" if satisfied else f"待确认：{missing}")
            ),
            idempotency_key=self.stage_idempotency_key(chain, spec.seq),
        )
        # 首次登记这一环的幂等键（后续同键回传据此判重复或内容冲突）
        self._register_stage(chain, registry, spec, node=node, at=moment)
        self._append_event(
            chain,
            EVENT_STAGE_ADVANCED,
            subject=subject,
            at=moment,
            field_path=node.source_anchor,
            detail={
                "seq": spec.seq,
                "stage": spec.stage,
                "state": target_state.value,
                "responsible": node.responsible.to_dict() if node.responsible else None,
                "config_version": cfg.version,
                "basis": spec.basis,
                "emergency_exemption": exemption,
                "confirmation_point": spec.confirmation_point,
                "confirmation_satisfied": satisfied,
                "skipped": [
                    {"seq": item.seq, "stage": item.stage} for item in skipped
                ],
            },
        )
        return AdvanceOutcome(
            bag_no=chain.bag_no,
            seq=spec.seq,
            stage=spec.stage,
            status=STATUS_ADVANCED,
            code="" if satisfied else "E_CONFIRMATION_MISSING",
            reason=(
                f"推进到「{spec.stage}」"
                if satisfied
                else f"「{spec.stage}」停在待确认（{missing}）"
            ),
            state=target_state,
            config_version=cfg.version,
            node=node,
            detail={
                "skipped": [{"seq": i.seq, "stage": i.stage} for i in skipped],
                "emergency_exemption": exemption,
            },
        )

    def skip_stage(
        self,
        chain: BagChain,
        seq: int,
        *,
        reason: str,
        approved_by: str,
        at: datetime | None = None,
        source_anchor: str = "",
        subject: str = "",
    ) -> AdvanceOutcome:
        """显式跳环：必须带理由 + 审批人，否则链停在待确认。"""
        return self.advance(
            chain,
            seq,
            at=at,
            source_anchor=source_anchor,
            subject=subject,
            skip_reason=reason,
            skip_approved_by=approved_by,
        )

    # -- 发血登记 ---------------------------------------------------------

    def record_dispense(
        self,
        chain: BagChain,
        *,
        event_no: str,
        issued_at: datetime | None = None,
        issued_by: str = "",
        at: datetime | None = None,
        source_anchor: str = "",
        subject: str = "",
    ) -> DispenseOutcome:
        """登记一次发血。

        * **幂等键** = 袋号 + 发血事件号。同一事件号重复回传 → 只登记一次，
          重复事实记进事件链；
        * **同袋二次发血**（另一事件号）→ 唯一键**拒绝并留痕**，链不自动推进
          （是不是一袋两发由人裁定，见 :meth:`detect_ambiguity`）。
        """
        moment = at or issued_at or datetime.now()
        key = self.dispense_idempotency_key(chain, event_no)
        # 作废的链不能再落发血事实（拒绝先留痕，见 _reject_after_void）
        if chain.state == StageState.VOIDED:
            self._reject_after_void(
                chain,
                action="record_dispense",
                reason="链已作废，不能再登记发血",
                at=moment,
                subject=subject or issued_by,
                field_path=key,
                detail={"event_no": event_no},
            )
        existing = list(chain.fields.get("dispense_events") or [])
        for item in existing:
            if not isinstance(item, Mapping):
                continue
            if str(item.get("event_no") or "") == event_no:
                registry = self.idempotency_registry(chain)
                decision = registry.register(
                    key,
                    kind=KIND_DISPENSE,
                    bag_no=chain.bag_no,
                    content=self._dispense_content(event_no, issued_at, issued_by),
                    at=moment,
                    event_no=event_no,
                    stage="取血发血",
                    responsible_dept=chain.request.requesting_dept,
                )
                self._save_registry(chain, registry)
                if decision.status == STATUS_CONFLICT:
                    # 同一发血事件号、发血时间/发血人对不上 → 内容冲突，
                    # 挂起等裁定，不自动采信任何一边
                    return self._hold_dispense_conflict(
                        chain,
                        decision=decision,
                        at=moment,
                        subject=subject or issued_by,
                    )
                count = decision.duplicate_count
                self._append_event(
                    chain,
                    EVENT_STAGE_DUPLICATE,
                    subject=subject or issued_by,
                    at=moment,
                    field_path=key,
                    detail={
                        "idempotency_key": key,
                        "event_no": event_no,
                        "repeat_count": count,
                        "reason": "同一发血事件重复回传，只登记一次",
                        "first_node_id": decision.first_node_id,
                        "first_seen_at": decision.first_seen_at.isoformat(sep=" ")
                        if decision.first_seen_at
                        else "",
                        "last_seen_at": decision.last_seen_at.isoformat(sep=" ")
                        if decision.last_seen_at
                        else "",
                        "arrival_delta_seconds": decision.arrival_delta_seconds,
                        "content_hash": decision.content_hash,
                        "hint": decision.hint,
                    },
                )
                return DispenseOutcome(
                    bag_no=chain.bag_no,
                    status=STATUS_DUPLICATE,
                    code="",
                    reason="同一发血事件重复回传，只登记一次",
                    idempotency_key=key,
                    duplicate_count=count,
                    event_no=event_no,
                )
        if existing:
            others = [
                str(item.get("event_no") or "")
                for item in existing
                if isinstance(item, Mapping)
            ]
            self._append_event(
                chain,
                EVENT_DISPENSE_REJECTED,
                subject=subject or issued_by,
                at=moment,
                field_path=key,
                detail={
                    "idempotency_key": key,
                    "event_no": event_no,
                    "existing_event_nos": others,
                    "reason": "同一袋号第二条发血事件，唯一键拒绝",
                },
            )
            raise ChainTransitionError(
                f"同一袋号第 {len(others) + 1} 条发血事件（已有 {others}），唯一键拒绝",
                code="E_DUPLICATE_DISPENSE",
                field_path=key,
                value=event_no,
                source=source_anchor,
            )

        payload = {
            "event_no": event_no,
            "issued_at": issued_at.isoformat(sep=" ") if issued_at else "",
            "issued_by": issued_by,
        }
        chain.fields["dispense_events"] = existing + [payload]
        if issued_at is not None and not chain.fields.get("issued_at"):
            chain.fields["issued_at"] = issued_at
            chain.fields_raw.setdefault("issued_at", issued_at.isoformat(sep=" "))
        if issued_by and not chain.fields.get("issued_by"):
            chain.fields["issued_by"] = issued_by
            chain.fields_raw.setdefault("issued_by", issued_by)
        self._append_event(
            chain,
            EVENT_DISPENSE_RECORDED,
            subject=subject or issued_by,
            at=moment,
            field_path=source_anchor or key,
            detail={
                "idempotency_key": key,
                "event_no": event_no,
                "issued_at": payload["issued_at"],
                "issued_by": issued_by,
            },
        )
        # 首次登记这把发血键：同一发血事件号重传时据此判重复或内容冲突
        registry = self.idempotency_registry(chain)
        registry.register(
            key,
            kind=KIND_DISPENSE,
            bag_no=chain.bag_no,
            content=self._dispense_content(event_no, issued_at, issued_by),
            at=moment,
            event_no=event_no,
            stage="取血发血",
            responsible_dept=chain.request.requesting_dept,
        )
        self._save_registry(chain, registry)
        return DispenseOutcome(
            bag_no=chain.bag_no,
            status=STATUS_ADVANCED,
            code="",
            reason="发血事件已登记",
            idempotency_key=key,
            event_no=event_no,
        )

    def _dispense_content(
        self, event_no: str, issued_at: datetime | None, issued_by: str
    ) -> dict[str, Any]:
        """发血事件的业务事实（指纹的输入）。"""
        return {
            "event_no": str(event_no or ""),
            "issued_at": issued_at.isoformat(sep=" ") if issued_at else "",
            "issued_by": str(issued_by or ""),
        }

    def _hold_dispense_conflict(
        self,
        chain: BagChain,
        *,
        decision: IdempotencyDecision,
        at: datetime,
        subject: str,
    ) -> DispenseOutcome:
        """发血事件号相同但内容对不上 → 挂起等裁定（不自动采信任何一边）。"""
        current = chain.stages[-1] if chain.stages else None
        if current is not None and current.state != StageState.PENDING_CONFIRM:
            current.state = StageState.PENDING_CONFIRM
        conflict = dict(decision.conflict)
        reason = (
            "同一发血事件号的两次回传内容对不上，链挂起等输血科裁定，"
            "系统不自动采信任何一边"
        )
        self._append_event(
            chain,
            EVENT_IDEMPOTENCY_CONFLICT,
            subject=subject,
            at=at,
            field_path=decision.key,
            detail={
                "idempotency_key": decision.key,
                "code": CONFLICT_CODE,
                "kind": KIND_DISPENSE,
                "repeat_count": decision.duplicate_count,
                "first_node_id": decision.first_node_id,
                "first_content_hash": conflict.get("first_content_hash", ""),
                "conflict_content_hash": conflict.get("conflict_content_hash", ""),
                "request_id": conflict.get("request_id", ""),
                "event_no": conflict.get("event_no", ""),
                "responsible_dept": conflict.get("responsible_dept", ""),
                "responsible_staff": conflict.get("responsible_staff", ""),
                "reason": reason,
                "config_version": self.config_for(chain).version,
            },
        )
        return DispenseOutcome(
            bag_no=chain.bag_no,
            status=STATUS_HELD,
            code=CONFLICT_CODE,
            reason=reason,
            idempotency_key=decision.key,
            duplicate_count=decision.duplicate_count,
            event_no=conflict.get("event_no", ""),
        )

    # -- 作废与不良反应分支 -----------------------------------------------

    def void(
        self,
        chain: BagChain,
        *,
        reason: str,
        voided_by: str,
        kind: str = "",
        at: datetime | None = None,
        subject: str = "",
        source_anchor: str = "",
    ) -> AdvanceOutcome:
        """作废这条链（撤销未发血的申请 / 误发袋次作废）。

        规则有四条，条条都对着现场会发生的事：

        1. **类别要对得上链上的事实**：已经发过血的链不能按「撤销未发血的
           申请」作废（血已经出去了），没发过血的链也谈不上「误发」——
           类别选错一律被拒（``E_VOID_DISPENSED`` / ``E_VOID_KIND_MISMATCH``）。
        2. **已闭环的链不再作废**：审核底稿已经出了，抹不得
           （``E_VOID_AFTER_CLOSED``）。
        3. **已开始输血的链不再作废**：血已经进了患者，改走不良反应分支
           （``E_VOID_AFTER_TRANSFUSION``）。
        4. **作废不可逆**：作废后任何回传都被拒（``E_CHAIN_VOIDED``），
           拒绝的事实与原因留在事件链里（``chain.void.rejected``）。

        作废人、时间、理由、类别四项都写进链上——事后能复核「这一袋是按撤销
        申请作废的，还是按误发作废的」，两者的现场含义不一样。
        """
        moment = at or datetime.now()
        if chain.state == StageState.VOIDED:
            raise ChainTransitionError(
                "链已作废，作废不可逆",
                code="E_CHAIN_VOIDED",
                field_path=f"chain.state={chain.state.value}",
                value=chain.state.value,
                source="",
            )
        if chain.state == StageState.CLOSED:
            raise ChainTransitionError(
                "链已闭环，临床用血审核记录已出，不能再作废",
                code="E_VOID_AFTER_CLOSED",
                field_path=f"chain.state={chain.state.value}",
                value=chain.state.value,
                source="",
            )
        if chain.state in (
            StageState.TRANSFUSED,
            StageState.OBSERVED,
            StageState.POST_MANAGED,
        ):
            raise ChainTransitionError(
                "血已经输进患者，不能作废：改走不良反应处置分支，"
                "开分支并登记处置记录",
                code="E_VOID_AFTER_TRANSFUSION",
                field_path=f"chain.state={chain.state.value}",
                value=chain.state.value,
                source="",
            )
        if not reason.strip() or not voided_by.strip():
            raise ChainTransitionError(
                "作废必须写明理由与作废人",
                code="E_SKIP_TRACE_MISSING",
                field_path="void",
                value={"reason": reason, "voided_by": voided_by},
                source="",
            )
        void_kind = resolve_void_kind(chain, kind)
        chain.fields["voided_at"] = moment
        chain.fields["voided_by"] = voided_by
        chain.fields["void_reason"] = reason
        chain.fields["void_kind"] = void_kind
        chain.fields_raw.setdefault("voided_at", moment.isoformat(sep=" "))
        chain.fields_raw.setdefault("void_reason", reason)
        chain.fields_raw.setdefault("voided_by", voided_by)
        chain.fields_raw.setdefault("void_kind", void_kind)
        node = self._append_node(
            chain,
            self._current_spec(chain),
            state=StageState.VOIDED,
            started_at=moment,
            ended_at=moment,
            responsible=ResponsibleParty(staff_id=voided_by, dept=""),
            source_anchor=source_anchor or f"chain/void/{chain.bag_no}",
            note=(
                f"作废（{void_kind_label(void_kind)}）：{reason.strip()}"
                f"（作废人 {voided_by.strip()}）"
            ),
            idempotency_key=f"{chain.bag_no}:void",
        )
        cfg = self.config_for(chain)
        self._append_event(
            chain,
            EVENT_VOIDED,
            subject=voided_by,
            at=moment,
            field_path=node.source_anchor,
            detail={
                "reason": reason.strip(),
                "voided_by": voided_by.strip(),
                "voided_at": moment.isoformat(sep=" "),
                "void_kind": void_kind,
                "void_kind_label": void_kind_label(void_kind),
                "had_dispense": chain_dispensed(chain),
                "config_version": cfg.version,
            },
        )
        return AdvanceOutcome(
            bag_no=chain.bag_no,
            seq=node.seq,
            stage=node.stage,
            status=STATUS_ADVANCED,
            code="",
            reason=f"链已作废（{void_kind_label(void_kind)}）：{reason.strip()}",
            state=StageState.VOIDED,
            config_version=cfg.version,
            node=node,
            detail={
                "void_kind": void_kind,
                "void_kind_label": void_kind_label(void_kind),
                "had_dispense": chain_dispensed(chain),
            },
        )

    def open_adverse_branch(
        self,
        chain: BagChain,
        *,
        at: datetime | None = None,
        reason: str = "",
        subject: str = "",
        source_anchor: str = "",
        event_type: str = "",
        occurred_at: datetime | None = None,
        reported_by: str = "",
        reported_to_dept: str = "",
    ) -> AdvanceOutcome:
        """链上出现不良反应 → **强制开处置分支**，常规环节暂停，并上报输血科。

        开分支**不看记录齐不齐**：不良反应是要先处置的事，不能因为发现时间或
        发现人还没补上就不开分支。缺哪几样会记进事件链的 ``missing`` 字段，
        **关分支时必须补齐**（见 :meth:`close_adverse_branch`）。

        上报对象默认**输血科**（处置与上报是输血科的事），上报时间与上报人
        一并落在链上——上报这件事要能事后复核，不能只是一句口头通知。
        """
        moment = at or datetime.now()
        cfg = self.config_for(chain)
        if chain.state == StageState.VOIDED:
            self._reject_after_void(
                chain,
                action="open_adverse_branch",
                reason="链已作废，不能再开不良反应处置分支",
                at=moment,
                subject=subject,
                field_path="chain/adverse",
            )
        if chain.state == StageState.ADVERSE_HANDLING:
            raise ChainTransitionError(
                "不良反应处置分支已开",
                code="E_ADVERSE_OPEN",
                field_path=f"chain.state={chain.state.value}",
                value=chain.state.value,
                source="",
            )
        existing = adverse_record(chain)
        found_at = occurred_at or existing.get("occurred_at")
        finder = (
            (reported_by or "").strip()
            or str(existing.get("reported_by") or "").strip()
            or subject.strip()
        )
        kind = (event_type or "").strip() or str(existing.get("event_type") or "").strip()
        dept = (
            (reported_to_dept or "").strip()
            or str(existing.get("reported_to_dept") or "").strip()
            or ADVERSE_REPORT_DEPT
        )
        merge_adverse_record(
            chain,
            event_type=kind,
            occurred_at=found_at,
            reported_by=finder,
            reported_to_dept=dept,
            reported_at=moment,
        )
        missing = missing_adverse_fields(chain)
        node = self._append_node(
            chain,
            self._current_spec(chain),
            state=StageState.ADVERSE_HANDLING,
            started_at=moment,
            ended_at=moment,
            responsible=ResponsibleParty(staff_id=subject, dept=dept),
            source_anchor=source_anchor or "chain/adverse",
            note=reason or "链上出现输血不良反应，强制开处置分支",
            idempotency_key=f"{chain.bag_no}:adverse:{moment.isoformat(sep=' ')}",
        )
        self._append_event(
            chain,
            EVENT_ADVERSE_OPENED,
            subject=subject,
            at=moment,
            field_path=node.source_anchor,
            detail={
                "reason": reason,
                "event_type": kind,
                "occurred_at": _iso_text(found_at),
                "reported_by": finder,
                "missing": missing,
                "resume_seq": min(
                    self.current_seq(chain) + 1, cfg.last.seq
                ),
                "config_version": cfg.version,
            },
        )
        # 上报输血科单独留一条事件：开分支是「链上的状态」，上报是「对外的动作」，
        # 两件事在审核底稿上要能分开查
        self._append_event(
            chain,
            EVENT_ADVERSE_REPORTED,
            subject=subject or finder,
            at=moment,
            field_path=node.source_anchor,
            detail={
                "reported_to_dept": dept,
                "reported_at": moment.isoformat(sep=" "),
                "reported_by": finder,
                "event_type": kind,
                "occurred_at": _iso_text(found_at),
                "missing": missing,
                "config_version": cfg.version,
            },
        )
        return AdvanceOutcome(
            bag_no=chain.bag_no,
            seq=node.seq,
            stage="不良反应处置",
            status=STATUS_ADVANCED,
            code="",
            reason="已开不良反应处置分支，常规环节暂停",
            state=StageState.ADVERSE_HANDLING,
            config_version=cfg.version,
            node=node,
            detail={
                "reported_to_dept": dept,
                "reported_by": finder,
                "missing": missing,
            },
        )

    def close_adverse_branch(
        self,
        chain: BagChain,
        *,
        at: datetime | None = None,
        subject: str = "",
        disposition_measure: str = "",
        disposition_at: datetime | None = None,
        outcome: str = "",
    ) -> AdvanceOutcome:
        """关闭不良反应处置分支。

        **处置记录没填齐 → 分支不关闭**（R4）：发现时间、发现人、处置措施、
        处置时间、转归，五样一个都不能少。缺哪几样写进事件链（``missing``），
        并在报错里逐项列出来——审核岗看到的是补齐清单，不是一个错误码。

        处置内容可以直接在这里给（``disposition_measure`` / ``disposition_at`` /
        ``outcome``），也可以先写在链上再关分支，两条路都认。
        """
        moment = at or datetime.now()
        cfg = self.config_for(chain)
        if chain.state != StageState.ADVERSE_HANDLING:
            raise ChainTransitionError(
                "当前不在不良反应处置分支上",
                code="E_ILLEGAL_TRANSITION",
                field_path=f"chain.state={chain.state.value}",
                value=chain.state.value,
                source="",
            )
        merge_adverse_record(
            chain,
            disposition_measure=disposition_measure,
            disposition_at=disposition_at,
            outcome=outcome,
        )
        missing = missing_adverse_fields(chain)
        if missing:
            self._append_event(
                chain,
                EVENT_ADVERSE_HELD,
                subject=subject,
                at=moment,
                field_path="adverse_event",
                detail={
                    "missing": missing,
                    "reason": "不良反应处置记录未填齐，分支不关闭",
                    "config_version": cfg.version,
                },
            )
            raise ChainTransitionError(
                f"不良反应处置记录未填齐（缺 {'、'.join(missing)}），分支不关闭",
                code="E_ADVERSE_NOT_HANDLED",
                field_path="adverse_event",
                value=missing,
                source="",
            )
        record = adverse_record(chain)
        self._append_event(
            chain,
            EVENT_ADVERSE_DISPOSITION_RECORDED,
            subject=subject,
            at=moment,
            field_path="adverse_event",
            detail={
                "event_type": str(record.get("event_type") or ""),
                "occurred_at": _iso_text(record.get("occurred_at")),
                "reported_by": str(record.get("reported_by") or ""),
                "disposition_measure": str(record.get("disposition_measure") or ""),
                "disposition_at": _iso_text(record.get("disposition_at")),
                "outcome": str(record.get("outcome") or ""),
                "config_version": cfg.version,
            },
        )
        resume_seq = min(self.current_seq(chain) + 1, cfg.last.seq)
        resume_spec = cfg.by_seq(resume_seq)
        node = self._append_node(
            chain,
            resume_spec,
            state=resume_spec.state,
            started_at=moment,
            ended_at=moment,
            responsible=self._resolve_responsible(chain, resume_spec),
            source_anchor=resume_spec.anchor(cfg.version),
            note="不良反应处置完毕，续走主链",
            idempotency_key=self.stage_idempotency_key(chain, resume_seq),
        )
        self._append_event(
            chain,
            EVENT_ADVERSE_CLOSED,
            subject=subject,
            at=moment,
            field_path=node.source_anchor,
            detail={
                "resume_seq": resume_seq,
                "resume_stage": resume_spec.stage,
                "outcome": str(record.get("outcome") or ""),
                "config_version": cfg.version,
            },
        )
        return AdvanceOutcome(
            bag_no=chain.bag_no,
            seq=resume_seq,
            stage=resume_spec.stage,
            status=STATUS_ADVANCED,
            code="",
            reason="不良反应处置完毕，续走主链",
            state=resume_spec.state,
            config_version=cfg.version,
            node=node,
            detail={
                "outcome": str(record.get("outcome") or ""),
                "record": dict(record),
            },
        )

    # -- 歧义 -------------------------------------------------------------

    def detect_ambiguity(self, chain: BagChain) -> list[Ambiguity]:
        """找出链上说不清的地方——**不猜，挂起等人裁定**。

        三类：

        1. **同一袋号对应两条申请**（``duplicate_request_no`` 非空）；
        2. **同一申请出两袋且无分单依据**（同袋两条发血事件且没有分单依据，
           认不出这袋是哪袋）；
        3. **各段脱敏患者标识不一致**（串单）。
        """
        items: list[Ambiguity] = []
        duplicate_request = chain.request.duplicate_request_no
        if duplicate_request:
            items.append(
                Ambiguity(
                    code="E_AMBIGUOUS_REQUEST_BINDING",
                    reason=(
                        f"同一袋号对应两条用血申请（{chain.request.request_no} 与 "
                        f"{duplicate_request}），申请单号与袋号绑定不唯一"
                    ),
                    field_path="request.duplicate_request_no",
                    value=duplicate_request,
                    source_anchor=f"投递表第 {chain.field_rows.get('duplicate_request_no', 0)} 行",
                )
            )
        dispense_events = [
            item for item in (chain.fields.get("dispense_events") or []) if isinstance(item, Mapping)
        ]
        sibling = chain.bag.sibling_bag_no
        if len(dispense_events) >= 2 and not sibling:
            items.append(
                Ambiguity(
                    code="E_AMBIGUOUS_BAG_SPLIT",
                    reason=(
                        "同一申请出两袋且无分单依据：链上有 "
                        f"{len(dispense_events)} 条发血事件，认不出这袋是哪袋"
                    ),
                    field_path="dispense_events",
                    value=[str(item.get("event_no") or "") for item in dispense_events],
                    source_anchor="dispatch/ dispense_events",
                )
            )
        for label, other_ref in (
            ("申请段", chain.request.patient_ref),
            ("输血段", chain.procedure.patient_ref),
        ):
            if chain.patient_ref and other_ref and other_ref != chain.patient_ref:
                items.append(
                    Ambiguity(
                        code="E_PATIENT_REF_MISMATCH",
                        reason=(
                            f"{label}脱敏患者标识 {other_ref} 与袋级 "
                            f"{chain.patient_ref} 不一致（串单）"
                        ),
                        field_path=f"{label}.patient_ref",
                        value=other_ref,
                        source_anchor="",
                    )
                )
        for observation in chain.observations:
            if (
                chain.patient_ref
                and observation.patient_ref
                and observation.patient_ref != chain.patient_ref
            ):
                items.append(
                    Ambiguity(
                        code="E_PATIENT_REF_MISMATCH",
                        reason=(
                            f"输中观察段脱敏患者标识 {observation.patient_ref} 与袋级 "
                            f"{chain.patient_ref} 不一致（观察记录挂错人）"
                        ),
                        field_path="observation.patient_ref",
                        value=observation.patient_ref,
                        source_anchor=f"投递表第 {observation.source_row} 行",
                    )
                )
        if items:
            self._append_event(
                chain,
                EVENT_AMBIGUITY_DETECTED,
                subject="",
                at=datetime.now(),
                detail={
                    "count": len(items),
                    "items": [item.to_dict() for item in items],
                    "config_version": self.config_for(chain).version,
                },
            )
        return items

    # -- 幂等键 -----------------------------------------------------------

    def stage_idempotency_key(self, chain: BagChain, seq: int) -> str:
        """回传幂等键：袋号 + 环节序号。"""
        return stage_key(chain.bag_no, seq)

    def dispense_idempotency_key(self, chain: BagChain, event_no: str) -> str:
        """发血幂等键：袋号 + 发血事件号。"""
        return dispense_key(chain.bag_no, event_no)

    def skip_idempotency_key(
        self, chain: BagChain, seq: int, reason: str, approved_by: str
    ) -> str:
        """跳环幂等键：袋号 + 环节序号 + 理由与审批人的摘要（同一跳环不重复留痕）。"""
        digest = hashlib.sha256(
            f"{reason.strip()}|{approved_by.strip()}".encode("utf-8")
        ).hexdigest()[:12]
        return f"{chain.bag_no}:skip:{seq}:{digest}"

    # -- 幂等台账 ---------------------------------------------------------

    def idempotency_registry(self, chain: BagChain) -> IdempotencyRegistry:
        """取这条链的幂等台账（落在 ``chain.fields['idempotency']``）。

        台账**跟着链走**：链序列化时它跟着走，重启后重复回传仍然命中同一把键。
        """
        payload = chain.fields.get(REGISTRY_KEY)
        return IdempotencyRegistry(payload if isinstance(payload, Mapping) else None)

    def _save_registry(
        self, chain: BagChain, registry: IdempotencyRegistry
    ) -> None:
        chain.fields[REGISTRY_KEY] = registry.to_payload()

    def _next_node_id(self, chain: BagChain, seq: int) -> str:
        """节点标识（袋号 + 环节序号）；同一序号出现过则加后缀，不重号。"""
        base = f"{chain.bag_no}:node:{seq}"
        taken = {node.node_id for node in chain.stages if node.node_id}
        if base not in taken:
            return base
        index = 2
        while f"{base}-{index}" in taken:
            index += 1
        return f"{base}-{index}"

    def _register_stage(
        self,
        chain: BagChain,
        registry: IdempotencyRegistry,
        spec: StageSpec,
        *,
        node: StageNode,
        at: datetime,
    ) -> IdempotencyDecision:
        """首次登记这一环的幂等键。

        登记的**内容**是这一环的业务事实（时间、责任人、观察值）——不是到达
        时间、不是来源行号：那两样每次重发都不一样，拿它们算指纹会把每一次
        重发都误判成「内容变了」。
        """
        decision = registry.register(
            self.stage_idempotency_key(chain, spec.seq),
            kind=KIND_STAGE,
            bag_no=chain.bag_no,
            content=stage_content(chain, spec),
            at=at,
            seq=spec.seq,
            node_id=node.node_id,
            stage=spec.stage,
            responsible_dept=spec.resolve_dept(chain),
        )
        self._save_registry(chain, registry)
        return decision

    def _hold_idempotency_conflict(
        self,
        chain: BagChain,
        *,
        seq: int,
        spec: StageSpec,
        decision: IdempotencyDecision,
        at: datetime,
        subject: str,
    ) -> AdvanceOutcome:
        """同键不同内容 → 挂起等人工裁定。

        **不自动取任何一边**：系统手里没有第三条信息能判断哪一份是真的。链停在
        当前环节，冲突请求带着责任科室与两次内容的指纹进事件链。
        """
        current = chain.stages[-1] if chain.stages else None
        if current is not None and current.state != StageState.PENDING_CONFIRM:
            current.state = StageState.PENDING_CONFIRM
        conflict = dict(decision.conflict)
        detail = {
            "seq": seq,
            "stage": spec.stage,
            "idempotency_key": decision.key,
            "code": CONFLICT_CODE,
            "repeat_count": decision.duplicate_count,
            "first_node_id": decision.first_node_id,
            "first_seen_at": decision.first_seen_at.isoformat(sep=" ")
            if decision.first_seen_at
            else "",
            "conflict_at": at.isoformat(sep=" "),
            "first_content_hash": conflict.get("first_content_hash", ""),
            "conflict_content_hash": conflict.get("conflict_content_hash", ""),
            "request_id": conflict.get("request_id", ""),
            "responsible_dept": conflict.get("responsible_dept", ""),
            "responsible_staff": conflict.get("responsible_staff", ""),
            "reason": (
                f"「{spec.stage}」同一幂等键的两次回传内容对不上，"
                "链挂起等责任科室裁定，系统不自动取任何一边"
            ),
            "config_version": self.config_for(chain).version,
        }
        self._append_event(
            chain,
            EVENT_IDEMPOTENCY_CONFLICT,
            subject=subject,
            at=at,
            field_path=self.stage_idempotency_key(chain, seq),
            detail=detail,
        )
        return AdvanceOutcome(
            bag_no=chain.bag_no,
            seq=seq,
            stage=spec.stage,
            status=STATUS_HELD,
            code=CONFLICT_CODE,
            reason=detail["reason"],
            state=StageState.PENDING_CONFIRM,
            config_version=self.config_for(chain).version,
            duplicate_count=decision.duplicate_count,
            detail=detail,
        )

    def resolve_idempotency_conflict(
        self,
        chain: BagChain,
        key: str,
        *,
        keep: str = "first",
        decided_by: str,
        reason: str,
        at: datetime | None = None,
        subject: str = "",
    ) -> IdempotencyDecision:
        """裁定一条幂等内容冲突（必须带裁定人 + 理由）。

        裁定后冲突解除，链可以继续往前走；裁定结论进事件链，事后可复核。
        """
        moment = at or datetime.now()
        registry = self.idempotency_registry(chain)
        decision = registry.resolve(
            key,
            keep=keep,
            decided_by=decided_by,
            reason=reason,
            at=moment,
        )
        self._save_registry(chain, registry)
        conflict = dict(decision.conflict)
        self._append_event(
            chain,
            EVENT_IDEMPOTENCY_RESOLVED,
            subject=subject or decided_by,
            at=moment,
            field_path=key,
            detail={
                "idempotency_key": key,
                "request_id": conflict.get("request_id", ""),
                "keep": keep,
                "decided_by": decided_by,
                "reason": reason,
                "content_hash": decision.content_hash,
                "seq": conflict.get("seq", 0),
                "stage": conflict.get("stage", ""),
            },
        )
        return decision

    # -- 内部 -------------------------------------------------------------

    def _reject_after_void(
        self,
        chain: BagChain,
        *,
        action: str,
        reason: str,
        at: datetime,
        subject: str = "",
        field_path: str = "",
        detail: dict[str, Any] | None = None,
    ) -> None:
        """作废后的回传被拒：**先留痕，再抛**。

        拒绝这件事本身要能在事件链里查到——审核岗要能看见「作废之后还有人往
        这条链上回传」：那正是误发袋次还在床旁、床旁还在补记录的信号，比任何
        告警都直接。所以顺序不能反：先记事件，再抛硬拒绝。
        """
        payload = dict(detail or {})
        payload.update(
            {
                "action": action,
                "reason": reason,
                "void_kind": str(chain.fields.get("void_kind") or ""),
                "void_kind_label": void_kind_label(
                    str(chain.fields.get("void_kind") or "")
                ),
                "voided_at": _iso_text(chain.fields.get("voided_at")),
                "voided_by": str(chain.fields.get("voided_by") or ""),
                "void_reason": str(chain.fields.get("void_reason") or ""),
                "config_version": self.config_for(chain).version,
            }
        )
        self._append_event(
            chain,
            EVENT_VOID_REJECTED,
            subject=subject,
            at=at,
            field_path=field_path,
            detail=payload,
        )
        raise ChainTransitionError(
            reason,
            code="E_CHAIN_VOIDED",
            field_path=field_path or f"chain.state={chain.state.value}",
            value=chain.state.value,
            source="",
        )

    def _current_spec(self, chain: BagChain) -> StageSpec:
        cfg = self.config_for(chain)
        if chain.stages:
            return cfg.by_seq(chain.stages[-1].seq)
        return cfg.first

    def _make_node(
        self,
        chain: BagChain,
        spec: StageSpec,
        *,
        state: StageState,
        started_at: datetime,
        ended_at: datetime | None,
        responsible: ResponsibleParty | None,
        source_anchor: str,
        note: str,
        idempotency_key: str = "",
    ) -> StageNode:
        deadline = self._deadline_minutes(chain, spec)
        due_at = started_at + timedelta(minutes=deadline)
        node = StageNode(
            seq=spec.seq,
            stage=spec.stage,
            state=state,
            responsible=responsible,
            started_at=started_at,
            ended_at=ended_at,
            due_at=due_at,
            idempotency_key=idempotency_key,
            source_anchor=source_anchor,
            note=note,
            node_id=self._next_node_id(chain, spec.seq),
        )
        return node

    def _append_node(
        self,
        chain: BagChain,
        spec: StageSpec,
        *,
        state: StageState,
        started_at: datetime,
        ended_at: datetime | None,
        responsible: ResponsibleParty | None,
        source_anchor: str,
        note: str,
        idempotency_key: str = "",
    ) -> StageNode:
        node = self._make_node(
            chain,
            spec,
            state=state,
            started_at=started_at,
            ended_at=ended_at,
            responsible=responsible,
            source_anchor=source_anchor,
            note=note,
            idempotency_key=idempotency_key,
        )
        chain.add_stage(node)
        return node

    def _deadline_minutes(self, chain: BagChain, spec: StageSpec) -> int:
        """时限取值：急救袋次走缩短时限。

        **急救优先队列（Task 39）是这一口径的权威来源**；本模块只消费配置里的
        缺省值，不自己实现插队逻辑。
        """
        if chain.request.emergency:
            return spec.emergency_deadline_minutes
        return spec.deadline_minutes

    def _resolve_responsible(
        self, chain: BagChain, spec: StageSpec
    ) -> ResponsibleParty:
        """解析这一环的责任方。

        有钩子就问钩子（值班表接入后给具体当班人）；没有就**只归属到科室**
        （人未定）——**不猜人**。
        """
        if self._resolver is not None:
            resolved = self._resolver(chain, spec)
            if resolved is not None:
                return resolved
        dept = spec.resolve_dept(chain)
        return ResponsibleParty(staff_id="", dept=dept)

    def _emergency_exemption(self, chain: BagChain, spec: StageSpec) -> str:
        """急救袋次豁免前置审批（R3）。返回留痕文案；不豁免返回空串。

        依据：国卫医发〔2018〕8号 十七（二）3「医疗机构应当完善急救用血管理
        制度和流程，保障急救治疗需要」。急救用血等不得前置审批走完，因此这一
        环的确认点对急救袋次不再拦。

        **豁免只在开关打开且该袋确为急救时生效**（开关默认关闭），并且豁免
        **必须留痕**：节点备注与事件链里都写明「因急救标志豁免」与依据，
        不留空白——事后审核要能看出这一环为什么没签字。
        """
        if not self._exempt_emergency_confirmation:
            return ""
        if not spec.confirmation_point:
            return ""
        if not chain.request.is_emergency:
            return ""
        return (
            f"因急救标志豁免「{spec.stage}」的前置审批"
            "（依据：国卫医发〔2018〕8号 十七（二）3 急救用血管理制度和流程）"
        )

    def _confirmation_satisfied(
        self, chain: BagChain, spec: StageSpec
    ) -> tuple[bool, str]:
        """人工确认点是否落实。

        * ``consent`` —— 输血治疗知情同意：签署时间与签署人都在才算落实；
        * ``indication`` —— 适应证判断：签字医师与签字时间都在才算落实。

        缺任一 → 链停在待确认，**系统不代签、不自动放行**。

        急救袋次在豁免开关打开时不受这一拦（见 :meth:`_emergency_exemption`）。
        """
        if self._emergency_exemption(chain, spec):
            return True, ""
        if spec.confirmation_point == "consent":
            consent = chain.consent
            if consent.signed_at is None:
                return False, "缺输血治疗知情同意签署时间"
            if not consent.signed_by.strip():
                return False, "缺输血治疗知情同意签署人"
            return True, ""
        if spec.confirmation_point == "indication":
            indication = chain.indication
            if not indication.approved_by.strip():
                return False, "缺适应证判断医师签字"
            if indication.approved_at is None:
                return False, "缺适应证判断签字时间"
            return True, ""
        return True, ""

    def _order_inverted(self, chain: BagChain, spec: StageSpec) -> str:
        """环节时序检查：后一环的时点不能早于前面已经记下的时点。

        比的是**前面所有环节已记录的最晚时点**（发血时间、输血起止等），而不是
        只比紧邻的上一环——中间隔着「输中观察」这类没有单一时间戳的环节时，
        只比上一环会漏掉「输后管理早于输血结束」这种反转。

        返回空串表示没反转；否则返回一句人能看懂的话。
        """
        cfg = self.config_for(chain)
        if not spec.time_field or not chain.stages:
            return ""
        new_value = chain.get(spec.time_field)
        if not isinstance(new_value, datetime):
            return ""
        latest: datetime | None = None
        latest_stage = ""
        for earlier in cfg.stages:
            if earlier.seq >= spec.seq:
                break
            for field_name in (earlier.time_field, earlier.end_time_field):
                if not field_name:
                    continue
                value = chain.get(field_name)
                if not isinstance(value, datetime):
                    continue
                if latest is None or value > latest:
                    latest = value
                    latest_stage = earlier.stage
        if latest is None or new_value >= latest:
            return ""
        return (
            f"「{spec.stage}」的时点 {new_value:%Y-%m-%d %H:%M} 早于"
            f"「{latest_stage}」的 {latest:%Y-%m-%d %H:%M}，环节时序反转"
        )

    def _hold(
        self,
        chain: BagChain,
        *,
        seq: int,
        spec: StageSpec,
        code: str,
        reason: str,
        at: datetime,
        subject: str,
        detail: dict[str, Any] | None = None,
    ) -> AdvanceOutcome:
        """停在待确认：不动链上的节点状态，只留一条事件说明为什么没放行。

        **停在待确认**＝链的当前状态被标成「待确认」，界面上看得出在等谁。
        """
        current = chain.stages[-1] if chain.stages else None
        if current is not None and current.state != StageState.PENDING_CONFIRM:
            current.state = StageState.PENDING_CONFIRM
        cfg = self.config_for(chain)
        payload = dict(detail or {})
        payload.update(
            {
                "target_seq": seq,
                "target_stage": spec.stage,
                "reason": reason,
                "code": code,
                "config_version": cfg.version,
            }
        )
        self._append_event(
            chain,
            EVENT_STAGE_HELD,
            subject=subject,
            at=at,
            field_path=spec.anchor(cfg.version),
            detail=payload,
        )
        return AdvanceOutcome(
            bag_no=chain.bag_no,
            seq=seq,
            stage=spec.stage,
            status=STATUS_HELD,
            code=code,
            reason=reason,
            state=StageState.PENDING_CONFIRM,
            config_version=cfg.version,
            detail=payload,
        )

    def _append_event(
        self,
        chain: BagChain,
        kind: str,
        *,
        subject: str,
        at: datetime,
        detail: dict[str, Any],
        field_path: str = "",
    ) -> EventRecord:
        """往事件链追加一条记录。

        **只增不改**：事件链是审计凭据，历史不可改写。序号连续、不重。
        """
        payload = dict(detail)
        payload.setdefault("at", at.isoformat(sep=" "))
        digest = hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode(
                "utf-8"
            )
        ).hexdigest()[:16]
        record = EventRecord(
            seq=len(chain.events) + 1,
            kind=kind,
            bag_no=chain.bag_no,
            at=at,
            subject=subject,
            source_hash=digest,
            field_path=field_path,
            detail=payload,
        )
        chain.add_event(record)
        return record
