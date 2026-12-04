"""EMR 写回客户端（出站 ④）：字段规范、幂等键与请求可追溯。

写回电子病历是本产品「改变真实业务状态」的落点——**受理台上的红与绿，
最终要落到对端的一份正式记录上**。写回的不是日志，是**病案里的一条记录**，
所以三件事必须先定死，不是发出去再看：

1. **字段规范**：每种写回类型（输后管理 / 不良反应）有**一份**字段规范，
   字段名、类型、必填与取值来源全部写死在 :data:`POST_MANAGEMENT_SPEC` 与
   :data:`ADVERSE_EVENT_SPEC` 里。报文由规范**生成**，不是由代码随手拼的——
   规范改了，改一处；报文里的键永远是对端认的那一套。
2. **幂等键**：袋号 + 写回类型。同一袋同一类型**只允许有一份记录**——床旁
   重复回传、常驻巡检重复触发、进程重启后重放，都归到同一个键上。键用
   **ASCII 代号**拼（``post-management`` / ``adverse-event``）：幂等键要放进
   HTTP 请求头，中文会当场把报文编码打断。
3. **请求可追溯**：每次写回记**请求体哈希**、**响应码**、**目标资源 id** 与
   **发起时间**。这四项是对账（任务 37）与审核底稿（任务 40）的凭据——
   「这条链说写回了，对端到底存了哪条记录」必须答得上来。

**写回范围**：只写**业务记录与结论**——袋号、申请单号、申请科室、环节
时间线、观察条目、处置结论。**不写诊断与治疗建议**（本产品不出临床合理性
结论，:data:`FORBIDDEN_PAYLOAD_KEYS` 把这条钉死），**不写患者姓名与住院号**
（连 ``patient_ref`` 都不带——它是住院号后四位加哈希，带出去等于带出去
住院号片段）。这两条由 :func:`assert_writeback_scope` 在**报文生成时**逐键
核对，不靠人自觉。

对应源产品客户端 crate 协议层的**具名编码**口径
（``github_ref/vllm/rust/src/engine-core-client/src/protocol/mod.rs::encode_msgpack``
用 ``to_vec_named``——**按字段名编码**，不靠位置）与**失败时报「目标类型 +
值回显」**的口径（同文件 ``Error::Encode { target_type, message }`` 把失败
的型名与值原样带出来）：本模块的报文按**字段规范具名生成**，字段不合规时
报的是「**字段路径 + 期望 + 实得**」，不是一句「导入失败」。

凭据只从环境变量读（``EMR_BASE_URL`` / ``EMR_API_TOKEN``），源码里一个凭据
字面量都不留。
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Mapping, Sequence
from urllib.parse import quote

from ..models import BagChain, assert_redacted
from ..outbound import (
    CHANNEL_EMR,
    Deliverer,
    DeliveryOutcome,
    OutboundRequest,
    not_configured_failure,
)

__all__ = [
    "ADVERSE_EVENT_SPEC",
    "EMR_RECORDS_QUERY_PARAM",
    "EMR_WRITEBACK_PATH",
    "FORBIDDEN_PAYLOAD_KEYS",
    "POST_MANAGEMENT_SPEC",
    "RECORD_KIND_ADVERSE",
    "RECORD_KIND_POST",
    "WRITEBACK_ERROR_CODES",
    "WRITEBACK_TYPE_ADVERSE",
    "WRITEBACK_TYPE_CODES",
    "WRITEBACK_TYPE_POST",
    "EmrFetchResult",
    "EmrWritebackClient",
    "WritebackField",
    "WritebackResult",
    "WritebackScopeError",
    "WritebackSpec",
    "WritebackSpecError",
    "WritebackTrace",
    "assert_writeback_scope",
    "build_payload",
    "idempotency_key_for",
    "payload_hash",
    "spec_for",
    "spec_table",
    "stage_payload",
]


#: 写回 EMR 的资源路径。对端按这个路径收「临床用血记录」。
EMR_WRITEBACK_PATH = "/api/clinical/transfusion/records"

#: 回读（对账）时的查询参数名：对端按袋号把这条袋的记录筛出来。
EMR_RECORDS_QUERY_PARAM = "bag_no"

#: 两种写回类型。**同一袋次同一环节只写一条**：链上有不良反应时写不良反应
#: 记录，取代输后管理记录，不两条并列。
WRITEBACK_TYPE_POST = "输后管理"
WRITEBACK_TYPE_ADVERSE = "不良反应"

#: 写回类型的 ASCII 代号。**幂等键要放进 HTTP 请求头，只能用 ASCII**——
#: 直接拿中文类型去拼键，出站会当场抛 UnicodeEncodeError，报文根本发不出去。
#: 中文类型仍然原样写进报文正文（JSON 是 UTF-8，装得下）。
WRITEBACK_TYPE_CODES: dict[str, str] = {
    WRITEBACK_TYPE_POST: "post-management",
    WRITEBACK_TYPE_ADVERSE: "adverse-event",
}

#: 对端按「记录类别」把这份记录分派到不同的表单/视图。
RECORD_KIND_POST = "transfusion_post_management"
RECORD_KIND_ADVERSE = "transfusion_adverse_event"

#: **不许进写回报文的键**：本产品只写业务记录与结论，不出诊断与治疗建议。
#: 键名命中即拒发（不是发出去再删——发出去就是落进病历了）。
FORBIDDEN_PAYLOAD_KEYS: frozenset[str] = frozenset(
    {
        "diagnosis",
        "diagnosis_text",
        "diagnosis_code",
        "诊断",
        "诊断意见",
        "诊断结论",
        "treatment",
        "treatment_plan",
        "treatment_advice",
        "治疗",
        "治疗方案",
        "治疗建议",
        "advice",
        "suggestion",
        "prescription",
        "order_content",
        "医嘱",
        "医嘱内容",
        "用药建议",
    }
)

#: 写回层固定错误码表（码不随文案变；前端、导出物与对账引用同一张表）。
WRITEBACK_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_WRITEBACK_FIELD_MISSING": {
        "含义": "写回报文缺必填字段（按字段规范逐项核对）",
        "处置": "按报文里点名的字段补齐源头记录后重发；同一报文重试没有意义",
    },
    "E_WRITEBACK_FIELD_TYPE": {
        "含义": "写回报文某个字段的形态与字段规范不符",
        "处置": "按报文里回显的期望形态修正源头数据；不要靠重试掩盖",
    },
    "E_WRITEBACK_SCOPE_VIOLATION": {
        "含义": "写回内容越界：出现了诊断/治疗建议或患者标识",
        "处置": "去掉越界字段再发；本产品只写业务记录与结论",
    },
    "E_WRITEBACK_TYPE_UNKNOWN": {
        "含义": "写回类型不认识（既不是输后管理也不是不良反应）",
        "处置": "按字段规范登记新的写回类型后再发",
    },
    "E_WRITEBACK_PENDING": {
        "含义": "这一笔写回还欠着（在待办队列里，等退避到点重发）",
        "处置": "查受理台「写回积压」栏；欠着的写回没销账前，链不算闭环",
    },
    "E_WRITEBACK_NOT_CONFIGURED": {
        "含义": "EMR 写回地址或令牌未配置",
        "处置": "按启动自检提示补齐 EMR_BASE_URL / EMR_API_TOKEN 后重启",
    },
    "E_WRITEBACK_CREDENTIAL_INVALID": {
        "含义": "EMR 写回令牌含非 ASCII 字符，放不进 HTTP 请求头",
        "处置": "换成 ASCII 令牌（院内接口令牌本来就该是 ASCII）；换之前写回不算成功",
    },
    "E_WRITEBACK_RESPONSE_INVALID": {
        "含义": "回读对端记录时，对端回了 2xx，但正文不是可认的记录列表",
        "处置": "核对该记录接口的返回格式；本轮不把「读不懂」当成「对端没有记录」",
    },
    "E_WRITEBACK_NO_PENDING": {
        "含义": "人工重放时找不到这笔写回欠账（已写回成功，或这条链还没到写回的时候）",
        "处置": "先查写回台账与待办清单确认这笔欠账在不在；别把「不存在」当成「失败了」",
    },
}


# ---------------------------------------------------------------------------
# 错误
# ---------------------------------------------------------------------------


class WritebackSpecError(RuntimeError):
    """写回字段规范不满足。

    错误里带**字段路径**与**实得值**：现场要靠这两个当场翻到是哪一栏不对，
    只报一句「导入失败」等于没报。
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = "E_WRITEBACK_FIELD_MISSING",
        field_path: str = "",
        value: Any = None,
        writeback_type: str = "",
    ) -> None:
        self.code = code
        self.message = message
        self.field_path = field_path
        self.value = value
        self.writeback_type = writeback_type
        super().__init__(self.render())

    def render(self) -> str:
        parts = [f"[{self.code}] {self.message}"]
        if self.writeback_type:
            parts.append(f"写回类型={self.writeback_type}")
        if self.field_path:
            parts.append(f"字段路径={self.field_path}")
        if self.value is not None:
            parts.append(f"实际值={self.value!r}")
        return "；".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": str(self),
            "field_path": self.field_path,
            "value": self.value,
            "writeback_type": self.writeback_type,
        }


class WritebackScopeError(WritebackSpecError):
    """写回内容越界（诊断/治疗建议，或患者标识）。"""

    def __init__(
        self,
        message: str,
        *,
        field_path: str = "",
        value: Any = None,
        writeback_type: str = "",
    ) -> None:
        super().__init__(
            message,
            code="E_WRITEBACK_SCOPE_VIOLATION",
            field_path=field_path,
            value=value,
            writeback_type=writeback_type,
        )


# ---------------------------------------------------------------------------
# 字段规范
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WritebackField:
    """写回报文里的一个字段。

    ``path`` 是**取值来源**——源视图里的点分路径（``request.request_no``）。
    报文由规范生成：规范里没有的键，报文里就不会有；规范里写了的键，
    报文里一定有（取值空则写空串，**键位是定的**）。
    """

    name: str
    label: str
    path: str
    kind: str = "text"
    required: bool = False
    note: str = ""


@dataclass(frozen=True)
class WritebackSpec:
    """一种写回类型的字段规范。"""

    writeback_type: str
    record_kind: str
    description: str
    fields: tuple[WritebackField, ...]
    constants: Mapping[str, Any] = field(default_factory=dict)

    def field_names(self) -> tuple[str, ...]:
        return tuple(item.name for item in self.fields)

    def required_names(self) -> tuple[str, ...]:
        return tuple(item.name for item in self.fields if item.required)

    def to_dict(self) -> dict[str, Any]:
        return {
            "writeback_type": self.writeback_type,
            "record_kind": self.record_kind,
            "description": self.description,
            "fields": [
                {
                    "name": item.name,
                    "label": item.label,
                    "path": item.path,
                    "kind": item.kind,
                    "required": item.required,
                    "note": item.note,
                }
                for item in self.fields
            ],
        }


#: 两种写回类型**共用**的字段。键位在这张表里定死，报文键序与键名不再随
#: 代码改动而漂移——对端按这套字段名做校验与落表。
_COMMON_FIELDS: tuple[WritebackField, ...] = (
    WritebackField("bag_no", "血袋号", "bag_no", "text", True, "主键：全链绑定于此"),
    WritebackField("request_no", "用血申请单号", "request.request_no", "text", True, "对端按它关联医嘱与费用"),
    WritebackField("requesting_dept", "申请科室", "request.requesting_dept", "text", True, "责任科室"),
    WritebackField("priority", "用血优先级", "request.priority", "text", False, "常规 / 急救"),
    WritebackField("emergency", "是否急救用血", "request.emergency", "bool", False, "急救走优先通道"),
    WritebackField("writeback_type", "写回类型", "meta.writeback_type", "text", True, "输后管理 / 不良反应"),
    WritebackField("record_kind", "记录类别", "meta.record_kind", "text", True, "对端按它分派表单"),
    WritebackField("closed", "写回时是否已闭环", "meta.closed", "bool", True, "写回这一刻链尚未闭环"),
    WritebackField("config_version", "环节配置版本", "meta.config_version", "text", False, "九环节配置版本，随记录留痕"),
    WritebackField("written_at", "写回发起时间", "meta.written_at", "datetime", True, ""),
    WritebackField("stages", "九环节时间线", "stages", "list", True, "每环带责任方与起止时间"),
    WritebackField("observations", "输中观察条目", "observations", "list", False, "只留观察项与记录人，不带脱敏标识"),
    WritebackField("post_management", "输后管理", "post_management", "object", False, "执行人 / 执行时间 / 观察结论"),
)

#: 不良反应记录**多出来**的那一块。
_ADVERSE_FIELDS: tuple[WritebackField, ...] = (
    WritebackField("adverse_event", "输血不良反应", "adverse_event", "object", True, "出现即强制开处置分支（R4）"),
)

#: 输后管理记录规范
POST_MANAGEMENT_SPEC = WritebackSpec(
    writeback_type=WRITEBACK_TYPE_POST,
    record_kind=RECORD_KIND_POST,
    description="输后管理记录：链走到输血后管理时写回对端",
    fields=_COMMON_FIELDS,
)

#: 不良反应记录规范（**取代**输后管理记录，两类不并列）
ADVERSE_EVENT_SPEC = WritebackSpec(
    writeback_type=WRITEBACK_TYPE_ADVERSE,
    record_kind=RECORD_KIND_ADVERSE,
    description="输血不良反应记录：链上出现不良反应时写回，取代输后管理记录",
    fields=_COMMON_FIELDS + _ADVERSE_FIELDS,
)

_SPECS: dict[str, WritebackSpec] = {
    POST_MANAGEMENT_SPEC.writeback_type: POST_MANAGEMENT_SPEC,
    ADVERSE_EVENT_SPEC.writeback_type: ADVERSE_EVENT_SPEC,
}


def spec_for(writeback_type: str) -> WritebackSpec:
    """取一种写回类型的字段规范。类型不认识即报错（不静默降级成输后管理）。"""
    spec = _SPECS.get(writeback_type)
    if spec is None:
        raise WritebackSpecError(
            f"不认识的写回类型 {writeback_type!r}："
            f"只登记了 {'、'.join(sorted(_SPECS))}",
            code="E_WRITEBACK_TYPE_UNKNOWN",
            field_path="writeback_type",
            value=writeback_type,
            writeback_type=writeback_type,
        )
    return spec


def spec_table() -> list[dict[str, Any]]:
    """字段规范表（导出物与 README 的「命令 / API」一节共用同一份）。"""
    return [spec.to_dict() for spec in _SPECS.values()]


# ---------------------------------------------------------------------------
# 取数视图与报文生成
# ---------------------------------------------------------------------------


def _iso(value: Any) -> str:
    """时间 → ``YYYY-MM-DD HH:MM``（认不得就原样留空，不静默纠正）。"""
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    text = str(value or "").strip()
    return text


def stage_payload(node: Any) -> dict[str, Any]:
    """环节节点的写回形态（带责任方与起止时间，不带患者标识）。"""
    return {
        "seq": node.seq,
        "stage": node.stage,
        "state": node.state.value,
        "responsible": node.responsible.display if node.responsible else "",
        "started_at": _iso(node.started_at),
        "ended_at": _iso(node.ended_at),
        "due_at": _iso(node.due_at),
    }


def observation_payload(item: Any) -> dict[str, Any]:
    """观察条目的写回形态。

    **不带 ``patient_ref``**：观察段自带的脱敏标识是住院号后四位加哈希，
    带出去等于带出去住院号片段。
    """
    return {
        "observation_item": item.item,
        "observation_value": item.value,
        "observed_at": _iso(item.observed_at),
        "recorder": item.recorder,
        "source_row": item.source_row,
    }


def source_view(
    chain: BagChain, *, at: datetime, spec: WritebackSpec
) -> dict[str, Any]:
    """把袋链投影成写回字段规范的**取数视图**。

    视图里**只有业务事实**：袋号、申请、环节、观察、处置。**没有患者标识**
    ——连 ``patient_ref`` 都不进视图，所以它不可能顺着报文流出去。
    """
    request = chain.request
    adverse = chain.adverse_event
    return {
        "bag_no": chain.bag_no,
        "request": {
            "request_no": request.request_no,
            "requesting_dept": request.requesting_dept,
            "priority": request.priority,
            "emergency": request.emergency,
        },
        "meta": {
            "writeback_type": spec.writeback_type,
            "record_kind": spec.record_kind,
            "closed": False,
            "config_version": str(chain.fields.get("config_version") or ""),
            "written_at": at.isoformat(sep=" "),
        },
        "stages": [stage_payload(node) for node in chain.stages],
        "observations": [observation_payload(item) for item in chain.observations],
        "post_management": {
            "managed_at": _iso(chain.fields.get("post_management_at")),
            "managed_by": str(chain.fields.get("post_management_by") or ""),
            "observation_summary": str(chain.fields.get("observation_summary") or ""),
            "outcome": str(chain.fields.get("post_management_outcome") or ""),
        },
        "adverse_event": {
            "event_type": adverse.event_type,
            "occurred_at": _iso(adverse.occurred_at),
            "reported_by": adverse.reported_by,
            "reported_to_dept": adverse.reported_to_dept,
            "disposition_measure": adverse.disposition_measure,
            "disposition_at": _iso(adverse.disposition_at),
            "outcome": adverse.outcome,
        },
    }


def _lookup(view: Mapping[str, Any], path: str) -> Any:
    """按点分路径取值（取不到就 ``None``，不抛异常）。"""
    current: Any = view
    for part in path.split("."):
        if isinstance(current, Mapping):
            current = current.get(part)
        else:
            return None
    return current


def _coerce(value: Any, kind: str) -> Any:
    """按字段规范给的类型归一取值。"""
    if kind == "text":
        if value is None:
            return ""
        if isinstance(value, bool):
            return "是" if value else "否"
        return str(value)
    if kind == "datetime":
        return _iso(value)
    if kind == "int":
        if value in (None, ""):
            return 0
        try:
            return int(value)
        except (TypeError, ValueError):
            raise WritebackSpecError(
                f"字段类型应为整数，实得 {value!r}",
                code="E_WRITEBACK_FIELD_TYPE",
                field_path="",
                value=value,
            ) from None
    if kind == "bool":
        return bool(value)
    if value is None:
        return [] if kind == "list" else {}
    return value


def _is_empty(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, tuple, dict, set)):
        return len(value) == 0
    return False


def assert_writeback_scope(
    payload: Any, *, writeback_type: str = "", patient_refs: Sequence[str] = ()
) -> None:
    """核对报文**没有越界**：诊断/治疗建议、患者标识一律不许出现。

    三道闸：

    1. **键名**——命中 :data:`FORBIDDEN_PAYLOAD_KEYS` 即拒发；
    2. **键名**——命中患者标识字段名（``assert_redacted``）即拒发；
    3. **值**——报文里不许出现 ``patient_ref`` 的原值（住院号片段带出去
       等于带出去住院号）。

    越界在**生成报文时**就拒，不靠发出去再删——发出去就是落进病历了。
    """
    for key in _walk_keys(payload):
        if key in FORBIDDEN_PAYLOAD_KEYS:
            raise WritebackScopeError(
                f"写回内容越界：字段 {key!r} 属于诊断/治疗建议，不许写回 EMR",
                field_path=key,
                value=key,
                writeback_type=writeback_type,
            )
    try:
        assert_redacted(payload)
    except Exception as exc:  # RedactionError
        raise WritebackScopeError(
            f"写回内容含患者标识：{exc}",
            field_path="",
            value="",
            writeback_type=writeback_type,
        ) from exc

    text = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    for ref in patient_refs:
        ref = str(ref or "").strip()
        if ref and ref in text:
            raise WritebackScopeError(
                f"写回内容含脱敏标识原值 {ref!r}",
                field_path="",
                value=ref,
                writeback_type=writeback_type,
            )


def _walk_keys(payload: Any) -> list[str]:
    """递归列出所有键名。"""
    keys: list[str] = []
    if isinstance(payload, Mapping):
        for key, value in payload.items():
            keys.append(str(key))
            keys.extend(_walk_keys(value))
    elif isinstance(payload, (list, tuple)):
        for item in payload:
            keys.extend(_walk_keys(item))
    return keys


def build_payload(
    chain: BagChain,
    writeback_type: str,
    *,
    at: datetime | None = None,
    spec: WritebackSpec | None = None,
) -> dict[str, Any]:
    """按字段规范生成写回报文。

    报文**由规范生成**：规范里没有的键不会出现，规范里写了的键一定在
    （取不到值就写空串——**键位是定的**，对端按这套字段名校验与落表）。
    必填字段取不到值即报错，报错点名**字段路径**与**实得值**。
    """
    moment = at or datetime.now()
    chosen = spec or spec_for(writeback_type)
    view = source_view(chain, at=moment, spec=chosen)
    payload: dict[str, Any] = {}
    for item in chosen.fields:
        value = _coerce(_lookup(view, item.path), item.kind)
        if item.required and _is_empty(value):
            raise WritebackSpecError(
                f"写回必填字段缺失：{item.label}（{item.name}）",
                code="E_WRITEBACK_FIELD_MISSING",
                field_path=item.name,
                value=value,
                writeback_type=chosen.writeback_type,
            )
        payload[item.name] = value
    assert_writeback_scope(
        payload,
        writeback_type=chosen.writeback_type,
        patient_refs=_patient_refs(chain),
    )
    return payload


def _patient_refs(chain: BagChain) -> list[str]:
    """链上出现过的脱敏标识（值级核对用）。"""
    refs: list[str] = []
    for value in (
        chain.patient_ref,
        chain.request.patient_ref,
        chain.procedure.patient_ref,
    ):
        text = str(value or "").strip()
        if text:
            refs.append(text)
    for item in chain.observations:
        text = str(getattr(item, "patient_ref", "") or "").strip()
        if text:
            refs.append(text)
    return refs


def payload_hash(payload: Mapping[str, Any]) -> str:
    """请求体哈希（对账凭据：同一份报文永远同一个哈希）。

    规范化后再算——键序无关，所以对端重排 JSON 字段不会让哈希变。
    """
    canonical = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def idempotency_key_for(bag_no: str, writeback_type: str) -> str:
    """幂等键：袋号 + 写回类型的 ASCII 代号。

    键是**纯 ASCII**：它要放进 HTTP 请求头，中文会把报文编码打断。

    袋号格式不统一——有的院内台账的袋号带中文前缀或空格，直接进请求头会
    当场抛 UnicodeEncodeError，报文根本发不出去。所以袋号先折成
    :func:`_key_part`：**同一袋号永远折成同一个键**（哈希后 16 位），
    不同袋号不撞。
    """
    code = WRITEBACK_TYPE_CODES.get(writeback_type)
    if code is None:
        raise WritebackSpecError(
            f"不认识的写回类型 {writeback_type!r}：算不出幂等键",
            code="E_WRITEBACK_TYPE_UNKNOWN",
            field_path="writeback_type",
            value=writeback_type,
            writeback_type=writeback_type,
        )
    return f"{_key_part(bag_no)}:{code}"


def _key_part(bag_no: str) -> str:
    """把袋号折成**能进 HTTP 头**的键片段。

    纯 ASCII 且只含字母数字与 ``-_.`` 的袋号原样保留（键要人眼认得出）；
    其余（中文前缀、空格、斜杠等）折成「安全前缀 + 哈希前 16 位」——
    仍然是**稳定且唯一**的，同一袋号永远同一个键。
    """
    text = str(bag_no or "").strip()
    if not text:
        return "bag-unknown"
    safe = "".join(
        ch for ch in text if ch.isascii() and (ch.isalnum() or ch in "-_.")
    )
    if safe == text:
        return text
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]
    return f"{safe}-{digest}" if safe else f"bag-{digest}"


# ---------------------------------------------------------------------------
# 结论与留痕
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WritebackTrace:
    """一次写回的**可追溯留痕**（对账与审核底稿的凭据）。

    四项必答：请求体哈希、响应码、目标资源 id、发起时间。
    """

    bag_no: str
    writeback_type: str
    idempotency_key: str
    request_body_hash: str
    method: str
    url: str
    started_at: datetime
    finished_at: datetime
    status_code: int = 0
    target_resource_id: str = ""
    ok: bool = False
    written: bool = False
    code: str = ""
    reason: str = ""
    request_id: str = ""
    elapsed_ms: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "writeback_type": self.writeback_type,
            "idempotency_key": self.idempotency_key,
            "request_body_hash": self.request_body_hash,
            "method": self.method,
            "url": self.url,
            "started_at": self.started_at.isoformat(sep=" "),
            "finished_at": self.finished_at.isoformat(sep=" "),
            "status_code": self.status_code,
            "target_resource_id": self.target_resource_id,
            "ok": self.ok,
            "written": self.written,
            "code": self.code,
            "reason": self.reason,
            "request_id": self.request_id,
            "elapsed_ms": self.elapsed_ms,
        }


@dataclass(frozen=True)
class WritebackResult:
    """一次写回的结论。

    ``outcome`` 是出站结论（送达 / 失败原因 / 处置动作），``trace`` 是留痕。
    ``written`` 是「东西是不是已经在对端」——幂等键重复也算已写回。
    """

    bag_no: str
    writeback_type: str
    idempotency_key: str
    payload: Mapping[str, Any]
    request_body_hash: str
    trace: WritebackTrace
    outcome: DeliveryOutcome
    deduplicated: bool = False

    @property
    def ok(self) -> bool:
        return self.outcome.ok

    @property
    def written(self) -> bool:
        return self.outcome.written

    @property
    def target_resource_id(self) -> str:
        return self.trace.target_resource_id

    @property
    def code(self) -> str:
        return self.outcome.failure.code if self.outcome.failure else ""

    @property
    def reason(self) -> str:
        return self.outcome.reason

    @property
    def disposition(self) -> str:
        return self.outcome.disposition

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "writeback_type": self.writeback_type,
            "idempotency_key": self.idempotency_key,
            "request_body_hash": self.request_body_hash,
            "target_resource_id": self.target_resource_id,
            "ok": self.ok,
            "written": self.written,
            "deduplicated": self.deduplicated,
            "code": self.code,
            "reason": self.reason,
            "disposition": self.disposition,
            "trace": self.trace.to_dict(),
        }


# ---------------------------------------------------------------------------
# 客户端
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EmrFetchResult:
    """一次**回读**（对账用）的结论。

    对账要问的是「对端到底存没存这条记录」——这跟写回是**两个方向**的请求：
    写回是 POST，回读是 GET。

    **回读失败 ≠ 对端没有记录**：这两件事混起来，会把一份好端端躺在病历里
    的记录报成「丢失」，然后让人去重放写回。所以回读失败时这里返回
    ``ok=False`` 与失败原因，由对账口径决定怎么报（报「通道不可达」，
    不报「记录丢失」）。
    """

    bag_no: str
    ok: bool
    records: tuple[dict[str, Any], ...] = ()
    #: 正文**是不是可认的记录列表**。``False`` 表示对端回了 2xx 但内容读不懂
    #: ——这跟「读到了，里面一条都没有」是两回事，不能混。
    parsed: bool = True
    status_code: int = 0
    code: str = ""
    reason: str = ""
    disposition: str = ""
    request_id: str = ""
    elapsed_ms: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "ok": self.ok,
            "record_count": len(self.records),
            "parsed": self.parsed,
            "status_code": self.status_code,
            "code": self.code,
            "reason": self.reason,
            "disposition": self.disposition,
            "request_id": self.request_id,
            "elapsed_ms": self.elapsed_ms,
        }


class EmrWritebackClient:
    """EMR 写回客户端。

    参数
    ----
    deliverer:
        出站投递口（复用 :mod:`blood_audit.outbound` 的失败分类与固定错误码）。
    base_url:
        写回地址（``EMR_BASE_URL``）。**本类不读环境变量**，凭据由调用方读出
        出来传进来——源码里一个凭据字面量都不留。
    token:
        写回令牌（``EMR_API_TOKEN``）。
    timeout_seconds:
        单次写回的超时（秒）。院内 EMR 与院内消息的超时要求不一样。
    path:
        写回资源路径。院内 EMR 的接口前缀不同就改这里。

    **不重试**：重试是 pending_writeback 队列的活（指数退避 + 上限 + 转人工）。
    本类只回答「这一次成没成、东西在不在对端、留了什么痕」。
    """

    def __init__(
        self,
        deliverer: Deliverer,
        base_url: str = "",
        token: str = "",
        *,
        timeout_seconds: float = 10.0,
        path: str = EMR_WRITEBACK_PATH,
    ) -> None:
        self._deliverer = deliverer
        self._base_url = (base_url or "").strip()
        self._token = (token or "").strip()
        self._timeout = float(timeout_seconds)
        self._path = path or EMR_WRITEBACK_PATH
        self._results: dict[str, WritebackResult] = {}
        self._traces: list[WritebackTrace] = []
        self._deduplicated_count = 0
        self._lock = threading.RLock()

    # -- 构造 -------------------------------------------------------------

    @classmethod
    def from_env(
        cls,
        deliverer: Deliverer,
        env: Mapping[str, str] | None = None,
        **kwargs: Any,
    ) -> "EmrWritebackClient":
        """从**环境变量**读凭据（``EMR_BASE_URL`` / ``EMR_API_TOKEN``）。

        进程配置走 :func:`blood_audit.config.load_settings` 时用
        :meth:`from_settings`；独立跑批脚本时用这个。
        """
        source = os.environ if env is None else env
        return cls(
            deliverer,
            source.get("EMR_BASE_URL", ""),
            source.get("EMR_API_TOKEN", ""),
            **kwargs,
        )

    @classmethod
    def from_settings(
        cls,
        deliverer: Deliverer,
        settings: Any,
        **kwargs: Any,
    ) -> "EmrWritebackClient":
        """从进程配置（:class:`blood_audit.config.Settings`）取凭据。"""
        return cls(
            deliverer,
            settings.get("EMR_BASE_URL"),
            settings.get("EMR_API_TOKEN"),
            **kwargs,
        )

    # -- 只读视图 ---------------------------------------------------------

    @property
    def base_url(self) -> str:
        return self._base_url

    @property
    def path(self) -> str:
        return self._path

    @property
    def configured(self) -> bool:
        """写回地址配了没有。**没配不是「坏了」**，是还没启用。"""
        return bool(self._base_url)

    def url(self) -> str:
        """完整写回地址。"""
        return f"{self._base_url.rstrip('/')}{self._path}"

    def traces(self) -> list[WritebackTrace]:
        """写回留痕（**只增不改**）。"""
        with self._lock:
            return list(self._traces)

    def trace_for(self, bag_no: str, writeback_type: str | None = None) -> WritebackTrace | None:
        """某袋最近一条写回留痕。"""
        found: WritebackTrace | None = None
        for trace in self.traces():
            if trace.bag_no != bag_no:
                continue
            if writeback_type is not None and trace.writeback_type != writeback_type:
                continue
            found = trace
        return found

    def result_for(self, bag_no: str, writeback_type: str | None = None) -> WritebackResult | None:
        """某袋最近一条写回结论。"""
        with self._lock:
            found: WritebackResult | None = None
            for key, result in self._results.items():
                if result.bag_no != bag_no:
                    continue
                if writeback_type is not None and result.writeback_type != writeback_type:
                    continue
                found = result
            return found

    def stats(self) -> dict[str, Any]:
        """写回台账总览（受理台接口与运行摘要读这一份）。"""
        traces = self.traces()
        with self._lock:
            deduplicated = self._deduplicated_count
        return {
            "configured": self.configured,
            "base_url": self._base_url,
            "path": self._path,
            "total": len(traces),
            "written": len([t for t in traces if t.written]),
            "failed": len([t for t in traces if not t.written]),
            "deduplicated": deduplicated,
            "records": [trace.to_dict() for trace in traces],
        }

    # -- 报文与请求 --------------------------------------------------------

    def idempotency_key(self, bag_no: str, writeback_type: str) -> str:
        """幂等键：袋号 + 写回类型。"""
        return idempotency_key_for(bag_no, writeback_type)

    def build_payload(
        self,
        chain: BagChain,
        writeback_type: str,
        *,
        at: datetime | None = None,
    ) -> dict[str, Any]:
        """按字段规范生成报文。"""
        return build_payload(chain, writeback_type, at=at)

    def build_request(
        self,
        chain: BagChain,
        writeback_type: str,
        *,
        at: datetime | None = None,
        payload: Mapping[str, Any] | None = None,
    ) -> OutboundRequest:
        """拼出写回请求（HTTP POST + JSON）。

        幂等键进请求头（``Idempotency-Key``）——对端据此判重；令牌进
        ``Authorization``。**凭据不出现在报文正文里**。
        """
        moment = at or datetime.now()
        body = dict(payload) if payload is not None else self.build_payload(
            chain, writeback_type, at=moment
        )
        return self.build_request_from_payload(
            chain.bag_no, writeback_type, body, at=moment
        )

    def build_request_from_payload(
        self,
        bag_no: str,
        writeback_type: str,
        payload: Mapping[str, Any],
        *,
        at: datetime | None = None,
    ) -> OutboundRequest:
        """按**已有的报文**拼出写回请求（重试走这条）。

        请求头、幂等键与凭据头的真源只有这一处：正常写回与退避重试发出去
        的请求长得一模一样，区别只在**报文从哪来**（现场现拼 vs 队列里存
        下来的那一份）。
        """
        moment = at or datetime.now()
        key = idempotency_key_for(bag_no, writeback_type)
        headers = {
            "Content-Type": "application/json",
            "Idempotency-Key": key,
        }
        if self._token:
            # **HTTP 请求头只能是 ASCII**：令牌里混进中文会当场抛
            # UnicodeEncodeError，报文根本发不出去——而且那个异常不是
            # httpx 的 HTTPError，出站层接不住，会一路崩到受理请求里。
            # 所以在这里折成一次**看得见的失败**，不当成崩溃。
            if not self._token.isascii():
                raise WritebackSpecError(
                    "EMR 写回令牌含非 ASCII 字符，放不进 HTTP 请求头",
                    code="E_WRITEBACK_CREDENTIAL_INVALID",
                    field_path="EMR_API_TOKEN",
                    value="***",
                    writeback_type=writeback_type,
                )
            headers["Authorization"] = f"Bearer {self._token}"
        return OutboundRequest(
            channel=CHANNEL_EMR,
            url=self.url(),
            method="POST",
            headers=headers,
            body=dict(payload),
            idempotency_key=key,
            timeout_seconds=self._timeout,
        )

    # -- 主入口 ------------------------------------------------------------

    def write(
        self,
        chain: BagChain,
        writeback_type: str,
        *,
        at: datetime | None = None,
    ) -> WritebackResult:
        """把一条链的写回记录**真的发出去**，并给出结论与留痕。

        **同键重复提交不产生第二份记录**：同一个幂等键已经写成功过，本次
        直接返回首次的结论与目标资源 id，**不再发第二个请求**。上一次失败
        的不拦——失败要能重试（重试与退避是 pending_writeback 队列的活）。
        """
        moment = at or datetime.now()
        spec = spec_for(writeback_type)
        key = idempotency_key_for(chain.bag_no, writeback_type)

        with self._lock:
            cached = self._results.get(key)
        if cached is not None and cached.written:
            with self._lock:
                self._deduplicated_count += 1
            return replace(cached, deduplicated=True)

        payload = self.build_payload(chain, writeback_type, at=moment)
        return self._send_payload(
            chain.bag_no, writeback_type, payload, key, moment
        )

    def replay(
        self,
        bag_no: str,
        writeback_type: str,
        payload: Mapping[str, Any],
        *,
        at: datetime | None = None,
    ) -> WritebackResult:
        """**重发同一份报文**（写回待办队列的退避重试走这里）。

        与 :meth:`write` 的区别只有一处：报文从哪来。这里用的是队列里存
        下来的那一份——**同一份报文再发一次**，不是按现在的链重新拼一份。
        链可能已经往前走（甚至已经作废），重新拼出来的不是同一条记录。

        幂等键照旧带在请求头里：对端据此判重，重发不会长出第二份记录。
        """
        moment = at or datetime.now()
        key = idempotency_key_for(bag_no, writeback_type)
        return self._send_payload(bag_no, writeback_type, dict(payload), key, moment)

    def _send_payload(
        self,
        bag_no: str,
        writeback_type: str,
        payload: Mapping[str, Any],
        key: str,
        moment: datetime,
    ) -> WritebackResult:
        """发一次写回并给出结论与留痕（首次写回与退避重试共用的那一条路）。"""
        body_hash = payload_hash(payload)
        request = self.build_request_from_payload(
            bag_no, writeback_type, payload, at=moment
        )

        started = datetime.now()
        if not self.configured:
            # 地址没配：不算「写成功了」，也不静默跳过——按失败记账，链因此
            # 进不了已闭环，审核岗看得见这条链还欠一次写回。
            outcome = DeliveryOutcome(
                channel=CHANNEL_EMR,
                idempotency_key=key,
                ok=False,
                failure=not_configured_failure(CHANNEL_EMR),
            )
        else:
            outcome = self._deliverer.deliver(request)
        finished = datetime.now()

        trace = WritebackTrace(
            bag_no=bag_no,
            writeback_type=writeback_type,
            idempotency_key=key,
            request_body_hash=body_hash,
            method=request.method,
            url=request.url,
            started_at=started,
            finished_at=finished,
            status_code=outcome.status_code,
            target_resource_id=outcome.target_resource_id,
            ok=outcome.ok,
            written=outcome.written,
            code=outcome.failure.code if outcome.failure else "",
            reason=outcome.reason,
            request_id=outcome.request_id,
            elapsed_ms=outcome.elapsed_ms,
        )
        result = WritebackResult(
            bag_no=bag_no,
            writeback_type=writeback_type,
            idempotency_key=key,
            payload=payload,
            request_body_hash=body_hash,
            trace=trace,
            outcome=outcome,
        )
        with self._lock:
            self._results[key] = result
            self._traces.append(trace)
        return result

    def write_or_report(
        self,
        chain: BagChain,
        writeback_type: str,
        *,
        at: datetime | None = None,
    ) -> WritebackResult:
        """写回，并把**字段规范不满足**也变成一次看得见的失败。

        报文不合规时抛异常（:class:`WritebackSpecError`）会让现场只看到一句
        栈；这里把它折成一次失败的写回结论——链因此进不了已闭环，原因写在
        结论里（字段路径 + 实得值）。
        """
        moment = at or datetime.now()
        try:
            return self.write(chain, writeback_type, at=moment)
        except WritebackSpecError as exc:
            return self._spec_failure_result(exc, chain.bag_no, writeback_type)

    def replay_or_report(
        self,
        bag_no: str,
        writeback_type: str,
        payload: Mapping[str, Any],
        *,
        at: datetime | None = None,
    ) -> WritebackResult:
        """退避重试：发同一份报文，并把不合规折成一次看得见的失败。

        重试路径上的异常**不许把巡检线程带崩**——一次失败只是这一条欠账
        的又一次失败，不该让整台受理台停下来。
        """
        moment = at or datetime.now()
        try:
            return self.replay(bag_no, writeback_type, payload, at=moment)
        except WritebackSpecError as exc:
            return self._spec_failure_result(exc, bag_no, writeback_type)

    # -- 回读（对账用）-----------------------------------------------------

    def fetch_records(self, bag_no: str, *, at: datetime | None = None) -> EmrFetchResult:
        """回读对端这条袋号的临床用血记录（**对账用**）。

        GET ``{base_url}{path}?bag_no=<袋号>``——**与写回同一个资源路径**：
        对端把记录存在哪条路径上，写回就写在哪条路径上，对账自然也从那里读。

        **回读失败不是「对端没有记录」**：这里返回 ``ok=False`` 与失败原因
        （固定码 + 人读原因 + 处置动作），由对账口径决定怎么报——报「通道
        不可达」，不报「记录丢失」。把两者混起来，会让一份好端端的记录被
        当成丢失，然后被重放写回。

        对端回什么就收什么：列表 ``[...]`` 或 ``{"records": [...]}`` 都认，
        单条 ``{"bag_no": ..., ...}`` 也认。取不到就当「读到的内容不是记录
        列表」，由对账口径报通道异常，不当成「对端一条都没有」。
        """
        moment = at or datetime.now()
        if not self.configured:
            failure = not_configured_failure(CHANNEL_EMR)
            return EmrFetchResult(
                bag_no=bag_no,
                ok=False,
                code=failure.code,
                reason=failure.reason,
                disposition=failure.disposition,
            )

        headers = {"Accept": "application/json"}
        if self._token:
            # 与写回同一道闸：令牌含非 ASCII 字符放不进请求头，当场折成
            # 一次看得见的失败，不让 UnicodeEncodeError 崩到对账进程里。
            if not self._token.isascii():
                raise WritebackSpecError(
                    "EMR 写回令牌含非 ASCII 字符，放不进 HTTP 请求头",
                    code="E_WRITEBACK_CREDENTIAL_INVALID",
                    field_path="EMR_API_TOKEN",
                    value="***",
                    writeback_type="",
                )
            headers["Authorization"] = f"Bearer {self._token}"

        url = (
            f"{self.url()}?{EMR_RECORDS_QUERY_PARAM}="
            f"{quote(str(bag_no or ''), safe='')}"
        )
        request = OutboundRequest(
            channel=CHANNEL_EMR,
            url=url,
            method="GET",
            headers=headers,
            body=None,
            timeout_seconds=self._timeout,
        )
        outcome = self._deliverer.deliver(request)
        if not outcome.ok:
            failure = outcome.failure
            return EmrFetchResult(
                bag_no=bag_no,
                ok=False,
                status_code=outcome.status_code,
                code=failure.code if failure else "E_OUTBOUND_UNKNOWN",
                reason=outcome.reason,
                disposition=outcome.disposition,
                request_id=outcome.request_id,
                elapsed_ms=outcome.elapsed_ms,
            )
        parsed = _parse_records(outcome.body)
        if parsed is None:
            # 2xx 但正文读不懂：**不当成「对端一条都没有」**——那是两回事，
            # 混起来会把好端端的记录报成丢失。
            failure = WRITEBACK_ERROR_CODES["E_WRITEBACK_RESPONSE_INVALID"]
            return EmrFetchResult(
                bag_no=bag_no,
                ok=False,
                parsed=False,
                status_code=outcome.status_code,
                code="E_WRITEBACK_RESPONSE_INVALID",
                reason=f"对端回了 {outcome.status_code}，但正文不是可认的记录列表",
                disposition=failure["处置"],
                request_id=outcome.request_id,
                elapsed_ms=outcome.elapsed_ms,
            )
        return EmrFetchResult(
            bag_no=bag_no,
            ok=True,
            records=parsed,
            status_code=outcome.status_code,
            request_id=outcome.request_id,
            elapsed_ms=outcome.elapsed_ms,
        )

    def _spec_failure_result(
        self, exc: WritebackSpecError, bag_no: str, writeback_type: str
    ) -> WritebackResult:
        """字段规范错误 → 一次失败的写回结论（固定码 + 原因 + 处置动作）。"""
        key = idempotency_key_for(bag_no, writeback_type)
        outcome = DeliveryOutcome(
            channel=CHANNEL_EMR,
            idempotency_key=key,
            ok=False,
            failure=_spec_failure(exc),
        )
        started = datetime.now()
        trace = WritebackTrace(
            bag_no=bag_no,
            writeback_type=writeback_type,
            idempotency_key=key,
            request_body_hash="",
            method="POST",
            url=self.url(),
            started_at=started,
            finished_at=started,
            status_code=0,
            ok=False,
            written=False,
            code=exc.code,
            reason=outcome.reason,
        )
        result = WritebackResult(
            bag_no=bag_no,
            writeback_type=writeback_type,
            idempotency_key=key,
            payload={},
            request_body_hash="",
            trace=trace,
            outcome=outcome,
        )
        with self._lock:
            self._traces.append(trace)
        return result


def _parse_records(body: str) -> tuple[dict[str, Any], ...] | None:
    """把对端回读的正文解析成记录列表。

    对端可能回三种形状，都认：

    * ``{"records": [ {...}, ... ]}`` —— 列表形
    * ``[ {...}, ... ]`` —— 裸列表
    * ``{"bag_no": "...", ...}`` —— 单条记录

    返回 ``None`` 表示**正文读不懂**（不是空列表）。这个区别要保住：
    「读到了，里面一条都没有」与「没读懂」混起来，会把一份好端端躺在病历里
    的记录报成丢失，然后被人重放写回。空列表就是空列表（对端确实没有），
    读不懂就报读不懂。
    """
    text = str(body or "").strip()
    if not text:
        return None
    try:
        payload = json.loads(text)
    except (json.JSONDecodeError, TypeError):
        return None
    items: Any = None
    if isinstance(payload, Mapping):
        for key in ("records", "items", "results"):
            if key in payload:
                items = payload.get(key)
                break
        else:
            # 单条记录：带袋号的整条对象
            if "bag_no" in payload:
                return (dict(payload),)
            return None
    elif isinstance(payload, (list, tuple)):
        items = payload
    else:
        return None
    if not isinstance(items, (list, tuple)):
        return None
    return tuple(dict(item) for item in items if isinstance(item, Mapping))


def _spec_failure(exc: WritebackSpecError) -> Any:
    """字段规范错误 → 出站失败结论（固定码 + 人读原因 + 处置动作）。"""
    from ..outbound import FailureKind, FailureReport

    return FailureReport(
        kind=FailureKind.CLIENT_REJECT,
        code=exc.code,
        reason=exc.render(),
        disposition=WRITEBACK_ERROR_CODES.get(
            exc.code, WRITEBACK_ERROR_CODES["E_WRITEBACK_FIELD_MISSING"]
        )["处置"],
        retryable=False,
        blocks_closure=True,
        channel=CHANNEL_EMR,
    )
