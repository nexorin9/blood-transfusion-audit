"""统一编解码：三种取数形态 → 同一个袋链内部结构。

这是受理层的**共同语言**。三种形态拿到的东西长得完全不一样：

* ① FHIR 正式接口：嵌套资源 + 扩展（``ServiceRequest`` / ``BiologicallyDerivedProduct``
  / ``Procedure`` / ``Observation`` / ``AdverseEvent``）
* ② 只读视图：一行扁平的列
* ③ 床旁文件投递：一张中文表头、列名各叫各的 CSV / xlsx

本模块把三者都折成**同一套规范字段名**（:data:`CANONICAL_ALIASES` 登记所有别名），
再折成同一个 :class:`~blood_audit.models.BagChain`。后者的 conformance 测试
（第 6 条任务）就是拿同一份样例走三条路，逐字段比对。

**失败不静默改数据**（本模块的硬纪律）：

* **硬失败**（抛 :class:`~blood_audit.errors.DecodeError`）：字节流解不出来、
  表结构认不出来。错误带**字段路径 + 实际值回显**（对齐源产品统一报文编解码层
  「错误带类型名 + 值回显」的口径），继续往下读只会把后面的行读歪，所以当场停。
* **行级脏**（收进 :class:`~blood_audit.models.ChainIssue`）：某一行某个字段值
  不合形态。**不静默纠正**——解析值置空、原值原样留在 ``fields_raw``、问题进
  清单，三样都能在产物与界面里看见。悄悄把 ``2026/1/3`` 当成 ``2026-01-03``
  会把错的时间带进审核底稿，那是更糟的失败。

**脱敏**：受理瞬间算出一个 ``patient_ref`` 就算完——姓名与住院号**不留存**，
本模块产出的袋链里根本没有放它们的字段。
"""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any, Iterable, Mapping

from ..errors import DecodeError
from ..models import (
    BagChain,
    ChainIssue,
    Observation,
    parse_iso_datetime,
)
from .fieldmap import (
    BUILTIN_ALIASES,
    CANONICAL_FIELDS,
    AliasMap,
    active_alias_map,
)
from .redact import current_redactor, patient_ref_for

__all__ = [
    "CANONICAL_ALIASES",
    "CANONICAL_FIELDS",
    "DECODE_ENCODINGS",
    "FHIR_EXTENSION_BASE",
    "ISBT128_PATTERNS",
    "canonical_name",
    "decode_text",
    "merge_flat",
    "normalize_adverse_event",
    "normalize_bdp",
    "normalize_chain",
    "normalize_dispense",
    "normalize_fields",
    "normalize_observation",
    "normalize_procedure",
    "normalize_service_request",
    "parse_bool",
    "parse_timestamp",
    "recognize_product_code",
]

#: 试解码顺序：Excel 另存的中文 CSV 绝大多数是 GB18030（GBK 超集）
DECODE_ENCODINGS: tuple[str, ...] = ("utf-8-sig", "gb18030")

#: 本院 FHIR profile 的扩展基地址。**院内 profile 不同则改这里**（改一处即可，
#: 映射关系由 :data:`FHIR_EXTENSION_FIELDS` 登记）。
FHIR_EXTENSION_BASE = "http://blood-audit.local/fhir/StructureDefinition/"

#: FHIR 扩展 url 后缀 → 规范字段名
FHIR_EXTENSION_FIELDS: dict[str, str] = {
    "bag-no": "bag_no",
    "request-no": "request_no",
    "requesting-dept": "requesting_dept",
    "priority": "priority",
    "reason-code": "reason_code",
    "emergency": "emergency",
    "product-code": "product_code",
    "crossmatch-result": "crossmatch_result",
    "issued-at": "issued_at",
    "issued-by": "issued_by",
    "consent-signed-at": "consent_signed_at",
    "consent-signed-by": "consent_signed_by",
    "indication-approved-by": "indication_approved_by",
    "indication-approved-at": "indication_approved_at",
    "procedure-started-at": "procedure_started_at",
    "procedure-ended-at": "procedure_ended_at",
    "procedure-performed-by": "procedure_performed_by",
    "post-management-at": "post_management_at",
    "post-management-by": "post_management_by",
    "adverse-event-at": "adverse_event_at",
    "adverse-event-by": "adverse_event_by",
    "adverse-event-reaction": "adverse_event_reaction",
    "adverse-event-measures": "adverse_event_measures",
    "adverse-event-outcome": "adverse_event_outcome",
    # 患者标识：只透传，用于算 patient_ref，不进袋链
    "patient-name": "_patient_name",
    "admission-no": "_admission_no",
    # 作废与一袋两发（与别名总表里的中文叫法一一对应，三种取数形态同字段）
    "voided-at": "voided_at",
    "voided-by": "voided_by",
    "void-reason": "void_reason",
    "duplicate-request-no": "duplicate_request_no",
}

#: 别名总表与规范字段集搬到了 :mod:`blood_audit.ingest.fieldmap`——
#: 词表要**可配置**（院内可覆盖）还要**留痕**（折了几列记进事件链），
#: 得有自己的模块。这里保留同名引用，外部 import 不用改。
CANONICAL_ALIASES: dict[str, str] = BUILTIN_ALIASES

#: 时间字段（严格 ISO 解析，不静默纠正）
TIMESTAMP_FIELDS: frozenset[str] = frozenset(
    {
        "request_at",
        "consent_signed_at",
        "indication_approved_at",
        "issued_at",
        "procedure_started_at",
        "procedure_ended_at",
        "post_management_at",
        "adverse_event_at",
        "observation_at",
    }
)

#: 数值字段
NUMERIC_FIELDS: frozenset[str] = frozenset({"volume_ml"})

#: 布尔字段
BOOLEAN_FIELDS: frozenset[str] = frozenset({"emergency"})

#: 只透传的患者标识（算完 patient_ref 即丢弃）
TRANSIENT_FIELDS: frozenset[str] = frozenset({"_patient_name", "_admission_no"})


def register_transient(canonical: str, value: Any) -> None:
    """把只透传的患者标识登记进脱敏器。

    登记之后，它在自由文本（异常消息、日志字段、事件详情、导出单元格）里
    会被替换成占位符——**值回显先过脱敏器**，源产品那条「错误带值回显」的
    契约到这里要改写一笔：回显还得有，但不能把患者标识回显出去。
    """
    kind = "name" if canonical == "_patient_name" else "admission"
    current_redactor().register(value, kind)


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------


def canonical_name(raw: str, alias_map: AliasMap | None = None) -> str:
    """把任意叫法折成规范字段名；认不出来就原样返回（不猜）。

    ``alias_map`` 省略时用**当前生效**的映射表（环境变量 ``BLOOD_ALIAS_MAP``
    指了院内覆盖表就用它）——院内把列名改了，改配置即可，不改码。
    """
    return (alias_map or active_alias_map()).canonical(raw)


def parse_timestamp(raw: str) -> datetime:
    """严格解析 ISO 时间；不合形态直接报错，不做静默纠正。

    现场常见的 ``2026/1/3 14:00`` 会被当成"值脏"报出来（期望 vs 实际值回显），
    而不是悄悄当成 2026-01-03 —— 悄悄纠正会把错误的时间带进审核底稿。
    """
    text = (raw or "").strip()
    parsed = parse_iso_datetime(text)
    if parsed is None:
        raise ValueError(f"期望 ISO8601 时间 YYYY-MM-DD HH:MM，实得 {text!r}")
    return parsed


def parse_bool(raw: Any) -> bool:
    """布尔字段的口径：是/否/true/false/1/0/急救 都认；认不出当否。"""
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return bool(raw)
    text = str(raw or "").strip().lower()
    return text in {"是", "true", "1", "yes", "y", "急救", "emergency"}


def decode_text(
    raw: bytes,
    *,
    source: str = "<bytes>",
    target_type: str = "payload",
    label: str = "字节流",
) -> tuple[str, str]:
    """统一的字节流解码：UTF-8（含 BOM）→ GB18030。

    两者都失败时抛 :class:`~blood_audit.errors.DecodeError`，错误里带**字节位置
    + 原始字节回显**——对齐源产品统一报文编解码层「错误带类型名 + 值回显」的
    口径：只回一句"导入失败"，现场根本不知道错在哪一行。
    """
    if not raw.strip():
        raise DecodeError(
            f"{label}为空，没有可受理的内容",
            field_path="file",
            value="",
            expected="非空文本",
            target_type=target_type,
            source=source,
        )
    last_error: Exception | None = None
    for encoding in DECODE_ENCODINGS:
        try:
            return raw.decode(encoding), encoding
        except UnicodeDecodeError as exc:
            last_error = exc
    exc = last_error  # type: ignore[assignment]
    start = exc.start if isinstance(exc, UnicodeDecodeError) else 0
    preview = raw[start : start + 24]
    raise DecodeError(
        f"{label}字节流解不出来：既不是 UTF-8 也不是 GB18030",
        field_path=f"file.bytes[{start}:{start + len(preview)}]",
        value=preview.decode("latin-1", errors="replace"),
        expected="UTF-8 或 GB18030 文本",
        target_type=target_type,
        source=source,
    ) from exc


# ---------------------------------------------------------------------------
# 字段规范化
# ---------------------------------------------------------------------------


def normalize_fields(
    raw: Mapping[str, Any],
    *,
    source_row: int | None = None,
    source: str | None = None,
) -> tuple[dict[str, Any], dict[str, str], dict[str, int], list[ChainIssue]]:
    """把一张扁平的原始行折成规范字段。

    返回 ``(fields, fields_raw, field_rows, issues)``：

    * ``fields`` —— 规范字段名 → 已解析的值（时间 datetime / 数值 int / 布尔 bool）
    * ``fields_raw`` —— 规范字段名 → **原始字符串**（值脏时原样留着）
    * ``field_rows`` —— 规范字段名 → 来源行号（原文锚点坐标）
    * ``issues`` —— 行级问题清单

    认不出的键**原样透传**到 ``fields``（不丢信息），但不算规范字段。
    """
    fields: dict[str, Any] = {}
    fields_raw: dict[str, str] = {}
    field_rows: dict[str, int] = {}
    issues: list[ChainIssue] = []

    for raw_key, raw_value in raw.items():
        canonical = canonical_name(str(raw_key))
        if canonical in TRANSIENT_FIELDS:
            # 患者标识只透传：登记进脱敏器（后续自由文本里会被替换掉），不进袋链
            register_transient(canonical, raw_value)
            continue
        if raw_value is None:
            continue
        if isinstance(raw_value, (Mapping, list, tuple)):
            # 结构化值（不良反应对象、发血事件列表、交接记录）**原样保留**，
            # 不拍平成字符串——拍平了就再也分不清"处置措施空白"和"没这项"。
            if canonical not in fields_raw:
                fields_raw[canonical] = json.dumps(
                    raw_value, ensure_ascii=False, sort_keys=True
                )
                if source_row is not None:
                    field_rows[canonical] = source_row
            fields[canonical] = (
                dict(raw_value) if isinstance(raw_value, Mapping) else list(raw_value)
            )
            continue
        text = raw_value if isinstance(raw_value, str) else str(raw_value)
        if canonical not in fields_raw:
            fields_raw[canonical] = text
            if source_row is not None:
                field_rows[canonical] = source_row

        if canonical in TIMESTAMP_FIELDS:
            if not text.strip():
                continue
            try:
                fields[canonical] = parse_timestamp(text)
            except ValueError as exc:
                issues.append(
                    ChainIssue(
                        code="E_VALUE_FORMAT",
                        field_path=f"{canonical}",
                        message=str(exc),
                        value=text,
                        expected="ISO8601 时间 YYYY-MM-DD HH:MM",
                        source_row=source_row,
                    )
                )
        elif canonical in NUMERIC_FIELDS:
            try:
                fields[canonical] = int(float(text.strip()))
            except ValueError:
                issues.append(
                    ChainIssue(
                        code="E_VALUE_FORMAT",
                        field_path=f"{canonical}",
                        message=f"期望整数容量，实得 {text!r}",
                        value=text,
                        expected="整数（ml）",
                        source_row=source_row,
                    )
                )
        elif canonical in BOOLEAN_FIELDS:
            fields[canonical] = parse_bool(text)
        else:
            fields[canonical] = text

    return fields, fields_raw, field_rows, issues


def merge_flat(*parts: Mapping[str, Any]) -> dict[str, Any]:
    """把多份扁平的规范字段合成一份。

    FHIR 一袋血要跨 ``ServiceRequest`` / ``BiologicallyDerivedProduct`` /
    ``Procedure`` / ``Observation`` 几个资源才凑得齐；合成规则：**先到的优先**
    （资源按业务顺序传入，后面的不覆盖已填的），空值不占位。
    """
    merged: dict[str, Any] = {}
    for part in parts:
        for key, value in part.items():
            if value is None or value == "":
                continue
            merged.setdefault(key, value)
    return merged


def normalize_chain(
    raw: Mapping[str, Any],
    *,
    source_row: int | None = None,
    source: str | None = None,
    source_kind: str = "",
    observations: Iterable[Mapping[str, Any]] | None = None,
) -> BagChain:
    """把一份原始数据折成**统一袋链**（三种取数形态的共同落点）。

    ``raw`` 里的键可以是规范名、英文别名或中文表头名，:func:`canonical_name`
    统一折算。患者姓名与住院号在这一步算成 ``patient_ref`` 之后就**丢掉**——
    袋链里不存在放它们的字段。
    """
    flat = dict(raw)
    transient: dict[str, Any] = {}
    for key in list(flat):
        canonical = canonical_name(str(key))
        if canonical in TRANSIENT_FIELDS:
            transient[canonical] = flat.pop(key)

    # 患者标识**先**登记进脱敏器：后面的字段问题、事件详情、导出物里都不该
    # 再出现它的原值。顺序反了就会漏——先出问题、后登记，错误消息里就带着
    # 姓名出去了。
    for canonical, value in transient.items():
        register_transient(canonical, value)

    fields, fields_raw, field_rows, issues = normalize_fields(
        flat, source_row=source_row, source=source
    )

    bag_no = str(fields.get("bag_no") or "").strip()
    chain = BagChain(bag_no=bag_no, source_kind=source_kind)
    chain.fields = fields
    chain.fields_raw = fields_raw
    chain.field_rows = field_rows
    for issue in issues:
        chain.add_issue(issue)
    if source_row is not None:
        chain.source_rows.append(source_row)

    admission_no = str(transient.get("_admission_no") or "").strip()
    if admission_no:
        # 哈希盐走环境变量 BLOOD_REF_SALT（换盐会让历史 patient_ref 全变，
        # 因此盐必须固定并留档）。
        chain.patient_ref = patient_ref_for(admission_no)
        fields["patient_ref"] = chain.patient_ref
    elif fields.get("patient_ref"):
        chain.patient_ref = str(fields["patient_ref"])

    for item in observations or ():
        chain.observations.append(_normalize_observation(item, source_row))

    return chain


def _normalize_observation(
    item: Mapping[str, Any], source_row: int | None
) -> Observation:
    fields, _, _, _ = normalize_fields(item, source_row=source_row)
    observed_at = fields.get("observation_at")
    return Observation(
        item=str(fields.get("observation_item") or ""),
        value=str(fields.get("observation_value") or ""),
        observed_at=observed_at if isinstance(observed_at, datetime) else None,
        recorder=str(fields.get("recorder") or ""),
        source_row=source_row or 0,
    )


# ---------------------------------------------------------------------------
# FHIR 资源投影
# ---------------------------------------------------------------------------


def _extension_value(extension: Mapping[str, Any]) -> Any:
    for key in (
        "valueString",
        "valueDateTime",
        "valueDate",
        "valueInteger",
        "valueDecimal",
        "valueBoolean",
        "valueCode",
        "valueUri",
    ):
        if key in extension:
            return extension[key]
    value = extension.get("value")
    if isinstance(value, Mapping):
        return value.get("text") or value.get("value")
    return value


def _extensions(resource: Mapping[str, Any]) -> dict[str, Any]:
    """把 extension 列表折成 {url 后缀: 值}。"""
    found: dict[str, Any] = {}
    for extension in resource.get("extension") or []:
        if not isinstance(extension, Mapping):
            continue
        url = str(extension.get("url") or "")
        if not url:
            continue
        suffix = url.rsplit("/", 1)[-1]
        if suffix in FHIR_EXTENSION_FIELDS:
            found[FHIR_EXTENSION_FIELDS[suffix]] = _extension_value(extension)
    return found


def _identifier_value(resource: Mapping[str, Any]) -> str:
    for identifier in resource.get("identifier") or []:
        if isinstance(identifier, Mapping) and identifier.get("value"):
            return str(identifier["value"])
    return ""


def _text_of(node: Any) -> str:
    if isinstance(node, str):
        return node
    if isinstance(node, Mapping):
        for key in ("text", "display"):
            if node.get(key):
                return str(node[key])
        coding = node.get("coding")
        if isinstance(coding, list) and coding:
            first = coding[0]
            if isinstance(first, Mapping):
                return str(first.get("display") or first.get("code") or "")
    return ""


def normalize_service_request(resource: Mapping[str, Any]) -> dict[str, Any]:
    """``ServiceRequest``（用血申请）→ 规范字段。"""
    fields: dict[str, Any] = {
        "request_no": _identifier_value(resource),
        "priority": _text_of(resource.get("priority")),
        "reason_code": _text_of(resource.get("reasonCode")),
    }
    authored = resource.get("authoredOn")
    if authored:
        fields["request_at"] = str(authored)
    requester = resource.get("requester")
    if isinstance(requester, Mapping):
        fields["requesting_dept"] = _text_of(requester)
    fields.update(_extensions(resource))
    return fields


def normalize_bdp(resource: Mapping[str, Any]) -> dict[str, Any]:
    """``BiologicallyDerivedProduct``（血袋）→ 规范字段。"""
    fields: dict[str, Any] = {
        "bag_no": _identifier_value(resource),
        "product_code": _text_of(resource.get("productCode")),
    }
    for prop in resource.get("property") or []:
        if not isinstance(prop, Mapping):
            continue
        label = _text_of(prop.get("code")).strip().upper()
        value = _text_of(prop.get("valueCodeableConcept")) or _text_of(
            prop.get("valueString")
        )
        if not value:
            continue
        if label.startswith("ABO"):
            fields["abo"] = value
        elif label.startswith("RHD") or label.startswith("RH"):
            fields["rhd"] = value
    collection = resource.get("collection")
    if isinstance(collection, Mapping):
        quantity = collection.get("quantity")
        if isinstance(quantity, Mapping) and quantity.get("value") is not None:
            fields["volume_ml"] = quantity["value"]
    fields.update(_extensions(resource))
    return fields


def normalize_procedure(resource: Mapping[str, Any]) -> dict[str, Any]:
    """``Procedure``（临床输血执行）→ 规范字段。"""
    fields: dict[str, Any] = {}
    period = resource.get("performedPeriod")
    if isinstance(period, Mapping):
        if period.get("start"):
            fields["procedure_started_at"] = str(period["start"])
        if period.get("end"):
            fields["procedure_ended_at"] = str(period["end"])
    performer = resource.get("performer")
    if isinstance(performer, list) and performer:
        first = performer[0]
        if isinstance(first, Mapping):
            actor = first.get("actor")
            if isinstance(actor, Mapping):
                fields["procedure_performed_by"] = _text_of(actor)
    fields.update(_extensions(resource))
    return fields


def _performer_display(resource: Mapping[str, Any]) -> str:
    """取执行人/记录人。``performer`` 可能是对象，也可能是列表。"""
    performer = resource.get("performer")
    if isinstance(performer, list) and performer:
        first = performer[0]
        if isinstance(first, Mapping):
            actor = first.get("actor")
            if isinstance(actor, Mapping):
                return _text_of(actor)
            return _text_of(first)
    return _text_of(performer)


def normalize_observation(resource: Mapping[str, Any]) -> dict[str, Any]:
    """``Observation``（输中观察）→ 规范字段。"""
    fields: dict[str, Any] = {
        "observation_item": _text_of(resource.get("code")),
        "observation_value": _text_of(resource.get("valueString"))
        or _text_of(resource.get("valueQuantity")),
        "recorder": _performer_display(resource),
    }
    effective = resource.get("effectiveDateTime")
    if effective:
        fields["observation_at"] = str(effective)
    fields.update(_extensions(resource))
    return fields


def normalize_adverse_event(resource: Mapping[str, Any]) -> dict[str, Any]:
    """``AdverseEvent``（输血不良反应）→ 规范字段。"""
    fields: dict[str, Any] = {
        "adverse_event_reaction": _text_of(resource.get("event")),
    }
    recorded = resource.get("recorded")
    if recorded:
        fields["adverse_event_at"] = str(recorded)
    outcome = resource.get("outcome")
    if outcome:
        fields["adverse_event_outcome"] = _text_of(outcome)
    fields.update(_extensions(resource))
    return fields


def normalize_dispense(resource: Mapping[str, Any]) -> dict[str, Any]:
    """``BiologicallyDerivedProductDispense``（配血发血）→ 规范字段。

    **发血时间是跨段口径仲裁的分界**，所以这里取 ``whenPrepared``（备血完成）
    与 ``whenHandedOver``（交付床旁）两个时点，**以交付时点为准**——临床手里的
    是交付出去的那袋血，不是库里备好的那一袋。院内 profile 的扩展优先。
    """
    fields: dict[str, Any] = {}
    for key in ("whenHandedOver", "whenPrepared"):
        value = resource.get(key)
        if value:
            fields.setdefault("issued_at", str(value))
    performer = resource.get("performer")
    if isinstance(performer, list) and performer:
        first = performer[0]
        if isinstance(first, Mapping):
            actor = first.get("actor")
            if isinstance(actor, Mapping):
                fields.setdefault("issued_by", _text_of(actor))
    fields.update(_extensions(resource))
    return fields


#: 产品编码的可识别形态：ISBT 128 血制品编码（1 位字母 + 7 位数字）与
#: 商品条码形态（GTIN-14 带连字符）。两者都认；都不像 → 记 ``E_ISBT_UNRECOGNIZED``。
#:
#: **只识别不判定**：编码认不出来时提示并挂起，绝不据此推断血型或相容性。
ISBT128_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("isbt128", re.compile(r"^[A-Z]\d{7}$")),
    ("gtin14", re.compile(r"^[A-Z]-\d{4}-\d{4}-\d{4}$")),
)


def recognize_product_code(raw: str) -> str:
    """识别产品编码形态，返回 ``isbt128`` / ``gtin14`` / ``unknown``。"""
    text = (raw or "").strip().upper()
    for label, pattern in ISBT128_PATTERNS:
        if pattern.match(text):
            return label
    return "unknown"
