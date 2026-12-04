"""统一字段词表：规范字段名 + 字段别名映射表（**可配置**）。

受理层的第一件事是**把各家的叫法折成同一套词**。现场同一个意思有很多叫法：
袋号 / 血袋号 / 血液袋号 / unit_number / blood_no；申请单号 / 申请号 / apply_no。
这些叫法对到同一个规范字段名上，落库、判定、导出才有一张表可对。

**为什么词表要可配置**：院内系统的叫法各院不同，也会随厂商升级变。把别名写死在
代码里，厂商改一次列名就得改一次码、重新发一次版。因此这里分两层：

* **内置表**（:data:`BUILTIN_ALIASES`）——本轮实测能对上号的一批叫法，随包分发，
  版本号见 :data:`BUILTIN_ALIAS_VERSION`；
* **院内覆盖表**——一份 YAML，由环境变量 ``BLOOD_ALIAS_MAP`` 指过来。内容是
  ``别名: 规范字段名`` 的映射，**叠加在内置表之上**（同名的以院内为准）。

院内覆盖表**生效时必须留痕**：折了几列、折成了什么、用的哪一版，都写进事件链
（事件类型 ``ingest.alias_map``）——不然事后没人说得清「这袋的袋号到底从哪一
列来的」。

**词表不认识就原样透传**（:meth:`AliasMap.canonical`）：猜错字段名比多留一列
更危险，多留的那列还看得见，猜错的那列已经被当成别的字段算进判定里了。
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Iterable, Mapping

from ..errors import IngestError
from ..models import EventRecord

__all__ = [
    "ALIAS_MAP_ENV",
    "BUILTIN_ALIASES",
    "BUILTIN_ALIAS_VERSION",
    "CANONICAL_FIELDS",
    "EVENT_ALIAS_MAP",
    "AliasMap",
    "active_alias_map",
    "clear_alias_map_cache",
    "load_alias_map",
    "record_alias_fold",
]

#: 院内覆盖表的路径环境变量。**不设就用内置表**（内置表随包分发，永远在）。
ALIAS_MAP_ENV = "BLOOD_ALIAS_MAP"

#: 内置别名表的版本号。改动这张表就升版本号——事件链里留的版本号才有意义。
BUILTIN_ALIAS_VERSION = "aliases-2026.12.03-1"

#: 别名表自身的错误码（码 → 含义 + 处置建议）。全系统总表
#: （:mod:`blood_audit.audit.error_registry`）把各表汇总成一张。
ALIAS_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_ALIAS_MAP_INVALID": {
        "含义": "院内别名映射表读不出来、不是合法 YAML，或顶层结构不对",
        "处置": "核对 BLOOD_ALIAS_MAP 指过去的文件：顶层须是映射（version / aliases），"
        "目标字段名须是规范字段名；不配就删掉该环境变量，用随包分发的内置表",
    },
}

#: 规范字段全集（不含只透传的患者标识）
CANONICAL_FIELDS: frozenset[str] = frozenset(
    {
        "bag_no",
        "product_code",
        "abo",
        "rhd",
        "volume_ml",
        "request_no",
        "requesting_dept",
        "dept",
        "priority",
        "reason_code",
        "request_at",
        "emergency",
        "consent_signed_at",
        "consent_signed_by",
        "indication_approved_by",
        "indication_approved_at",
        "crossmatch_result",
        "issued_at",
        "issued_by",
        "procedure_started_at",
        "procedure_ended_at",
        "procedure_performed_by",
        "post_management_at",
        "post_management_by",
        "adverse_event_at",
        "adverse_event_by",
        "adverse_event_reaction",
        "adverse_event_measures",
        "adverse_event_outcome",
        "adverse_event",
        "requested_abo",
        "voided_at",
        "voided_by",
        "void_reason",
        "skip_reason",
        "skip_approved_by",
        "handover",
        "dispense_events",
        "duplicate_request_no",
        "sibling_bag_no",
        "request_patient_ref",
        "procedure_patient_ref",
        "observation_patient_ref",
        "patient_ref",
    }
)

#: 别名 → 规范字段名。同一语义的不同叫法都登记在这里，落库只认规范名。
BUILTIN_ALIASES: dict[str, str] = {
    # 血袋
    "bag_no": "bag_no",
    "bag_number": "bag_no",
    "unit_number": "bag_no",
    "blood_no": "bag_no",
    "袋号": "bag_no",
    "血袋号": "bag_no",
    "血液袋号": "bag_no",
    "product_code": "product_code",
    "isbt_code": "product_code",
    "产品编码": "product_code",
    "abo": "abo",
    "abo_rh": "abo",
    "血型ABO": "abo",
    "rhd": "rhd",
    "rh": "rhd",
    "血型RhD": "rhd",
    "volume_ml": "volume_ml",
    "collection_volume": "volume_ml",
    "容量(ml)": "volume_ml",
    "容量": "volume_ml",
    # 申请
    "request_no": "request_no",
    "request_number": "request_no",
    "apply_no": "request_no",
    "申请单号": "request_no",
    "申请号": "request_no",
    "requesting_dept": "requesting_dept",
    "apply_dept": "requesting_dept",
    "申请科室": "requesting_dept",
    "dept": "dept",
    "记录科室": "dept",
    "priority": "priority",
    "优先级": "priority",
    "reason_code": "reason_code",
    "indication_code": "reason_code",
    "适应证码": "reason_code",
    "request_at": "request_at",
    "requested_at": "request_at",
    "申请时间": "request_at",
    "emergency": "emergency",
    "is_emergency": "emergency",
    "急救标志": "emergency",
    # 知情同意（人工确认点 ①）
    "consent_signed_at": "consent_signed_at",
    "consent_at": "consent_signed_at",
    "signed_at": "consent_signed_at",
    "知情同意签署时间": "consent_signed_at",
    "consent_signed_by": "consent_signed_by",
    "signed_by": "consent_signed_by",
    "知情同意签署人": "consent_signed_by",
    # 适应证判断（人工确认点 ②）
    "indication_approved_by": "indication_approved_by",
    "indication_by": "indication_approved_by",
    "适应证判断签字": "indication_approved_by",
    "indication_approved_at": "indication_approved_at",
    "indication_at": "indication_approved_at",
    "适应证判断时间": "indication_approved_at",
    # 配血与发血
    "crossmatch_result": "crossmatch_result",
    "crossmatch": "crossmatch_result",
    "配血结果": "crossmatch_result",
    "issued_at": "issued_at",
    "dispense_at": "issued_at",
    "发血时间": "issued_at",
    "issued_by": "issued_by",
    "发血人": "issued_by",
    # 临床输血
    "procedure_started_at": "procedure_started_at",
    "started_at": "procedure_started_at",
    "transfuse_start": "procedure_started_at",
    "输血开始时间": "procedure_started_at",
    "procedure_ended_at": "procedure_ended_at",
    "ended_at": "procedure_ended_at",
    "transfuse_end": "procedure_ended_at",
    "输血结束时间": "procedure_ended_at",
    "procedure_performed_by": "procedure_performed_by",
    "performed_by": "procedure_performed_by",
    "输血执行人": "procedure_performed_by",
    # 输后管理
    "post_management_at": "post_management_at",
    "post_at": "post_management_at",
    "输后管理时间": "post_management_at",
    "post_management_by": "post_management_by",
    "post_by": "post_management_by",
    "输后管理人": "post_management_by",
    # 不良反应
    "adverse_event_at": "adverse_event_at",
    "adverse_at": "adverse_event_at",
    "不良反应发现时间": "adverse_event_at",
    "adverse_event_by": "adverse_event_by",
    "不良反应发现人": "adverse_event_by",
    "adverse_event_reaction": "adverse_event_reaction",
    "不良反应表现": "adverse_event_reaction",
    "adverse_event_measures": "adverse_event_measures",
    "处置措施": "adverse_event_measures",
    "adverse_event_outcome": "adverse_event_outcome",
    "转归": "adverse_event_outcome",
    # 相容性比对（R7 只比对不判定）
    "requested_abo": "requested_abo",
    "申请血型ABO": "requested_abo",
    # 作废分支
    "voided_at": "voided_at",
    "作废时间": "voided_at",
    "voided_by": "voided_by",
    "作废人": "voided_by",
    "void_reason": "void_reason",
    "作废理由": "void_reason",
    # 跳环留痕（R2）
    "skip_reason": "skip_reason",
    "跳过理由": "skip_reason",
    "skip_approved_by": "skip_approved_by",
    "跳过审批人": "skip_approved_by",
    # 跨班交接
    "handover": "handover",
    "交接记录": "handover",
    # 一袋两发 / 袋号与申请单号绑定不唯一
    "dispense_events": "dispense_events",
    "发血事件": "dispense_events",
    "duplicate_request_no": "duplicate_request_no",
    "重复申请单号": "duplicate_request_no",
    "sibling_bag_no": "sibling_bag_no",
    "同申请另一袋号": "sibling_bag_no",
    # 各段自带的脱敏标识（与袋级不一致 → 待人工裁定）
    "request_patient_ref": "request_patient_ref",
    "procedure_patient_ref": "procedure_patient_ref",
    "observation_patient_ref": "observation_patient_ref",
    # 输中观察三列 + 记录人（只落在观察条目里，不进袋链字段）
    "观察项": "observation_item",
    "observation_item": "observation_item",
    "观察值": "observation_value",
    "observation_value": "observation_value",
    "观察时间": "observation_at",
    "observation_at": "observation_at",
    "记录人": "recorder",
    "recorder": "recorder",
    # 患者标识（只透传，算完 patient_ref 就丢）
    "patient_name": "_patient_name",
    "患者姓名": "_patient_name",
    "姓名": "_patient_name",
    "admission_no": "_admission_no",
    "inpatient_no": "_admission_no",
    "adm_no": "_admission_no",
    "住院号": "_admission_no",
    "patient_ref": "patient_ref",
}


@dataclass(frozen=True)
class AliasMap:
    """一张生效中的别名映射表。

    ``aliases`` 是**合并后**的完整表（内置 + 院内覆盖）；``site_overrides``
    只留院内自己加的那几条——留痕时只报院内改动的部分，内置表不用每次都抄一遍。
    """

    version: str
    aliases: Mapping[str, str]
    source: str = "builtin"
    site_overrides: Mapping[str, str] = field(default_factory=dict)

    @property
    def is_default(self) -> bool:
        """是否就是内置表（院内没配覆盖表）。"""
        return not self.site_overrides

    def canonical(self, raw: str) -> str:
        """把任意叫法折成规范字段名；认不出来就原样返回（**不猜**）。"""
        key = (raw or "").strip()
        if not key:
            return key
        if key in self.aliases:
            return self.aliases[key]
        lowered = key.lower().replace(" ", "").replace("_", "")
        for alias, canonical in self.aliases.items():
            if alias.lower().replace(" ", "").replace("_", "") == lowered:
                return canonical
        return key

    def folds(self, raw_keys: Iterable[str]) -> dict[str, str]:
        """折列结果：原始列名 → 规范字段名（只记真正折动过的那些列）。"""
        result: dict[str, str] = {}
        for raw in raw_keys:
            key = (raw or "").strip()
            if not key:
                continue
            canonical = self.canonical(key)
            if canonical != key:
                result[key] = canonical
        return result

    def to_dict(self) -> dict[str, object]:
        return {
            "version": self.version,
            "source": self.source,
            "alias_count": len(self.aliases),
            "site_overrides": dict(self.site_overrides),
        }


def load_alias_map(path: Path | str | None = None) -> AliasMap:
    """读别名映射表。

    * ``path`` 为空 → 返回**内置表**（随包分发，永远可用）。
    * ``path`` 给了 → 读院内覆盖表，**叠加**在内置表之上（同名的以院内为准）。

    覆盖表格式（YAML）::

        version: "aliases-2026.12.03-2"
        aliases:
          血袋编号: bag_no     # 厂商换叫法了，院内加一条
          申请单: request_no

    指向的目标字段**必须是规范字段名**——写错就报错，不静默忽略：一张写错的
    映射表会把数据折到不存在的字段上，比不折还糟。
    """
    if not path:
        return AliasMap(
            version=BUILTIN_ALIAS_VERSION,
            aliases=dict(BUILTIN_ALIASES),
            source="builtin",
        )

    config_path = Path(path)
    try:
        raw_text = config_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise IngestError(
            f"别名映射表读不出来：{exc}",
            code="E_ALIAS_MAP_INVALID",
            field_path=f"alias_map.file:{config_path.name}",
            value=str(exc)[:160],
            expected="可读的 YAML 映射表",
            target_type="alias_map",
            source=str(config_path),
        ) from exc

    try:
        import yaml

        payload = yaml.safe_load(raw_text) or {}
    except Exception as exc:
        raise IngestError(
            f"别名映射表不是合法 YAML：{exc}",
            code="E_ALIAS_MAP_INVALID",
            field_path=f"alias_map.file:{config_path.name}",
            value=str(exc)[:160],
            expected="合法 YAML",
            target_type="alias_map",
            source=str(config_path),
        ) from exc

    if not isinstance(payload, Mapping):
        raise IngestError(
            "别名映射表的顶层不是一张映射表",
            code="E_ALIAS_MAP_INVALID",
            field_path=f"alias_map.file:{config_path.name}",
            value=str(type(payload).__name__),
            expected="顶层为映射（version / aliases）",
            target_type="alias_map",
            source=str(config_path),
        )

    overrides = payload.get("aliases") or {}
    if not isinstance(overrides, Mapping):
        raise IngestError(
            "别名映射表的 aliases 段不是映射",
            code="E_ALIAS_MAP_INVALID",
            field_path=f"alias_map.file:{config_path.name}.aliases",
            value=str(type(overrides).__name__),
            expected="别名: 规范字段名 的映射",
            target_type="alias_map",
            source=str(config_path),
        )

    cleaned: dict[str, str] = {}
    for alias, canonical in overrides.items():
        alias_text = str(alias).strip()
        canonical_text = str(canonical).strip()
        if not alias_text or not canonical_text:
            raise IngestError(
                "别名映射表里有空的别名或空的规范字段名",
                code="E_ALIAS_MAP_INVALID",
                field_path=f"alias_map.file:{config_path.name}.aliases",
                value=f"{alias_text!r} → {canonical_text!r}",
                expected="两侧都非空",
                target_type="alias_map",
                source=str(config_path),
            )
        if canonical_text not in CANONICAL_FIELDS:
            raise IngestError(
                f"别名映射表把「{alias_text}」指向了不存在的规范字段 {canonical_text!r}",
                code="E_ALIAS_MAP_INVALID",
                field_path=f"alias_map.file:{config_path.name}.aliases.{alias_text}",
                value=canonical_text,
                expected="/".join(sorted(CANONICAL_FIELDS)),
                target_type="alias_map",
                source=str(config_path),
            )
        cleaned[alias_text] = canonical_text

    merged = dict(BUILTIN_ALIASES)
    merged.update(cleaned)
    version = str(payload.get("version") or f"site-{config_path.stem}")
    return AliasMap(
        version=version,
        aliases=merged,
        source=str(config_path),
        site_overrides=cleaned,
    )


#: 按路径缓存已加载的映射表（同一路径只读一次文件）。
_ALIAS_MAP_CACHE: dict[str, AliasMap] = {}


def active_alias_map() -> AliasMap:
    """当前生效的别名表。

    环境变量 ``BLOOD_ALIAS_MAP`` 指了院内覆盖表就用它，否则用内置表。
    **按路径缓存**：同一路径只读一次文件，换路径自动重新读。
    """
    path = os.environ.get(ALIAS_MAP_ENV, "").strip()
    cached = _ALIAS_MAP_CACHE.get(path)
    if cached is None:
        cached = load_alias_map(path or None)
        _ALIAS_MAP_CACHE[path] = cached
    return cached


def clear_alias_map_cache() -> None:
    """清缓存（改环境变量后要重新读表时用）。"""
    _ALIAS_MAP_CACHE.clear()


#: 事件类型：别名映射表生效并折了列 → 事件链留一条
EVENT_ALIAS_MAP = "ingest.alias_map"


def record_alias_fold(
    chain: object,
    folds: Mapping[str, str],
    *,
    alias_map: AliasMap,
    source_label: str = "",
) -> EventRecord | None:
    """把**院内配置**的别名折列结果记进事件链。

    **只记院内覆盖表**：内置表随包分发、版本钉在代码里，每次受理把三十多条
    折列抄一遍只是噪声；院内自己改了映射（厂商换叫法、科室加别名）才是需要
    事后能说清的事——「这一袋的袋号是从哪一列折过来的」。

    事件内容：用的哪一版映射表、折了哪几列、折成了什么。**不存原始值**。
    """
    if alias_map.is_default or not folds:
        return None

    payload = {
        "alias_map_version": alias_map.version,
        "alias_map_source": alias_map.source,
        "source_label": source_label,
        "folds": dict(folds),
        "fold_count": len(folds),
    }
    digest = hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode(
            "utf-8"
        )
    ).hexdigest()[:16]
    record = EventRecord(
        seq=len(getattr(chain, "events", ())) + 1,
        kind=EVENT_ALIAS_MAP,
        bag_no=getattr(chain, "bag_no", ""),
        at=datetime.now(),
        subject="受理层",
        source_hash=digest,
        field_path="alias_map",
        detail=payload,
    )
    add_event = getattr(chain, "add_event", None)
    if add_event is None:  # pragma: no cover - 只接受袋链
        return record
    return add_event(record)
