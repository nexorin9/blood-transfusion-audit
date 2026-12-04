"""规模队列生成器：同 seed 逐字节一致，同一批袋次三种形态同构。

**这一层解决的是「拿什么数据压测」**。真实院内实物台账只有几十例（金标准用），
撑不起「1000 条在途袋次 + 并发 200 次回传」这种量级；而随手造几个 JSON 行既
不能压出真实形态的脏，也不能守住「三种取数形态落下来是同一件事」这条底线。

所以这里做三件事：

1. **公开数据探测**（:func:`probe_public_sources`）：按 ``PUBLIC_DATASET_URLS``
   顺序逐个拉 FHIR R5 血制品模块官方样例与 Synthea 公开样例导出，每个带超时
   与重试；**拉不到就记原因并继续**，绝不因为断网把整轮跑挂。拉到样例拿来
   当**字段口径的对照**（本院投影认不认得官方样例的写法）。
2. **内置确定性生成器**（:func:`generate_bags`）：离线可跑，同 seed 逐字节一致；
   产出覆盖缺环节、环节乱序、重复回传、一袋两发、已作废仍发血、不良反应、
   超期未回传等形态的袋次。
3. **三种形态同构**（:func:`to_fhir_bundle` / :func:`to_view_rows` /
   :func:`to_delivery_rows`）：同一批袋次投影成 FHIR Bundle、只读视图与床旁
   投递表三份文件，字段口径一致，:func:`verify_isomorphic` 会当场把它们读回来
   逐袋比对——**不是同一件事，只是三份长得不一样的文件**。

**确定性怎么保证**：不用 ``random``（它的实现细节会随版本漂），改用
``blake2b(seed | 字段名 | 袋次序号)`` 取伪随机数——同一个 seed 在任何机器、
任何 Python 版本上产出逐字节一致的文件。

**纪律**：生成器造的数据**不进金标准**。压力集只回答「扛不扛得住」，
准确率数字永远只来自 ``tests/gold/``。
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
import shutil
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

__all__ = [
    "BUNDLE_NAME",
    "COHORT_REFERENCE_TIME",
    "DEFAULT_BAGS",
    "DEFAULT_PUBLIC_SOURCES",
    "DEFAULT_SEED",
    "DELIVERY_COLUMNS",
    "DELIVERY_GROUPS",
    "GENERATOR_VERSION",
    "PUBLIC_URL_ENV",
    "SCHEMA_VERSION",
    "SHAPE_WEIGHTS",
    "BagSpec",
    "CohortResult",
    "IssueRecord",
    "ObservationSpec",
    "PublicSource",
    "SourceResult",
    "generate_bags",
    "probe_public_sources",
    "run_cohort",
    "select_stress_subset",
    "sha256_bytes",
    "to_delivery_rows",
    "to_fhir_bundle",
    "to_view_rows",
    "verify_isomorphic",
    "write_cohort_files",
]

# ---------------------------------------------------------------------------
# 口径常量
# ---------------------------------------------------------------------------

#: manifest 的结构版本（改了字段就换号）
SCHEMA_VERSION = "blood-audit.synthetic-cohort/v1"

#: 生成器自身的版本
GENERATOR_VERSION = "1.0.0"

DEFAULT_SEED = 20260101
DEFAULT_BAGS = 1000

#: 合成队列的**基准时刻**。
#:
#: 合成队列是**固定数据集**，不是「此刻往前推 N 小时」——那样每次重跑文件内容
#: 都会变，sha256 也就没法当证据。基准时刻写进 manifest，看的人知道这批数据
#: 是以哪个「现在」为参照推出来的。
COHORT_REFERENCE_TIME = datetime(2026, 12, 3, 0, 0)

#: 公开数据来源清单的环境变量名。设了就**整体替换**内置清单（逗号或换行分隔）。
PUBLIC_URL_ENV = "PUBLIC_DATASET_URLS"

#: 内置公开数据来源。都是**只读探测**，拉不到不影响生成。
DEFAULT_PUBLIC_SOURCES: tuple[dict[str, str], ...] = (
    {
        "id": "fhir-r5-bdp-example",
        "url": "https://hl7.org/fhir/R5/biologicallyderivedproduct-example.json",
        "expect": "fhir-resource",
        "purpose": "血袋资源字段口径对照（袋号 / 产品编码 / ABO-RhD / 容量）",
    },
    {
        "id": "fhir-r5-bdp-dispense-example",
        "url": "https://hl7.org/fhir/R5/biologicallyderivedproductdispense-example.json",
        "expect": "fhir-resource",
        "purpose": "配血发血资源字段口径对照（交付时点 / 执行人）",
    },
    {
        "id": "fhir-r5-servicerequest-example",
        "url": "https://hl7.org/fhir/R5/servicerequest-example.json",
        "expect": "fhir-resource",
        "purpose": "用血申请资源字段口径对照（申请单号 / 优先级 / 申请时间）",
    },
    {
        "id": "fhir-r5-observation-example",
        "url": "https://hl7.org/fhir/R5/observation-example.json",
        "expect": "fhir-resource",
        "purpose": "输中观察资源字段口径对照（观察项 / 观察值 / 观察时间）",
    },
    {
        "id": "fhir-r5-procedure-example",
        "url": "https://hl7.org/fhir/R5/procedure-example.json",
        "expect": "fhir-resource",
        "purpose": "临床输血执行资源字段口径对照（起止时间 / 执行人）",
    },
    {
        "id": "synthea-sample-export",
        "url": "https://synthea.mitre.org/downloads/synthea_sample_data.zip",
        "expect": "zip",
        "purpose": "公开合成 EMR 样例导出（患者与就诊背景分布，MIT 许可）",
    },
)

#: 异常形态与配额（百分比）。配额之和必须等于 100。
#:
#: 每一类都是**现场真会遇到的**：漏填、顺序颠倒、床侧重发、一袋两发、误发作废、
#: 不良反应处置没填完、床旁一直没回传。压力集里没有这些形态，压出来的
#: 「扛得住」是假的。
SHAPE_WEIGHTS: tuple[tuple[str, int], ...] = (
    ("normal", 56),
    ("missing_consent", 4),
    ("missing_indication", 4),
    ("missing_observation", 4),
    ("missing_post_management", 3),
    ("stage_out_of_order", 4),
    ("duplicate_callback", 4),
    ("one_bag_two_issues", 3),
    ("voided_then_issued", 3),
    ("adverse_event_handled", 3),
    ("adverse_event_unhandled", 2),
    ("overdue_no_callback", 4),
    ("duplicate_request_no", 4),
)

#: 异常形态的现场说法（写进 manifest，看的人一眼知道这一类是什么）
SHAPE_LABELS: dict[str, str] = {
    "normal": "九环节齐备",
    "missing_consent": "缺知情同意签署",
    "missing_indication": "缺适应证判断签字",
    "missing_observation": "输中观察漏填",
    "missing_post_management": "缺输后管理",
    "stage_out_of_order": "环节顺序颠倒（同意签署晚于输血开始）",
    "duplicate_callback": "床旁重复回传",
    "one_bag_two_issues": "一袋两发",
    "voided_then_issued": "已作废仍发血",
    "adverse_event_handled": "不良反应处置齐全",
    "adverse_event_unhandled": "不良反应处置未填完",
    "overdue_no_callback": "发血后床旁一直未回传",
    "duplicate_request_no": "同一袋号对两张申请单",
}

DEPTS: tuple[str, ...] = (
    "血液内科",
    "普外科",
    "骨科",
    "心内科",
    "神经内科",
    "妇产科",
    "儿科",
    "急诊科",
    "重症医学科",
    "肾内科",
    "烧伤整形科",
    "肿瘤介入科",
)

REASON_CODES: tuple[str, ...] = ("I-13", "I-11", "I-09", "I-02")

#: 公开来源探测的固定错误码（码 → 含义 + 处置建议）。全系统总表
#: （:mod:`blood_audit.audit.error_registry`）把各表汇总成一张。
SOURCE_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_PUBLIC_SOURCE_OFFLINE": {
        "含义": "断网或强制离线，公开来源一个都没取到",
        "处置": "回退内置确定性生成器；断网不算失败，manifest 记 degraded 即可",
    },
    "E_PUBLIC_SOURCE_UNREACHABLE": {
        "含义": "公开来源连不上（地址不通 / 域名解析失败）",
        "处置": "记原因后继续下一个来源；全部不可达时回退内置生成器，不中断",
    },
    "E_PUBLIC_SOURCE_HTTP_ERROR": {
        "含义": "公开来源返回 4xx / 5xx",
        "处置": "记状态码后继续下一个来源；不中断生成",
    },
    "E_PUBLIC_SOURCE_TIMEOUT": {
        "含义": "公开来源超时",
        "处置": "记超时后继续下一个来源；连续超时直接跳过该来源",
    },
    "E_PUBLIC_SOURCE_EMPTY": {
        "含义": "公开来源返回了空内容",
        "处置": "记来源为空后继续下一个；空来源不参与同构自检",
    },
    "E_PUBLIC_SOURCE_UNEXPECTED_SHAPE": {
        "含义": "公开来源返回的内容结构与预期不符",
        "处置": "记实际结构后继续下一个；不用这份数据，也不改内置生成器",
    },
}
CROSSMATCH_RESULTS: tuple[str, ...] = ("相合", "相合", "相合", "不相合")
ABO_VALUES: tuple[str, ...] = ("A", "B", "O", "AB")
RHD_VALUES: tuple[str, ...] = ("Positive", "Negative")
PRIORITIES: tuple[str, ...] = ("常规", "常规", "常规", "急救")
VOID_REASONS: tuple[str, ...] = (
    "申请撤销未发血",
    "误发袋次作废回收",
    "血袋破损报废",
    "患者放弃输血",
)
ADVERSE_REACTIONS: tuple[str, ...] = ("发热", "寒战", "皮疹", "血红蛋白尿")
ADVERSE_MEASURES: tuple[str, ...] = (
    "停止输血并对症处理",
    "减慢输血速度后观察",
    "报告输血科并复查",
)
ADVERSE_OUTCOMES: tuple[str, ...] = ("好转", "好转", "治愈")
OBSERVATION_ITEMS: tuple[tuple[str, str], ...] = (
    ("输注速度", "60"),
    ("患者反应", "无"),
)

#: FHIR 扩展基地址（与产品内受理层同一份）
EXTENSION_BASE = "http://blood-audit.local/fhir/StructureDefinition/"

BUNDLE_NAME = "cohort_bundle.json"
DELIVERY_XLSX_NAME = "cohort_delivery.xlsx"
DELIVERY_CSV_NAME = "cohort_delivery.csv"
VIEWS_LOAD_NAME = "views_load.sql"
MANIFEST_NAME = "manifest.json"
VIEW_FILES: dict[str, str] = {
    "blood_request": "views_blood_request.csv",
    "blood_issue": "views_blood_issue.csv",
    "transfusion_record": "views_transfusion_record.csv",
}

#: 床旁投递表的列（中文表头 → 规范字段名靠别名总表折算）
DELIVERY_COLUMNS: tuple[str, ...] = (
    "袋号",
    "产品编码",
    "血型ABO",
    "血型RhD",
    "容量(ml)",
    "配血结果",
    "发血时间",
    "发血人",
    "输血开始时间",
    "输血结束时间",
    "输血执行人",
    "知情同意签署时间",
    "知情同意签署人",
    "适应证判断签字",
    "适应证判断时间",
    "申请单号",
    "申请科室",
    "申请时间",
    "优先级",
    "适应证码",
    "急救标志",
    "输后管理时间",
    "输后管理人",
    "不良反应发现时间",
    "不良反应发现人",
    "不良反应表现",
    "处置措施",
    "转归",
    "作废时间",
    "作废人",
    "作废理由",
    "重复申请单号",
    "同申请另一袋号",
    "观察项",
    "观察值",
    "观察时间",
    "记录人",
)

#: 投递表的分组表头（现场表就是分组并排的）
DELIVERY_GROUPS: tuple[str, ...] = (
    "血袋信息",
    "配血与发血",
    "临床输血",
    "知情同意与适应证",
    "用血申请",
    "输后管理",
    "不良反应",
    "作废与串单",
    "输中观察",
)

#: 只读视图的列（与 sql_mapping.yaml 一致）
VIEW_COLUMNS: dict[str, tuple[str, ...]] = {
    "blood_request": (
        "bag_no",
        "request_no",
        "requesting_dept",
        "priority",
        "reason_code",
        "emergency",
        "request_at",
        "consent_signed_at",
        "consent_signed_by",
        "indication_approved_by",
        "indication_approved_at",
        "voided_at",
        "voided_by",
        "void_reason",
        "duplicate_request_no",
    ),
    "blood_issue": (
        "bag_no",
        "product_code",
        "abo",
        "rhd",
        "volume_ml",
        "crossmatch_result",
        "issued_at",
        "issued_by",
        "sibling_bag_no",
    ),
    "transfusion_record": (
        "bag_no",
        "procedure_started_at",
        "procedure_ended_at",
        # 床旁记的「取血接收时间」——与血库台账的 issued_at 是同一件事、两侧
        # 各记一份（跨段口径仲裁的原料）。
        "blood_received_at",
        "procedure_performed_by",
        "post_management_at",
        "post_management_by",
        "adverse_event_at",
        "adverse_event_by",
        "adverse_event_reaction",
        "adverse_event_type",
        "adverse_event_measures",
        "adverse_event_outcome",
        "observation_item",
        "observation_value",
        "observation_at",
        "observation_recorder",
    ),
}


# ---------------------------------------------------------------------------
# 确定性伪随机
# ---------------------------------------------------------------------------


def _unit(seed: int, *parts: object) -> float:
    """取一个 [0, 1) 的确定性伪随机数。

    用 ``blake2b`` 而不是 ``random``：``random`` 的实现细节会随 Python 版本
    变化，同一个 seed 在不同版本上可能给出不同序列——那就不叫「可复现」了。
    """
    key = "|".join(str(part) for part in parts).encode("utf-8")
    digest = hashlib.blake2b(key, digest_size=8, key=str(seed).encode("utf-8")).digest()
    return int.from_bytes(digest, "big") / float(1 << 64)


def _pick(options: Sequence[Any], seed: int, *parts: object) -> Any:
    return options[int(_unit(seed, *parts) * len(options)) % len(options)]


def _span(low: int, high: int, seed: int, *parts: object) -> int:
    """取 [low, high] 闭区间内的确定性整数。"""
    if high <= low:
        return low
    return low + int(_unit(seed, *parts) * (high - low + 1)) % (high - low + 1)


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _now() -> str:
    """当前时刻（ISO，秒精度）。**只落在 manifest 的 volatile 块里**。"""
    return datetime.now().isoformat(timespec="seconds")


def _fmt(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%d %H:%M")


# ---------------------------------------------------------------------------
# 袋次规格
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class IssueRecord:
    """一次发血事件。一袋两发时同一袋号有两条。"""

    event_no: str
    issued_at: str
    issued_by: str


@dataclass(frozen=True)
class ObservationSpec:
    """一条输中观察。"""

    item: str
    value: str
    observed_at: str
    recorder: str


@dataclass(frozen=True)
class BagSpec:
    """一条袋次在三种取数形态下的**共同底稿**。

    三份文件都是从这里投影出来的，所以「三形态同构」不是靠对齐列名对齐出来的，
    是**同一份数据投影三次**天然同构。
    """

    index: int
    shape: str
    bag_no: str
    request_no: str
    dept: str
    priority: str
    reason_code: str
    emergency: bool
    request_at: str
    consent_signed_at: str
    consent_signed_by: str
    indication_approved_by: str
    indication_approved_at: str
    product_code: str
    abo: str
    rhd: str
    volume_ml: int
    crossmatch_result: str
    issue_records: tuple[IssueRecord, ...]
    procedure_started_at: str
    procedure_ended_at: str
    procedure_performed_by: str
    post_management_at: str
    post_management_by: str
    adverse_event_at: str
    adverse_event_by: str
    adverse_event_reaction: str
    adverse_event_measures: str
    adverse_event_outcome: str
    voided_at: str
    voided_by: str
    void_reason: str
    duplicate_request_no: str
    sibling_bag_no: str
    observations: tuple[ObservationSpec, ...]

    @property
    def serial(self) -> str:
        return self.bag_no.split("-")[-1]

    @property
    def shape_label(self) -> str:
        return SHAPE_LABELS.get(self.shape, self.shape)


def _allocate_shapes(seed: int, count: int) -> list[str]:
    """按配额把形态分给每一条袋次（最大余额法，缺额按序号补齐）。

    分完之后再按确定性打散——不然后面的袋次全是同一形态，形态分布就成了
    「前 560 条正常、后 40 条缺知情同意」，压测起来毫无意义。
    """
    total_weight = sum(weight for _, weight in SHAPE_WEIGHTS)
    exact = {
        name: count * weight / total_weight for name, weight in SHAPE_WEIGHTS
    }
    allocated = {name: int(value) for name, value in exact.items()}
    remainder = count - sum(allocated.values())
    # 余数按小数部分从大到小补齐，同分按形态名排，保证确定性
    order = sorted(
        SHAPE_WEIGHTS,
        key=lambda item: (-(exact[item[0]] - int(exact[item[0]])), item[0]),
    )
    for position in range(remainder):
        allocated[order[position % len(order)][0]] += 1

    shapes: list[str] = []
    for name, _ in SHAPE_WEIGHTS:
        shapes.extend([name] * allocated[name])
    shapes.sort(key=lambda name: SHAPE_LABELS.get(name, name))

    # 按确定性散列打散：同一 seed 得到的打散结果完全一致
    order_index = sorted(range(len(shapes)), key=lambda i: (_unit(seed, "shape", i), i))
    shuffled = [None] * len(shapes)
    for position, source in enumerate(order_index):
        shuffled[position] = shapes[source]
    return [str(item) for item in shuffled]


def generate_bags(seed: int = DEFAULT_SEED, count: int = DEFAULT_BAGS) -> list[BagSpec]:
    """生成 ``count`` 条袋次（同 seed 逐条一致）。"""
    if count <= 0:
        return []
    shapes = _allocate_shapes(seed, count)
    bags: list[BagSpec] = []
    for index in range(count):
        bags.append(_build_bag(seed, index, shapes[index]))
    return bags


def _build_bag(seed: int, index: int, shape: str) -> BagSpec:
    serial = f"{index + 1:04d}"
    bag_no = f"BT-2026-{serial}"
    request_no = f"BL-2026-{serial}"

    dept = _pick(DEPTS, seed, "dept", index)
    priority = _pick(PRIORITIES, seed, "priority", index)
    emergency = priority == "急救"
    reason_code = _pick(REASON_CODES, seed, "reason", index)

    # 基准时刻往前推：正常袋次落在最近 12 小时内（在途），超期形态回溯 3–5 天
    if shape == "overdue_no_callback":
        back_minutes = _span(3 * 24 * 60, 5 * 24 * 60, seed, "back", index)
    else:
        back_minutes = _span(5, 700, seed, "back", index)
    request_at = COHORT_REFERENCE_TIME - timedelta(minutes=back_minutes)

    consent_at = request_at + timedelta(minutes=_span(8, 25, seed, "consent", index))
    indication_at = consent_at + timedelta(minutes=_span(5, 20, seed, "indication", index))
    issued_at = indication_at + timedelta(minutes=_span(25, 90, seed, "issue", index))
    procedure_start = issued_at + timedelta(minutes=_span(15, 45, seed, "start", index))
    procedure_end = procedure_start + timedelta(minutes=_span(60, 150, seed, "end", index))
    post_at = procedure_end + timedelta(minutes=_span(25, 90, seed, "post", index))

    consent_signed_by = f"S-{4000 + index % 900:04d}"
    indication_by = f"S-{5000 + index % 700:04d}"
    issued_by = f"S-{1000 + index % 400:04d}"
    nurse = f"N-{2000 + index % 800:04d}"

    # ---- 形态改写 -------------------------------------------------------
    if shape == "missing_consent":
        consent_at = None  # type: ignore[assignment]
    if shape == "missing_indication":
        indication_at = None  # type: ignore[assignment]
    if shape == "missing_post_management":
        post_at = None  # type: ignore[assignment]
    if shape == "stage_out_of_order":
        # 同意签署晚于输血开始：环节顺序颠倒
        consent_at = procedure_start + timedelta(minutes=_span(10, 40, seed, "invert", index))
    if shape == "overdue_no_callback":
        procedure_start = None  # type: ignore[assignment]
        procedure_end = None  # type: ignore[assignment]
        post_at = None  # type: ignore[assignment]

    observations: list[ObservationSpec] = []
    if shape != "missing_observation" and shape != "overdue_no_callback":
        for order, (item, value) in enumerate(OBSERVATION_ITEMS, start=1):
            observed_at = procedure_start + timedelta(minutes=20 * order)
            observations.append(
                ObservationSpec(
                    item=item,
                    value=value,
                    observed_at=_fmt(observed_at),
                    recorder=nurse,
                )
            )
    if shape == "duplicate_callback":
        # 床旁网络不好重发一次：同一条观察再来一遍
        observations.append(observations[0])

    issue_records: list[IssueRecord] = [
        IssueRecord(
            event_no=f"FF-{serial}-1",
            issued_at=_fmt(issued_at),
            issued_by=issued_by,
        )
    ]
    if shape == "one_bag_two_issues":
        second = issued_at + timedelta(minutes=_span(60, 180, seed, "second", index))
        issue_records.append(
            IssueRecord(
                event_no=f"FF-{serial}-2",
                issued_at=_fmt(second),
                issued_by=issued_by,
            )
        )

    adverse_at = ""
    adverse_by = ""
    adverse_reaction = ""
    adverse_measures = ""
    adverse_outcome = ""
    if shape in {"adverse_event_handled", "adverse_event_unhandled"}:
        adverse_at = _fmt(procedure_end + timedelta(minutes=5))
        adverse_by = nurse
        adverse_reaction = _pick(ADVERSE_REACTIONS, seed, "reaction", index)
        adverse_measures = _pick(ADVERSE_MEASURES, seed, "measures", index)
        if shape == "adverse_event_handled":
            adverse_outcome = _pick(ADVERSE_OUTCOMES, seed, "outcome", index)

    voided_at = ""
    voided_by = ""
    void_reason = ""
    if shape == "voided_then_issued":
        # 已撤销的申请不该再出库——出了库就是流程事故
        voided_at = _fmt(request_at + timedelta(minutes=_span(2, 8, seed, "void", index)))
        voided_by = f"S-{1000 + index % 400:04d}"
        void_reason = _pick(VOID_REASONS, seed, "voidreason", index)

    duplicate_request_no = ""
    if shape == "duplicate_request_no":
        duplicate_request_no = f"BL-2026-{(index + 5000) % 10000:04d}"

    product_code = (
        f"E-{_span(1000, 9999, seed, 'gtin1', index)}"
        f"-{_span(1000, 9999, seed, 'gtin2', index)}"
        f"-{_span(1000, 9999, seed, 'gtin3', index)}"
    )

    return BagSpec(
        index=index,
        shape=shape,
        bag_no=bag_no,
        request_no=request_no,
        dept=dept,
        priority=priority,
        reason_code=reason_code,
        emergency=emergency,
        request_at=_fmt(request_at),
        consent_signed_at=_fmt(consent_at) if consent_at else "",
        consent_signed_by="" if shape == "missing_consent" else consent_signed_by,
        indication_approved_by=(
            "" if shape == "missing_indication" else indication_by
        ),
        indication_approved_at=_fmt(indication_at) if indication_at else "",
        product_code=product_code,
        abo=_pick(ABO_VALUES, seed, "abo", index),
        rhd=_pick(RHD_VALUES, seed, "rhd", index),
        volume_ml=_span(200, 400, seed, "volume", index) // 10 * 10,
        crossmatch_result=_pick(CROSSMATCH_RESULTS, seed, "crossmatch", index),
        issue_records=tuple(issue_records),
        procedure_started_at=_fmt(procedure_start) if procedure_start else "",
        procedure_ended_at=_fmt(procedure_end) if procedure_end else "",
        procedure_performed_by="" if not procedure_start else nurse,
        post_management_at=_fmt(post_at) if post_at else "",
        post_management_by="" if not post_at else nurse,
        adverse_event_at=adverse_at,
        adverse_event_by=adverse_by,
        adverse_event_reaction=adverse_reaction,
        adverse_event_measures=adverse_measures,
        adverse_event_outcome=adverse_outcome,
        voided_at=voided_at,
        voided_by=voided_by,
        void_reason=void_reason,
        duplicate_request_no=duplicate_request_no,
        sibling_bag_no="",
        observations=tuple(observations),
    )


# ---------------------------------------------------------------------------
# 形态投影
# ---------------------------------------------------------------------------


def _ext(suffix: str, value: Any, kind: str = "valueString") -> dict[str, Any]:
    return {"url": EXTENSION_BASE + suffix, kind: value}


def to_fhir_bundle(bags: Sequence[BagSpec]) -> dict[str, Any]:
    """投影成 FHIR Bundle（取数形态 ①）。"""
    entries: list[dict[str, Any]] = []
    for bag in bags:
        serial = bag.serial
        request_extensions = [
            _ext("requesting-dept", bag.dept),
            _ext("emergency", bag.emergency, "valueBoolean"),
        ]
        if bag.voided_at:
            request_extensions.append(_ext("voided-at", bag.voided_at, "valueDateTime"))
            request_extensions.append(_ext("voided-by", bag.voided_by))
            request_extensions.append(_ext("void-reason", bag.void_reason))
        if bag.duplicate_request_no:
            request_extensions.append(
                _ext("duplicate-request-no", bag.duplicate_request_no)
            )
        entries.append(
            {
                "resource": {
                    "resourceType": "ServiceRequest",
                    "id": f"req-{serial}",
                    "identifier": [
                        {
                            "system": "http://blood-audit.local/request-no",
                            "value": bag.request_no,
                        }
                    ],
                    "status": "active",
                    "priority": {"text": bag.priority},
                    "reasonCode": {"text": bag.reason_code},
                    "authoredOn": bag.request_at,
                    "requester": {"display": bag.dept},
                    "extension": request_extensions,
                }
            }
        )

        entries.append(
            {
                "resource": {
                    "resourceType": "BiologicallyDerivedProduct",
                    "id": f"bdp-{serial}",
                    "identifier": [
                        {
                            "system": "http://blood-audit.local/bag-no",
                            "value": bag.bag_no,
                        }
                    ],
                    "productCode": {"text": bag.product_code},
                    "property": [
                        {"code": {"text": "ABO"}, "valueCodeableConcept": {"text": bag.abo}},
                        {"code": {"text": "RhD"}, "valueCodeableConcept": {"text": bag.rhd}},
                    ],
                    "collection": {"quantity": {"value": bag.volume_ml, "unit": "mL"}},
                    "basedOn": [{"reference": f"ServiceRequest/req-{serial}"}],
                    "extension": [
                        _ext("bag-no", bag.bag_no),
                        _ext("crossmatch-result", bag.crossmatch_result),
                    ],
                }
            }
        )

        for order, issue in enumerate(bag.issue_records, start=1):
            entries.append(
                {
                    "resource": {
                        "resourceType": "BiologicallyDerivedProductDispense",
                        "id": f"disp-{serial}-{order}",
                        "identifier": [
                            {
                                "system": "http://blood-audit.local/issue-no",
                                "value": issue.event_no,
                            }
                        ],
                        "subject": {"reference": f"Patient/pat-{serial}"},
                        "product": [
                            {"reference": f"BiologicallyDerivedProduct/bdp-{serial}"}
                        ],
                        "basedOn": [{"reference": f"ServiceRequest/req-{serial}"}],
                        "whenHandedOver": issue.issued_at,
                        "performer": [{"actor": {"display": issue.issued_by}}],
                        "extension": [_ext("bag-no", bag.bag_no)],
                    }
                }
            )

        procedure_extensions = [_ext("bag-no", bag.bag_no)]
        for suffix, value in (
            ("consent-signed-at", bag.consent_signed_at),
            ("consent-signed-by", bag.consent_signed_by),
            ("indication-approved-at", bag.indication_approved_at),
            ("indication-approved-by", bag.indication_approved_by),
            ("post-management-at", bag.post_management_at),
            ("post-management-by", bag.post_management_by),
        ):
            if value:
                kind = "valueDateTime" if suffix.endswith("-at") else "valueString"
                procedure_extensions.append(_ext(suffix, value, kind))
        performed_period: dict[str, Any] = {}
        if bag.procedure_started_at:
            performed_period["start"] = bag.procedure_started_at
        if bag.procedure_ended_at:
            performed_period["end"] = bag.procedure_ended_at
        entries.append(
            {
                "resource": {
                    "resourceType": "Procedure",
                    "id": f"proc-{serial}",
                    "status": "completed" if bag.procedure_ended_at else "in-progress",
                    "basedOn": [{"reference": f"ServiceRequest/req-{serial}"}],
                    "performedPeriod": performed_period,
                    "performer": [{"actor": {"display": bag.procedure_performed_by}}],
                    "extension": procedure_extensions,
                }
            }
        )

        for order, observation in enumerate(bag.observations, start=1):
            entries.append(
                {
                    "resource": {
                        "resourceType": "Observation",
                        "id": f"obs-{serial}-{order}",
                        "status": "final",
                        "code": {"text": observation.item},
                        "valueString": observation.value,
                        "effectiveDateTime": observation.observed_at,
                        "basedOn": [{"reference": f"ServiceRequest/req-{serial}"}],
                        "performer": [{"actor": {"display": observation.recorder}}],
                        "extension": [_ext("bag-no", bag.bag_no)],
                    }
                }
            )

        if bag.adverse_event_at:
            adverse_extensions = [
                _ext("bag-no", bag.bag_no),
                _ext("adverse-event-by", bag.adverse_event_by),
            ]
            if bag.adverse_event_measures:
                adverse_extensions.append(
                    _ext("adverse-event-measures", bag.adverse_event_measures)
                )
            if bag.adverse_event_outcome:
                adverse_extensions.append(
                    _ext("adverse-event-outcome", bag.adverse_event_outcome)
                )
            entries.append(
                {
                    "resource": {
                        "resourceType": "AdverseEvent",
                        "id": f"ae-{serial}",
                        "event": {"text": bag.adverse_event_reaction},
                        "recorded": bag.adverse_event_at,
                        "basedOn": [{"reference": f"ServiceRequest/req-{serial}"}],
                        "extension": adverse_extensions,
                    }
                }
            )

    return {
        "resourceType": "Bundle",
        "type": "collection",
        "entry": entries,
    }


def to_view_rows(bags: Sequence[BagSpec]) -> dict[str, list[dict[str, Any]]]:
    """投影成三个只读视图的行（取数形态 ②）。"""
    request_rows: list[dict[str, Any]] = []
    issue_rows: list[dict[str, Any]] = []
    record_rows: list[dict[str, Any]] = []

    for bag in bags:
        request_rows.append(
            {
                "bag_no": bag.bag_no,
                "request_no": bag.request_no,
                "requesting_dept": bag.dept,
                "priority": bag.priority,
                "reason_code": bag.reason_code,
                "emergency": 1 if bag.emergency else 0,
                "request_at": bag.request_at,
                "consent_signed_at": bag.consent_signed_at,
                "consent_signed_by": bag.consent_signed_by,
                "indication_approved_by": bag.indication_approved_by,
                "indication_approved_at": bag.indication_approved_at,
                "voided_at": bag.voided_at,
                "voided_by": bag.voided_by,
                "void_reason": bag.void_reason,
                "duplicate_request_no": bag.duplicate_request_no,
            }
        )
        for issue in bag.issue_records:
            issue_rows.append(
                {
                    "bag_no": bag.bag_no,
                    "product_code": bag.product_code,
                    "abo": bag.abo,
                    "rhd": bag.rhd,
                    "volume_ml": bag.volume_ml,
                    "crossmatch_result": bag.crossmatch_result,
                    "issued_at": issue.issued_at,
                    "issued_by": issue.issued_by,
                    "sibling_bag_no": bag.sibling_bag_no,
                }
            )

        base = {
            "bag_no": bag.bag_no,
            "procedure_started_at": bag.procedure_started_at,
            "procedure_ended_at": bag.procedure_ended_at,
            # 与血库台账同一个时刻 → 两侧说法一致，不产生跨段冲突
            "blood_received_at": bag.issue_records[0].issued_at if bag.issue_records else "",
            "procedure_performed_by": bag.procedure_performed_by,
            "post_management_at": bag.post_management_at,
            "post_management_by": bag.post_management_by,
            "adverse_event_at": bag.adverse_event_at,
            "adverse_event_by": bag.adverse_event_by,
            "adverse_event_reaction": bag.adverse_event_reaction,
            "adverse_event_type": "",
            "adverse_event_measures": bag.adverse_event_measures,
            "adverse_event_outcome": bag.adverse_event_outcome,
        }
        if bag.observations:
            for observation in bag.observations:
                row = dict(base)
                row["observation_item"] = observation.item
                row["observation_value"] = observation.value
                row["observation_at"] = observation.observed_at
                row["observation_recorder"] = observation.recorder
                record_rows.append(row)
        else:
            row = dict(base)
            row["observation_item"] = ""
            row["observation_value"] = ""
            row["observation_at"] = ""
            row["observation_recorder"] = ""
            record_rows.append(row)

    return {
        "blood_request": request_rows,
        "blood_issue": issue_rows,
        "transfusion_record": record_rows,
    }


def to_delivery_rows(bags: Sequence[BagSpec]) -> list[list[str]]:
    """投影成床旁投递表的行（取数形态 ③）。

    现场表的样子：一袋血一行，观察挂在下一行（袋号留空）。**一袋两发**就是
    同一袋号再来一行（换发血时间），**重复回传**就是同一条观察再来一行。
    """
    rows: list[list[str]] = []
    for bag in bags:
        first_issue = bag.issue_records[0]
        rows.append(
            [
                bag.bag_no,
                bag.product_code,
                bag.abo,
                bag.rhd,
                str(bag.volume_ml),
                bag.crossmatch_result,
                first_issue.issued_at,
                first_issue.issued_by,
                bag.procedure_started_at,
                bag.procedure_ended_at,
                bag.procedure_performed_by,
                bag.consent_signed_at,
                bag.consent_signed_by,
                bag.indication_approved_by,
                bag.indication_approved_at,
                bag.request_no,
                bag.dept,
                bag.request_at,
                bag.priority,
                bag.reason_code,
                "是" if bag.emergency else "否",
                bag.post_management_at,
                bag.post_management_by,
                bag.adverse_event_at,
                bag.adverse_event_by,
                bag.adverse_event_reaction,
                bag.adverse_event_measures,
                bag.adverse_event_outcome,
                bag.voided_at,
                bag.voided_by,
                bag.void_reason,
                bag.duplicate_request_no,
                bag.sibling_bag_no,
                "",
                "",
                "",
                "",
            ]
        )
        for issue in bag.issue_records[1:]:
            # 一袋两发：同一袋号再来一条发血记录
            row = [""] * len(DELIVERY_COLUMNS)
            row[0] = bag.bag_no
            row[6] = issue.issued_at
            row[7] = issue.issued_by
            rows.append(row)
        for observation in bag.observations:
            row = [""] * len(DELIVERY_COLUMNS)
            row[33] = observation.item
            row[34] = observation.value
            row[35] = observation.observed_at
            row[36] = observation.recorder
            rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# 写盘
# ---------------------------------------------------------------------------


def _write_bytes(path: Path, payload: bytes) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return {
        "path": path.name,
        "bytes": len(payload),
        "sha256": sha256_bytes(payload),
    }


def _write_delivery_xlsx(path: Path, bags: Sequence[BagSpec]) -> bytes:
    from openpyxl import Workbook

    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "床旁输血记录回传单"
    sheet.append(["床旁输血记录回传单（合成压力队列）"] + [""] * (len(DELIVERY_COLUMNS) - 1))

    groups: list[str] = []
    for group in DELIVERY_GROUPS:
        span = {
            "血袋信息": 5,
            "配血与发血": 2,
            "临床输血": 3,
            "知情同意与适应证": 4,
            "用血申请": 5,
            "输后管理": 2,
            "不良反应": 4,
            "作废与串单": 4,
            "输中观察": 4,
        }[group]
        for offset in range(span):
            groups.append(group if offset == 0 else "")
    sheet.append(groups[: len(DELIVERY_COLUMNS)])
    sheet.append(list(DELIVERY_COLUMNS))
    for row in to_delivery_rows(bags):
        sheet.append(row)
    buffer = io.BytesIO()
    workbook.save(buffer)
    return _normalize_xlsx(buffer.getvalue())


#: xlsx 里的固定时间戳（Excel 会把「创建时间」写进包内，重跑就变字节）
_XLSX_FIXED_TIME = "2026-12-03T00:00:00Z"
_XLSX_FIXED_ZIP_TIME = (2026, 12, 3, 0, 0, 0)

_CORE_TIMESTAMP_RE = re.compile(
    r"(<dcterms:(?:created|modified)[^>]*>)([^<]*)(</dcterms:(?:created|modified)>)"
)


def _normalize_xlsx(payload: bytes) -> bytes:
    """把 xlsx 包洗成**逐字节可复现**的。

    Excel 包里存着「文档创建时间」，openpyxl 每次保存都写当前时刻——同 seed
    重跑文件内容变一个字节，sha256 就没法当证据。这里把时间戳钉死、把包内条目
    顺序排定、压缩参数固定，产物就与「什么时候跑的」无关了。
    """
    source = zipfile.ZipFile(io.BytesIO(payload))
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as target:
        for name in sorted(source.namelist()):
            data = source.read(name)
            if name == "docProps/core.xml":
                data = _CORE_TIMESTAMP_RE.sub(
                    lambda match: match.group(1) + _XLSX_FIXED_TIME + match.group(3),
                    data.decode("utf-8"),
                ).encode("utf-8")
            info = zipfile.ZipInfo(name, date_time=_XLSX_FIXED_ZIP_TIME)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o600 << 16
            target.writestr(info, data)
    return buffer.getvalue()


def _csv_bytes(header: Sequence[str], rows: Iterable[Sequence[Any]]) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(list(header))
    for row in rows:
        writer.writerow(["" if cell is None else str(cell) for cell in row])
    return buffer.getvalue().encode("utf-8")


def _sql_literal(value: Any) -> str:
    if value is None or value == "":
        return "NULL"
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    text = str(value).replace("'", "''")
    return f"'{text}'"


def _views_load_sql(rows_by_view: Mapping[str, Sequence[Mapping[str, Any]]]) -> bytes:
    """生成 SQLite 装载脚本（建表 + 建视图 + 批量 INSERT）。

    这是**测试数据层**的替身：真实院内是 Oracle / MySQL，产品的取数走的是
    ``BLOOD_DB_DSN`` 指向的真库（环境变量），这里只是把同一批视图数据放进
    内存库，好让同一套适配器读它——**替身不是最终对接方式**。
    """
    parts: list[str] = [
        "-- 合成队列的只读视图装载脚本（测试数据层替身）",
        "-- 由 scripts/gen_synthetic_cohort.py 生成，请勿手工编辑",
        "",
    ]
    for view, rows in rows_by_view.items():
        columns = VIEW_COLUMNS[view]
        table = f"t_{view}"
        parts.append(f"CREATE TABLE {table} (")
        parts.append(",\n".join(f"    {column} TEXT" for column in columns))
        parts.append(");")
        parts.append("")
        chunk_size = 200
        for start in range(0, len(rows), chunk_size):
            chunk = rows[start : start + chunk_size]
            values = ",\n".join(
                "(" + ", ".join(_sql_literal(row.get(column)) for column in columns) + ")"
                for row in chunk
            )
            parts.append(f"INSERT INTO {table} VALUES\n{values};")
            parts.append("")
        selection = ", ".join(columns)
        parts.append(f"CREATE VIEW {view} ({selection}) AS SELECT {selection} FROM {table};")
        parts.append("")
    return ("\n".join(parts)).encode("utf-8")


def write_cohort_files(
    bags: Sequence[BagSpec], out_dir: Path
) -> dict[str, Any]:
    """把一批袋次写成三种形态的文件，返回 ``{文件名: {bytes, sha256}}``。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    written: dict[str, Any] = {}

    bundle = json.dumps(
        to_fhir_bundle(bags), ensure_ascii=False, indent=2, sort_keys=False
    ).encode("utf-8")
    written[BUNDLE_NAME] = _write_bytes(out_dir / BUNDLE_NAME, bundle)

    rows_by_view = to_view_rows(bags)
    for view, filename in VIEW_FILES.items():
        payload = _csv_bytes(VIEW_COLUMNS[view], rows_by_view[view])
        written[filename] = _write_bytes(out_dir / filename, payload)
    written[VIEWS_LOAD_NAME] = _write_bytes(
        out_dir / VIEWS_LOAD_NAME, _views_load_sql(rows_by_view)
    )

    written[DELIVERY_XLSX_NAME] = _write_bytes(
        out_dir / DELIVERY_XLSX_NAME, _write_delivery_xlsx(out_dir / DELIVERY_XLSX_NAME, bags)
    )
    # 床旁多半是 Excel 另存的 CSV（GB18030），走的是解码器的第二条分支
    delivery_csv = _csv_bytes(DELIVERY_COLUMNS, to_delivery_rows(bags))
    written[DELIVERY_CSV_NAME] = _write_bytes(
        out_dir / DELIVERY_CSV_NAME, delivery_csv.decode("utf-8").encode("gb18030")
    )

    return {"written": written, "rows_by_view": rows_by_view}


# ---------------------------------------------------------------------------
# 公开数据探测
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PublicSource:
    """一个公开数据来源。"""

    id: str
    url: str
    expect: str
    purpose: str


@dataclass
class SourceResult:
    """一次探测的结果。**拉不到也是结果**，要记下来。"""

    id: str
    url: str
    purpose: str
    status: str
    reason_code: str
    detail: str = ""
    attempts: int = 0
    bytes: int = 0
    sha256: str = ""
    records: int = 0
    saved_to: str = ""
    #: 探测时刻。**不进 ``to_dict()``**：时间戳每次都变，manifest 的其余部分
    #: 要能逐字段一致；时间统一放在 ``volatile`` 块里。
    attempted_at: str = ""
    succeeded_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "url": self.url,
            "purpose": self.purpose,
            "status": self.status,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "attempts": self.attempts,
            "bytes": self.bytes,
            "sha256": self.sha256,
            "records": self.records,
            "saved_to": self.saved_to,
        }

    def timing(self) -> dict[str, Any]:
        return {"attempted_at": self.attempted_at, "succeeded_at": self.succeeded_at}


def _public_sources_from_env(env: Mapping[str, str] | None = None) -> list[PublicSource]:
    """读 ``PUBLIC_DATASET_URLS``；没设就用内置清单。

    环境变量给的是**逗号或换行分隔的 URL 列表**，整体替换内置清单——
    院内自建的数据源直接塞进来即可，不必改代码。
    """
    environ = os.environ if env is None else env
    raw = (environ.get(PUBLIC_URL_ENV) or "").strip()
    if not raw:
        return [
            PublicSource(
                id=item["id"],
                url=item["url"],
                expect=item["expect"],
                purpose=item["purpose"],
            )
            for item in DEFAULT_PUBLIC_SOURCES
        ]
    urls = [item.strip() for item in raw.replace("\n", ",").split(",")]
    urls = [item for item in urls if item]
    sources: list[PublicSource] = []
    for position, url in enumerate(urls, start=1):
        expect = "zip" if url.lower().endswith(".zip") else "fhir-resource"
        sources.append(
            PublicSource(
                id=f"public-{position:02d}",
                url=url,
                expect=expect,
                purpose="环境变量指定的公开数据来源",
            )
        )
    return sources


def _fetch(url: str, timeout: float) -> bytes:
    request = urllib.request.Request(
        url, headers={"User-Agent": "blood-audit-synth/1.0 (+cohort generator)"}
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310
        return response.read()


def probe_public_sources(
    *,
    offline: bool = False,
    timeout: float = 10.0,
    retries: int = 2,
    save_dir: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> list[SourceResult]:
    """逐个探测公开数据来源。

    **任何一种失败都不中断**——记下原因码继续下一个。全挂了就走内置生成器
    （manifest 里 ``degraded=true``）。断网不该让整轮跑挂。
    """
    sources = _public_sources_from_env(env)
    results: list[SourceResult] = []
    for source in sources:
        if offline:
            results.append(
                SourceResult(
                    id=source.id,
                    url=source.url,
                    purpose=source.purpose,
                    status="skipped",
                    reason_code="E_PUBLIC_SOURCE_OFFLINE",
                    detail="--offline：按要求跳过公开数据探测，直接用内置生成器",
                    attempted_at=_now(),
                )
            )
            continue

        detail = ""
        reason_code = ""
        status = "unreachable"
        payload = b""
        attempts = 0
        attempted_at = _now()
        succeeded_at = ""
        for attempt in range(1, max(1, retries) + 1):
            attempts = attempt
            try:
                payload = _fetch(source.url, timeout)
                status = "downloaded"
                succeeded_at = _now()
                break
            except urllib.error.HTTPError as exc:
                reason_code = "E_PUBLIC_SOURCE_HTTP_ERROR"
                detail = f"HTTP {exc.code}"
            except TimeoutError:
                reason_code = "E_PUBLIC_SOURCE_TIMEOUT"
                detail = f"超过 {timeout:g} 秒未响应"
            except urllib.error.URLError as exc:
                reason_code = "E_PUBLIC_SOURCE_UNREACHABLE"
                detail = f"{type(exc.reason).__name__ if exc.reason else 'URLError'}"
            except Exception as exc:  # noqa: BLE001 - 探测不许因任何异常中断
                reason_code = "E_PUBLIC_SOURCE_UNREACHABLE"
                detail = type(exc).__name__
            if attempt < max(1, retries):
                time.sleep(min(1.5 * attempt, 3.0))

        records = 0
        saved_to = ""
        if status == "downloaded":
            if not payload:
                status = "rejected"
                reason_code = "E_PUBLIC_SOURCE_EMPTY"
                detail = "响应体为空"
            else:
                suffix = ".zip" if source.expect == "zip" else ".json"
                if save_dir is not None:
                    target = save_dir / f"{source.id}{suffix}"
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(payload)
                    saved_to = target.name
                records = _count_records(payload, source.expect)
                if records <= 0:
                    status = "rejected"
                    reason_code = "E_PUBLIC_SOURCE_UNEXPECTED_SHAPE"
                    detail = (
                        "响应体不是预期的 FHIR 资源（多半是站点返回的 HTML 壳页）"
                        if source.expect == "fhir-resource"
                        else "响应体不是预期的压缩包"
                    )

        results.append(
            SourceResult(
                id=source.id,
                url=source.url,
                purpose=source.purpose,
                status=status,
                reason_code=reason_code,
                detail=detail,
                attempts=attempts,
                bytes=len(payload),
                sha256=sha256_bytes(payload) if payload else "",
                records=records,
                saved_to=saved_to,
                attempted_at=attempted_at,
                succeeded_at=succeeded_at,
            )
        )
    return results


def _count_records(payload: bytes, expect: str) -> int:
    """数一数这个来源里有多少条可用的记录（数不出就 0 = 形态不对）。"""
    if expect == "zip":
        try:
            with zipfile.ZipFile(io.BytesIO(payload)) as archive:
                return len(archive.namelist())
        except zipfile.BadZipFile:
            return 0
    try:
        document = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return 0
    if not isinstance(document, dict):
        return 0
    if document.get("resourceType") == "Bundle":
        entries = document.get("entry")
        return len(entries) if isinstance(entries, list) else 0
    return 1 if document.get("resourceType") else 0


def field_checks(results: Sequence[SourceResult], save_dir: Path | None) -> list[dict[str, Any]]:
    """拿拉到的官方样例对照本院投影的字段口径。

    对不上就**记成漂移**，不悄悄改代码——改口径是另一个任务的事，这里只负责
    让「本院投影认不认得官方写法」变成一条看得见的记录。
    """
    from ..ingest.normalize import normalize_bdp, normalize_dispense, recognize_product_code

    checks: list[dict[str, Any]] = []
    if save_dir is None:
        return checks
    for result in results:
        if result.status != "downloaded" or not result.saved_to:
            continue
        path = save_dir / result.saved_to
        if path.suffix != ".json":
            continue
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        resource_type = str(document.get("resourceType") or "")
        if resource_type == "BiologicallyDerivedProduct":
            fields = normalize_bdp(document)
            product_code = str(fields.get("product_code") or "")
            results = {
                "bag_no_recognized": bool(fields.get("bag_no")),
                "abo_detected": bool(fields.get("abo")),
                "rhd_detected": bool(fields.get("rhd")),
                "volume_detected": fields.get("volume_ml") is not None,
                "product_code_form": recognize_product_code(product_code),
            }
            checks.append(
                {
                    "source": result.id,
                    "resource_type": resource_type,
                    "checks": results,
                    "drift": sorted(
                        name for name, value in results.items() if value in (False, "unknown")
                    ),
                    "note": (
                        "本院 profile 的投影比 FHIR R5 通用样例更窄（袋号取扩展、"
                        "血型取 property.code.text、产品编码取 ISBT 128 形态）。"
                        "对不上记成漂移，只提示不判定——改口径是另一件事，"
                        "这里只负责让它看得见。"
                    ),
                }
            )
        elif resource_type == "BiologicallyDerivedProductDispense":
            fields = normalize_dispense(document)
            results = {
                "issued_at_detected": bool(fields.get("issued_at")),
                "issued_by_detected": bool(fields.get("issued_by")),
            }
            checks.append(
                {
                    "source": result.id,
                    "resource_type": resource_type,
                    "checks": results,
                    "drift": sorted(name for name, value in results.items() if not value),
                    "note": (
                        "发血时间是跨段口径仲裁的分界，认不出就挂起；"
                        "FHIR R5 通用样例本身就不带交付时点与执行人。"
                    ),
                }
            )
    return checks


# ---------------------------------------------------------------------------
# 自检：三种形态是不是同一件事
# ---------------------------------------------------------------------------


def _chain_signature(chain: Any) -> dict[str, Any]:
    return {
        "fields": {
            key: (value.isoformat(sep=" ") if hasattr(value, "isoformat") else value)
            for key, value in sorted(chain.fields.items())
            if key not in {"bag_no", "patient_ref"}
        },
        "observations": [
            (o.item, o.value, o.observed_at.isoformat(sep=" ") if o.observed_at else "", o.recorder)
            for o in chain.observations
        ],
    }


def verify_isomorphic(
    bundle: Mapping[str, Any],
    delivery_rows: Sequence[Sequence[str]],
    load_sql: bytes,
) -> dict[str, Any]:
    """把三份文件读回来逐袋比对。

    这一步是**生成器自己的验收**：三份文件不是同一件事的三种写法就当场报出来，
    不用等到压测那轮才发现「只读视图那条路少带了两个字段」。
    """
    from sqlalchemy import create_engine, text

    from ..ingest.file_adapter import build_chains
    from ..ingest.fhir_adapter import build_chains_from_resources
    from ..ingest.sql_adapter import SqlAdapter, SqlConfig, load_mapping

    resources = [entry["resource"] for entry in bundle.get("entry", [])]
    fhir_chains = {chain.bag_no: chain for chain in build_chains_from_resources(resources)}

    engine = create_engine("sqlite://")
    script = load_sql.decode("utf-8")
    with engine.connect() as connection:
        for statement in script.split(";"):
            if statement.strip():
                connection.execute(text(statement))
        connection.commit()
    adapter = SqlAdapter(SqlConfig(dsn="sqlite://"), mapping=load_mapping(), engine=engine)
    sql_chains = {chain.bag_no: chain for chain in adapter.fetch()}

    delivery_path = Path(tempfile.mkdtemp(prefix="blood-audit-synth-")) / "delivery.csv"
    delivery_path.write_bytes(
        _csv_bytes(DELIVERY_COLUMNS, delivery_rows).decode("utf-8").encode("gb18030")
    )
    try:
        delivery_chains = {chain.bag_no: chain for chain in build_chains(delivery_path)[0]}
    finally:
        shutil.rmtree(delivery_path.parent, ignore_errors=True)

    problems: list[str] = []
    bag_numbers = sorted(set(fhir_chains) | set(sql_chains) | set(delivery_chains))
    if len(bag_numbers) != len(fhir_chains):
        problems.append(f"FHIR 形态落了 {len(fhir_chains)} 条，与袋次总数不符")
    if len(bag_numbers) != len(sql_chains):
        problems.append(f"只读视图形态落了 {len(sql_chains)} 条，与袋次总数不符")
    if len(bag_numbers) != len(delivery_chains):
        problems.append(f"床旁投递形态落了 {len(delivery_chains)} 条，与袋次总数不符")

    for bag_no in bag_numbers:
        trio = {
            "fhir": fhir_chains.get(bag_no),
            "sql": sql_chains.get(bag_no),
            "delivery": delivery_chains.get(bag_no),
        }
        missing = [name for name, chain in trio.items() if chain is None]
        if missing:
            problems.append(f"{bag_no} 在形态 {'/'.join(missing)} 上没落下来")
            continue
        signatures = {name: _chain_signature(chain) for name, chain in trio.items()}
        reference = signatures["delivery"]
        for name in ("fhir", "sql"):
            if signatures[name]["fields"] != reference["fields"]:
                only_reference = sorted(set(reference["fields"]) - set(signatures[name]["fields"]))
                only_other = sorted(set(signatures[name]["fields"]) - set(reference["fields"]))
                problems.append(
                    f"{bag_no} 的 {name} 形态字段与床旁形态不一致"
                    f"（仅床旁有 {'/'.join(only_reference) or '无'}；"
                    f"仅 {name} 有 {'/'.join(only_other) or '无'}）"
                )
            if signatures[name]["observations"] != reference["observations"]:
                problems.append(f"{bag_no} 的 {name} 形态观察条目与床旁形态不一致")

    return {
        "bags": len(bag_numbers),
        "fhir_chains": len(fhir_chains),
        "sql_chains": len(sql_chains),
        "delivery_chains": len(delivery_chains),
        "problems": problems,
        "isomorphic": not problems,
    }


# ---------------------------------------------------------------------------
# 编排
# ---------------------------------------------------------------------------


def select_stress_subset(
    bags: Sequence[BagSpec], limit: int = 200
) -> list[BagSpec]:
    """挑一份压力集子集：**每种异常形态都要有**，再补足正常袋次。

    全是正常袋次的压力集压不出问题；全是异常的又不像现场。两者混着才像。
    """
    if limit <= 0 or not bags:
        return []
    abnormal = [bag for bag in bags if bag.shape != "normal"]
    normal = [bag for bag in bags if bag.shape == "normal"]
    # 给正常袋次留三分之一的位置：压力集全是异常像筛故障，不像现场
    normal_quota = min(len(normal), max(1, limit // 3))
    abnormal_quota = max(0, limit - normal_quota)

    picked: list[BagSpec] = []
    seen: set[str] = set()
    for bag in abnormal:
        if bag.shape not in seen:
            seen.add(bag.shape)
            picked.append(bag)
    for bag in abnormal:
        if len(picked) >= abnormal_quota:
            break
        if bag not in picked:
            picked.append(bag)
    picked = picked[:abnormal_quota]
    for bag in normal[:normal_quota]:
        picked.append(bag)
    picked.sort(key=lambda bag: bag.index)
    return picked[:limit]


@dataclass
class CohortResult:
    """一次生成的结果。"""

    manifest: dict[str, Any]
    bags: list[BagSpec]
    out_dir: Path
    stress_dir: Path | None
    verification: dict[str, Any]
    source_results: list[SourceResult] = field(default_factory=list)


def run_cohort(
    *,
    seed: int = DEFAULT_SEED,
    count: int = DEFAULT_BAGS,
    out_dir: Path | str = "data/synthetic",
    stress_dir: Path | str | None = "tests/stress/synthetic",
    offline: bool = False,
    timeout: float = 10.0,
    retries: int = 2,
    env: Mapping[str, str] | None = None,
    verify: bool = True,
) -> CohortResult:
    """跑一次完整生成：探测公开数据 → 生成袋次 → 写三种形态 → 写 manifest → 落压力集。"""
    out_path = Path(out_dir)
    public_dir = out_path / "public"
    source_results = probe_public_sources(
        offline=offline, timeout=timeout, retries=retries, save_dir=public_dir, env=env
    )
    usable = [item for item in source_results if item.status == "downloaded"]

    bags = generate_bags(seed=seed, count=count)
    written = write_cohort_files(bags, out_path)
    rows_by_view = written["rows_by_view"]

    verification: dict[str, Any] = {"skipped": True}
    if verify:
        verification = verify_isomorphic(
            to_fhir_bundle(bags),
            to_delivery_rows(bags),
            (out_path / VIEWS_LOAD_NAME).read_bytes(),
        )

    degraded = not usable
    degraded_reason = ""
    if offline:
        degraded_reason = "E_PUBLIC_SOURCE_OFFLINE"
    elif degraded:
        degraded_reason = "E_PUBLIC_SOURCE_UNREACHABLE"

    files = list(written["written"].values())
    for result in source_results:
        if result.saved_to:
            files.append(
                {
                    "path": f"public/{result.saved_to}",
                    "bytes": result.bytes,
                    "sha256": result.sha256,
                }
            )

    shape_counts: dict[str, int] = {}
    for bag in bags:
        shape_counts[bag.shape] = shape_counts.get(bag.shape, 0) + 1

    stress_path: Path | None = None
    stress_files: list[dict[str, Any]] = []
    if stress_dir:
        subset = select_stress_subset(bags)
        stress_path = Path(stress_dir)
        if stress_path.exists():
            shutil.rmtree(stress_path)
        stress_written = write_cohort_files(subset, stress_path)
        stress_files = list(stress_written["written"].values())

    manifest: dict[str, Any] = {
        "schema": SCHEMA_VERSION,
        "generator": {
            "name": "scripts/gen_synthetic_cohort.py",
            "version": GENERATOR_VERSION,
            "seed": seed,
            "bags_requested": count,
        },
        "reference_time": _fmt(COHORT_REFERENCE_TIME),
        "source": "builtin-synthetic",
        "degraded": degraded,
        "degraded_reason": degraded_reason,
        "public_sources": [item.to_dict() for item in source_results],
        "field_checks": field_checks(source_results, public_dir),
        "counts": {
            "bags": len(bags),
            "fhir_resources": sum(
                1 for entry in to_fhir_bundle(bags).get("entry", [])
            ),
            "view_rows": {name: len(rows) for name, rows in rows_by_view.items()},
            "delivery_rows": len(to_delivery_rows(bags)),
            "shapes": shape_counts,
        },
        "shape_labels": SHAPE_LABELS,
        "files": files,
        "stress_subset": {
            "path": _relative_to_project(stress_path) if stress_path else "",
            "bags": len(select_stress_subset(bags)),
            "files": stress_files,
            "note": "压力集只做压力与鲁棒性，不参与通过判定；准确率数字只来自 tests/gold/",
        },
        "verification": verification,
        "volatile": {
            "generated_at": _now(),
            "last_success_at": _last_success_at(source_results),
            "source_timing": {
                item.id: item.timing() for item in source_results
            },
            "note": "本节是易变字段（每次运行都不同）；其余字段同 seed 逐字节一致",
        },
    }
    (out_path / MANIFEST_NAME).write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    if stress_path is not None:
        (stress_path / MANIFEST_NAME).write_text(
            json.dumps(
                {
                    "schema": SCHEMA_VERSION,
                    "generator": manifest["generator"],
                    "reference_time": manifest["reference_time"],
                    "source": "builtin-synthetic",
                    "note": "压力集子集：由 scripts/gen_synthetic_cohort.py 生成，不参与通过判定",
                    "counts": {
                        "bags": len(select_stress_subset(bags)),
                        "shapes": _shape_counts(select_stress_subset(bags)),
                    },
                    "files": stress_files,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )

    return CohortResult(
        manifest=manifest,
        bags=bags,
        out_dir=out_path,
        stress_dir=stress_path,
        verification=verification,
        source_results=source_results,
    )


def _shape_counts(bags: Sequence[BagSpec]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for bag in bags:
        counts[bag.shape] = counts.get(bag.shape, 0) + 1
    return counts


#: 项目根（src/blood_audit/synth/cohort.py → 上溯三层）
_PROJECT_ROOT = Path(__file__).resolve().parents[3]


def _relative_to_project(path: Path) -> str:
    """manifest 里记相对路径——绝对路径换台机器就对不上了。"""
    try:
        return path.resolve().relative_to(_PROJECT_ROOT).as_posix()
    except ValueError:
        return path.as_posix()


def _last_success_at(results: Sequence[SourceResult]) -> str:
    """最后一次**成功**拉到公开数据的时刻（一个都没拉到就是空）。"""
    stamps = [item.succeeded_at for item in results if item.succeeded_at]
    return max(stamps) if stamps else ""
