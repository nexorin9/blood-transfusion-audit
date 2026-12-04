"""受理层错误对象：解码失败必须报到「哪一行、哪个字段、缺什么、实得什么」。

错误语义沿用源产品统一报文编解码层的口径：错误对象同时带 **目标类型名** 与
**值回显**（解码失败时把出错的原始值原样带回来），而不是只回一句「导入失败」。
本项目把它落到院内现场能直接用的形式：**字段路径 + 实际值回显 + 来源坐标**。

**错误码固定**（:data:`INGEST_ERROR_CODES`）：三种取数形态的每一条失败路径都有
一个常量错误码，前端、导出物与运行摘要引用同一张表——文案可以改，码不能改，
否则「哪一类失败」就没法统计。
"""

from __future__ import annotations

from typing import Any

__all__ = [
    "INGEST_ERROR_CODES",
    "SERVICE_ERROR_CODES",
    "DecodeError",
    "IngestError",
    "ServiceError",
    "error_code_table",
]


def _redact_error_parts(message: str, value: Any) -> tuple[str, Any]:
    """错误消息与值回显过脱敏器。

    延迟导入 :mod:`blood_audit.ingest.redact`——受理层依赖本模块，脱敏器要用
    本模块的错误类型，直接互相 import 会成环。
    """
    from .ingest.redact import scrub_text, scrub_value

    return scrub_text(message), scrub_value(value)


class IngestError(Exception):
    """受理层基类错误。

    属性
    ----
    code:
        固定错误码，供前端与导出物直接引用（不随文案变化）。
    target_type:
        出错的目标类型（对应源产品解码错误里的类型名），例：`bedside_delivery_table`。
    field_path:
        字段路径，例：`rows[17].issued_at`；表级错误给 `file`。
    value:
        实际值回显（原样字符串，不做美化），例：`2026/1/3 14:00`。
        **回显前先过脱敏器**：这一格有可能正好是患者姓名，登记过的原值会
        被替换成占位符。
    expected:
        期望形态，例：`ISO8601 时间 YYYY-MM-DD HH:MM`。
    source:
        来源坐标（投递表行号 / FHIR 资源 id / 视图列名）。
    bag_no:
        袋号（能解析出来时）。**报错要能指到哪一袋**——现场一次导入几十条，
        只说「第 3 行有问题」不够，得说「第 3 行是 BT-2026-0003 这一袋」。
    """

    code = "E_INGEST"

    def __init__(
        self,
        message: str,
        *,
        field_path: str,
        value: Any = None,
        expected: str | None = None,
        target_type: str | None = None,
        source: str | None = None,
        code: str | None = None,
        bag_no: str = "",
    ) -> None:
        if code:
            self.code = code
        # 值回显先过脱敏器：源产品那条「错误带类型名 + 值回显」的契约在本
        # 产品里要改写一笔——回显还得有（现场靠它定位哪一格坏了），但那一格
        # 有可能正好是患者姓名，不能原样挂出去。
        self.message, self.value = _redact_error_parts(message, value)
        self.field_path = field_path
        self.expected = expected
        self.target_type = target_type
        self.source = source
        self.bag_no = bag_no
        super().__init__(self.render())

    def render(self) -> str:
        """把错误渲染成一句现场能直接念出来的话。"""
        parts = [f"[{self.code}] {self.message}"]
        parts.append(f"字段路径={self.field_path}")
        if self.target_type:
            parts.append(f"目标类型={self.target_type}")
        if self.expected:
            parts.append(f"期望={self.expected}")
        parts.append(f"实际值={self.value!r}")
        if self.source:
            parts.append(f"来源={self.source}")
        if self.bag_no:
            parts.append(f"袋号={self.bag_no}")
        return "；".join(parts)

    def to_dict(self) -> dict[str, Any]:
        """落盘形态（事件链 / 导出物共用同一张错误码表）。"""
        return {
            "code": self.code,
            "message": self.message,
            "field_path": self.field_path,
            "value": self.value,
            "expected": self.expected,
            "target_type": self.target_type,
            "source": self.source,
            "bag_no": self.bag_no,
        }


class DecodeError(IngestError):
    """解码失败：字节流读不出来，或表结构认不出来。

    与行级「值脏」不同，解码失败是**硬失败**：继续往下读只会把后面的行也读歪，
    因此直接抛出，绝不静默跳过。
    """

    code = "E_DECODE"


#: 三种取数形态的固定错误码表：码 → 含义 + 处置建议。
#:
#: 前端标色、导出物汇总、运行摘要与失败路径回归套件（任务 44）都引用这一张表，
#: **文案可以改，码不能改**。改码等于把历史失败记录对不上。
INGEST_ERROR_CODES: dict[str, dict[str, str]] = {
    # —— 通用 ——
    "E_INGEST": {
        "含义": "受理失败（未归类）",
        "处置": "把错误原文与来源坐标交给信息科接口岗定位",
    },
    "E_DECODE": {
        "含义": "字节流或表结构解不出来",
        "处置": "确认文件是 UTF-8 或 GB18030 文本、表头行是否被改动",
    },
    # —— ① 正式接口（FHIR）——
    "E_FHIR_UNAUTHORIZED": {
        "含义": "FHIR 服务器拒绝令牌（401）",
        "处置": "向信息科接口岗核对 FHIR_CLIENT_TOKEN 是否过期或未生效",
    },
    "E_FHIR_FORBIDDEN": {
        "含义": "令牌有效但无该资源类型的读权限（403）",
        "处置": "向信息科接口岗申请该资源的读权限；临时可降级到只读视图或床旁投递",
    },
    "E_FHIR_NOT_FOUND": {
        "含义": "资源不存在或已被撤回（404）",
        "处置": "确认资源是否被作废；撤回的资源在链上标「资源缺失」",
    },
    "E_FHIR_CONFLICT": {
        "含义": "袋已被占用（409），疑似重复发血",
        "处置": "按重复发血留痕并转输血科人工核对，不当作普通错误吞掉",
    },
    "E_FHIR_TIMEOUT": {
        "含义": "FHIR 服务器超时",
        "处置": "重试；连续超时按降级规则切到床旁文件投递",
    },
    "E_FHIR_UNREACHABLE": {
        "含义": "FHIR 服务器连不上",
        "处置": "检查院内网络与地址；连续失败按降级规则切到床旁文件投递",
    },
    "E_FHIR_SERVER_ERROR": {
        "含义": "FHIR 服务器返回 5xx",
        "处置": "稍后重试；连续失败按降级规则切到床旁文件投递",
    },
    "E_FHIR_REJECTED": {
        "含义": "FHIR 资源被对端拒绝（返回体不是本轮能受理的资源）",
        "处置": "核对资源类型与必填字段；被拒的资源不落库，失败清单可重放",
    },
    "E_FHIR_MALFORMED": {
        "含义": "FHIR 报文不是合法 JSON 或不是 Bundle",
        "处置": "确认服务器返回的是 FHIR 资源而不是网关错误页",
    },
    "E_FHIR_PROPERTY_MISSING": {
        "含义": "血袋资源缺少 ABO / RhD 属性",
        "处置": "补齐血袋属性；缺属性的袋次不得进入相容性比对",
    },
    "E_ISBT_UNRECOGNIZED": {
        "含义": "产品编码不是可识别的 ISBT 128 形态",
        "处置": "核对血库产品编码口径；本轮只提示不判定",
    },
    "E_FHIR_UNBAGGED": {
        "含义": "FHIR 资源归不到具体袋次",
        "处置": "补 bag-no 扩展或修正引用；资源挂起等人裁定，不静默丢弃",
    },
    # —— ② 只读视图（SQL）——
    "E_SQL_UNREACHABLE": {
        "含义": "只读视图连不上（地址、网络或库不存在）",
        "处置": "核对 BLOOD_DB_DSN 与网络策略；连续失败按降级规则切到床旁文件投递",
    },
    "E_SQL_PERMISSION_DENIED": {
        "含义": "只读账号无权限（认证失败或未授权）",
        "处置": "向信息科数据库管理员申请该视图的只读授权",
    },
    "E_SQL_COLUMN_UNKNOWN": {
        "含义": "视图列名对不上（视图改名或缺列）",
        "处置": "按提示的列名更新 sql_mapping.yaml，或联系信息科确认视图结构",
    },
    "E_SQL_COLUMN_TYPE_CHANGED": {
        "含义": "视图列的类型与列名映射配置不符",
        "处置": "按提示的列名与类型更新 sql_mapping.yaml；改配置前该列的值不参与判定",
    },
    "E_SQL_SCHEMA_DRIFT": {
        "含义": "视图结构与列名映射配置漂移（结构化漂移清单已附）",
        "处置": "按漂移清单逐条处理：缺必填列先向该视图的责任人确认",
    },
    "E_SQL_VIEW_MISSING": {
        "含义": "视图不存在",
        "处置": "向信息科数据库管理员确认视图名与授权",
    },
    "E_SQL_ENCODING": {
        "含义": "视图返回的数据不是 UTF-8",
        "处置": "让信息科把视图列的字符集统一为 UTF-8；不要在受理层静默转码",
    },
    "E_SQL_NOT_READONLY": {
        "含义": "试图执行非只读语句",
        "处置": "受理层只允许 SELECT；请改用只读视图",
    },
    # —— ③ 床旁文件投递 ——
    "E_FILE_COLUMN_MISSING": {
        "含义": "投递表缺少必需列",
        "处置": "补齐缺列后重新投递；缺哪一列在错误里点名",
    },
    "E_FILE_HEADER_AMBIGUOUS": {
        "含义": "表里有多行都像字段行，无法确定取哪一行",
        "处置": "保留一行表头，或把分组的字段行合并成一行",
    },
    "E_FILE_UNSUPPORTED_FORMAT": {
        "含义": "不是受支持的投递格式",
        "处置": "导出为 xlsx 或 csv 后重新投递",
    },
    "E_FILE_INBOX_UNAVAILABLE": {
        "含义": "床旁投递目录不存在或不可写",
        "处置": "请信息科开通投递目录的写权限，或改用只读视图取数",
    },
    "E_INBOX_BATCH_CONFLICT": {
        "含义": "同一批次号带来的表内容与上次收的不一样",
        "处置": "两份表都留在挂起目录，请人工核对后决定以哪一份为准",
    },
    "E_INBOX_FILE_UNSTABLE": {
        "含义": "投递文件还在写入中（多轮扫描大小都在变）",
        "处置": "确认床旁拷贝是否卡住；文件稳定后自动受理，或人工移回投递目录",
    },
    "E_INBOX_INGEST_FAILED": {
        "含义": "投递表收到了，但袋子接不进主链",
        "处置": "看错误说明里的原因；处理完把文件放回投递目录重投即可",
    },
    # —— 取数形态切换 ——
    "E_INGEST_DEGRADED": {
        "含义": "正式接口不可达，已降级到床旁文件投递",
        "处置": "看降级原因；恢复后会自动回切，无需人工干预",
    },
    "E_INGEST_MODE_UNKNOWN": {
        "含义": "配置的取数形态不认识",
        "处置": "核对 BLOOD_INGEST_MODE / BLOOD_INGEST_FALLBACK 的取值",
    },
    # —— 字段级必填校验与缺失诊断（受理层）——
    "E_FIELD_COLUMN_ABSENT": {
        "含义": "该来源没有这一列（这一环不由本来源作证）",
        "处置": "确认这一栏该由哪个系统提供；床旁表本就不带某些栏时不算填错",
    },
    "E_FIELD_TYPE_MISMATCH": {
        "含义": "字段值与期望形态不符（时间写法 / 数值 / 布尔）",
        "处置": "按提示的期望形态改这一格；受理层不静默纠正",
    },
    "E_FIELD_VALUE_EMPTY": {
        "含义": "必填字段这一格是空的",
        "处置": "补填这一格；补不了就走跳环留痕（理由 + 审批人）",
    },
    "E_FIELD_UNIT_MISSING": {
        "含义": "带单位的字段没标明单位",
        "处置": "在栏名或取值里写清单位（如 ml），别让 ml 与 L 混着填",
    },
    "E_FIELD_REQUIRED_MISSING": {
        "含义": "某一环节的必填项没齐（按环节归集，不逐字段刷屏）",
        "处置": "按提示的环节与字段清单补齐；属该环责任科室的事",
    },
}


def error_code_table() -> list[dict[str, str]]:
    """错误码表（导出物与 README 的「错误与降级」表共用同一份）。"""
    return [
        {"code": code, "含义": item["含义"], "处置": item["处置"]}
        for code, item in INGEST_ERROR_CODES.items()
    ]


def service_error_code_table() -> list[dict[str, str]]:
    """服务层错误码表（含准入拒绝的两个码）。"""
    return [
        {"code": code, "含义": item["含义"], "处置": item["处置"]}
        for code, item in SERVICE_ERROR_CODES.items()
    ]


class ServiceError(IngestError):
    """受理台服务层错误：袋次冲突、找不到链、请求体不合法。

    与受理层错误同源（都带字段路径与值回显），但**多一个 HTTP 状态码**——
    服务层要直接回给前端，前端按状态码决定是提示、重试还是转人工。
    """

    code = "E_SERVICE"

    def __init__(
        self,
        message: str,
        *,
        code: str,
        status_code: int = 400,
        field_path: str = "",
        value: Any = None,
        source: str = "",
        extra: dict[str, Any] | None = None,
    ) -> None:
        self.status_code = status_code
        #: 随错误一起回给前端的补充字段（如准入拒绝的**依据**、当时的在途数、
        #: 被拒袋号）。前端要能直接把这些字段显示出来，不必再发一次请求去查。
        self.extra = dict(extra or {})
        super().__init__(
            message,
            field_path=field_path,
            value=value,
            source=source,
            code=code,
        )

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(self.extra)
        return payload


#: 服务层固定错误码表：码 → 含义 + 处置建议。与 :data:`INGEST_ERROR_CODES`
#: 同规矩——**文案可以改，码不能改**，否则历史失败记录对不上账。
SERVICE_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_CHAIN_EXISTS": {
        "含义": "该袋次已在链上",
        "处置": "核对袋号是否重复；若为同一申请的续报，请按幂等键走重复回传口径",
    },
    "E_CHAIN_NOT_FOUND": {
        "含义": "找不到该袋次",
        "处置": "确认袋号；该袋次可能尚未进链或已从在途列表移出",
    },
    "E_REQUEST_INVALID": {
        "含义": "请求体不合法",
        "处置": "按报错里的字段路径补齐；缺袋号无法进链",
    },
    "E_EVENT_RANGE_INVALID": {
        "含义": "补发起点不合法",
        "处置": "after 只能是不小于 0 的整数",
    },
    "E_QUERY_INVALID": {
        "含义": "总览表查询参数不合法（状态值、排序方式、页码或每页条数）",
        "处置": "按报错里的字段路径改参数；状态与排序取值见总览表筛选下拉",
    },
    "E_ADMISSION_CAPACITY_EXCEEDED": {
        "含义": "在途袋次已达输血科承接上限，本次申请先拒收",
        "处置": "与输血科确认加急承接，或等在途袋次闭环后再报；系统不静默排队",
    },
    "E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED": {
        "含义": "急救在途袋次已达急救额度上限",
        "处置": "立即联系输血科值班岗与医务科协调承接",
    },
    "E_SERVICE": {
        "含义": "受理台服务层错误（未归类）",
        "处置": "把请求 id 与错误原文交给信息科接口岗定位",
    },
    "E_INTERNAL": {
        "含义": "受理台内部未预期的异常",
        "处置": "按请求 id 在结构化日志里定位那一条；本产品不回堆栈、不回原始报文",
    },
}

