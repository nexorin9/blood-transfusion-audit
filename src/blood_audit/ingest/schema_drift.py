"""视图结构漂移（schema drift）：**拉数之前**先探列。

院内视图改列名是常态，不是异常。信息科把 ``consent_signed_at`` 改成
``consent_at``，或者台账升级后 ``volume_ml`` 从数字列变成文本列——受理层如果
直接发 ``SELECT``，数据库那边只会回一句 ``no such column``，现场看到的仍是
一句「导入失败」，还不知道该找谁。

本模块把这件事提到取数之前：

1. **探列**：只发元数据 ``SELECT``（SQLite ``pragma_table_info`` /
   ``information_schema.columns`` / Oracle ``all_tab_columns``），**绝不写库**；
   探列语句同样过只读闸门 :func:`blood_audit.ingest.sql_adapter.assert_read_only_statement`。
2. **比对**：拿探到的列与 ``sql_mapping.yaml`` 的声明逐列比，列出四类漂移——
   **新增列 / 缺失列 / 类型变化 / 疑似改名列**。
3. **拒收**：缺**必填列**（或必填列类型变了）→ 该视图**不予受理**，报错点名
   **缺哪一列、该向谁要**，不用默认值蒙混。
4. **留痕**：新增列这类非阻断漂移**忽略但记账**，写一条配置漂移事件供信息科
   回填映射；映射配置的版本号也记进事件链，事后说得清「这一袋是按哪一版
   映射判的」。

**类型认不出来就不报**：库里的类型写法五花八门，认不出来的一律归 ``other``，
并视作与任何类型兼容——宁可漏报，也不要给现场添一条天天响的假警报。真正
「这一格的值不可信」的判断交给字段级校验器（:mod:`blood_audit.ingest.fieldcheck`）。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Mapping

from ..errors import IngestError
from ..models import EventRecord
from .fieldmap import AliasMap, active_alias_map

__all__ = [
    "CANONICAL_TYPES",
    "EVENT_CONFIG_DRIFT",
    "EVENT_MAPPING_VERSION",
    "MAPPING_FILE_HINT",
    "ColumnProbe",
    "DriftItem",
    "DriftReport",
    "SchemaDriftError",
    "canonical_db_type",
    "detect_drift",
    "probe_view_columns",
    "record_config_drift",
    "record_mapping_version",
]


#: 映射配置里可声明的规范类型（与 ``sql_mapping.yaml`` 的 ``type:`` 一致）
CANONICAL_TYPES: tuple[str, ...] = ("text", "int", "bool", "timestamp")

#: 映射配置文件在仓库里的位置（报错与建议动作里给信息科指路用）
MAPPING_FILE_HINT = "src/blood_audit/ingest/sql_mapping.yaml"

#: 配置漂移事件（新增列等非阻断漂移记账用）
EVENT_CONFIG_DRIFT = "ingest.config_drift"

#: 映射配置版本事件（这一条链是按哪一版映射判的）
EVENT_MAPPING_VERSION = "ingest.mapping_version"

#: 库里的原始类型 → 规范类型。**认不出来归 ``other``**（不猜）：
#: ``other`` 与任何类型兼容，宁可漏报也不添假警报。
_TYPE_PATTERNS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("timestamp", ("TIMESTAMP", "DATETIME", "DATE", "TIME")),
    ("bool", ("BOOLEAN", "BOOL", "BIT")),
    ("int", ("INT", "SIGNED", "UNSIGNED", "LONG")),
    ("number", ("NUMBER", "NUMERIC", "DECIMAL")),
    ("float", ("FLOAT", "DOUBLE", "REAL")),
    (
        "text",
        (
            "CHAR",
            "VARCHAR",
            "NVARCHAR",
            "NCHAR",
            "TEXT",
            "CLOB",
            "STRING",
            "CHARACTER",
            "XMLTYPE",
        ),
    ),
)

#: 兼容矩阵：配置声明的类型 ← 库里的类型，能不能照着用。
#:
#: * ``text`` ← ``text``：只有文本列能当文本列用；数字列当文本用会丢前导零
#:   （申请单号 ``0071`` 存成数字就变成 ``71``），因此**不兼容**。
#: * ``int`` ← ``int`` / ``number``：Oracle 的 ``NUMBER`` 装整数。
#: * ``bool`` ← ``bool`` / ``int``：SQLite 用整数存布尔。
#: * ``timestamp`` ← ``timestamp`` / ``text``：时间常以字符串存，
#:   写法的对错由字段级校验器按值判（``2026/1/3`` 那种）。
_TYPE_COMPATIBILITY: dict[str, frozenset[str]] = {
    "text": frozenset({"text", "other"}),
    "int": frozenset({"int", "number", "other"}),
    "bool": frozenset({"bool", "int", "other"}),
    "timestamp": frozenset({"timestamp", "text", "other"}),
}

#: 各方言的探列语句——**全部是 SELECT**，一条写语句都不发。
_PROBE_SQL: dict[str, str] = {
    "sqlite": "SELECT name, type FROM pragma_table_info(:view)",
    "oracle": (
        "SELECT column_name, data_type FROM all_tab_columns "
        "WHERE table_name = :view"
    ),
    "mysql": (
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_name = :view"
    ),
    "postgresql": (
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_name = :view"
    ),
}

#: 漂移类型
DRIFT_COLUMN_ADDED = "column_added"
DRIFT_COLUMN_MISSING = "column_missing"
DRIFT_COLUMN_RENAMED = "column_renamed"
DRIFT_TYPE_CHANGED = "type_changed"
#: 结构没探到（视图不存在、账号没权限、库连不上）——**不断言**，交给取数报错
DRIFT_PROBE_UNAVAILABLE = "probe_unavailable"

#: 严重度
SEVERITY_BLOCKING = "blocking"
SEVERITY_WARNING = "warning"
SEVERITY_INFO = "info"


def canonical_db_type(raw: str) -> str:
    """把库里的原始类型写法折成规范类型；认不出来归 ``other``（**不猜**）。"""
    text = str(raw or "").strip().upper()
    if not text:
        return "other"
    head = text.split("(", 1)[0].strip()
    parts = head.split()
    if parts:
        head = parts[0]
    for canonical, markers in _TYPE_PATTERNS:
        if any(marker in head for marker in markers):
            return canonical
    return "other"


@dataclass(frozen=True)
class ColumnProbe:
    """探到的一列。"""

    name: str
    db_type: str
    raw_type: str = ""

    @property
    def canonical_type(self) -> str:
        return canonical_db_type(self.raw_type or self.db_type)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "type": self.canonical_type,
            "raw_type": self.raw_type,
        }


@dataclass(frozen=True)
class DriftItem:
    """一条漂移。

    ``suggestion`` 是**可执行的中文建议**——现场拿到就能照着做，
    不用再打电话问「那这个该怎么弄」。
    """

    kind: str
    view: str
    column: str
    field: str = ""
    expected: str = ""
    actual: str = ""
    suggestion: str = ""
    severity: str = SEVERITY_WARNING
    paired_column: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "view": self.view,
            "column": self.column,
            "field": self.field,
            "expected": self.expected,
            "actual": self.actual,
            "suggestion": self.suggestion,
            "severity": self.severity,
            "paired_column": self.paired_column,
        }


@dataclass(frozen=True)
class DriftReport:
    """一个视图的漂移结论。"""

    view: str
    label: str = ""
    owner: str = ""
    mapping_version: str = ""
    items: tuple[DriftItem, ...] = ()
    probed: Mapping[str, ColumnProbe] = field(default_factory=dict)

    # -- 取各类漂移 -------------------------------------------------------

    def by_kind(self, kind: str) -> list[DriftItem]:
        return [item for item in self.items if item.kind == kind]

    @property
    def added(self) -> list[DriftItem]:
        return self.by_kind(DRIFT_COLUMN_ADDED)

    @property
    def missing(self) -> list[DriftItem]:
        return self.by_kind(DRIFT_COLUMN_MISSING)

    @property
    def renamed(self) -> list[DriftItem]:
        return self.by_kind(DRIFT_COLUMN_RENAMED)

    @property
    def type_changes(self) -> list[DriftItem]:
        return self.by_kind(DRIFT_TYPE_CHANGED)

    @property
    def blocking(self) -> list[DriftItem]:
        return [item for item in self.items if item.severity == SEVERITY_BLOCKING]

    @property
    def has_drift(self) -> bool:
        return bool(self.items)

    def to_dict(self) -> dict[str, Any]:
        return {
            "view": self.view,
            "label": self.label,
            "owner": self.owner,
            "mapping_version": self.mapping_version,
            "probed_columns": {
                name: probe.to_dict() for name, probe in self.probed.items()
            },
            "items": [item.to_dict() for item in self.items],
            "blocking_count": len(self.blocking),
        }

    def summary_text(self) -> str:
        """一句话结论，给 CLI 与受理台错态面板用。"""
        if not self.items:
            return (
                f"视图 {self.view}：列结构与映射配置一致"
                f"（配置版本 {self.mapping_version or '未标版本'}）"
            )
        parts = [
            f"视图 {self.view}：新增 {len(self.added)} 列 · 缺失 {len(self.missing)} 列"
            f" · 类型变化 {len(self.type_changes)} 列 · 疑似改名 {len(self.renamed)} 列"
        ]
        if self.blocking:
            parts.append(f"其中 {len(self.blocking)} 条阻断受理")
        return "；".join(parts)


class SchemaDriftError(IngestError):
    """视图结构漂移导致该视图不予受理。

    带一份结构化的 :class:`DriftReport`，前端与导出物可以直接引用它，
    不必再从错误文案里抠列名。
    """

    code = "E_SQL_SCHEMA_DRIFT"

    def __init__(self, message: str, *, report: DriftReport, **kwargs: Any) -> None:
        super().__init__(message, **kwargs)
        self.report = report


# ---------------------------------------------------------------------------
# 探列
# ---------------------------------------------------------------------------


def probe_view_columns(engine: Any, view_name: str) -> dict[str, ColumnProbe]:
    """探一个视图的列名与类型。

    **只发元数据 SELECT**：SQLite 走 ``pragma_table_info``，Oracle 走
    ``all_tab_columns``，MySQL / PostgreSQL 走 ``information_schema.columns``；
    方言不认识时退回 SQLAlchemy 的元数据接口（同样是只读）。探列语句过
    :func:`assert_read_only_statement` 那道闸——**一条写语句都不发**。

    视图不存在、只读账号没权限、库连不上，各归固定错误码。
    """
    from .sql_adapter import assert_read_only_statement, classify_db_error

    dialect = getattr(getattr(engine, "dialect", None), "name", "") or ""
    sql = _PROBE_SQL.get(dialect)
    if sql is not None:
        assert_read_only_statement(sql)
        from sqlalchemy import text

        try:
            with engine.connect() as connection:
                rows = connection.execute(text(sql), {"view": view_name}).all()
        except Exception as exc:
            raise classify_db_error(exc, view=view_name, sql=sql) from exc
        return {
            str(row[0]): ColumnProbe(
                name=str(row[0]),
                db_type=canonical_db_type(str(row[1] or "")),
                raw_type=str(row[1] or ""),
            )
            for row in rows
        }

    # 方言不认识：退回 SQLAlchemy 的元数据接口（只读）
    try:
        from sqlalchemy import inspect

        columns = inspect(engine).get_columns(view_name)
    except Exception as exc:
        raise classify_db_error(exc, view=view_name, sql="<inspector>") from exc
    return {
        str(column["name"]): ColumnProbe(
            name=str(column["name"]),
            db_type=canonical_db_type(str(column.get("type") or "")),
            raw_type=str(column.get("type") or ""),
        )
        for column in columns
    }


# ---------------------------------------------------------------------------
# 比对
# ---------------------------------------------------------------------------


def detect_drift(
    view: Any,
    probed: Mapping[str, ColumnProbe],
    *,
    alias_map: AliasMap | None = None,
    mapping_version: str = "",
) -> DriftReport:
    """拿探到的列与映射配置逐列比，列出漂移。

    ``view`` 是 :class:`blood_audit.ingest.sql_adapter.ViewSpec`（带
    ``columns`` / ``label`` / ``owner``）。判定口径：

    * **缺列**：配置里声明了、库里没有。**必填列缺失 → 阻断受理**；
      非必填列缺失 → 警告（这一环少一栏作证）。
    * **新增列**：库里有、配置里没有 → **忽略但记账**（不落袋链），
      写一条配置漂移事件供信息科回填映射。
    * **类型变化**：列在，但库里的类型与配置声明不兼容 →
      必填列阻断、非必填列警告。
    * **疑似改名**：缺的列找不到、库里多出一列，且这一列经**别名表**能折到
      同一个规范字段 → 疑似改名列，给出「把配置里的 A 改成 B」的建议。

    **改名只给「疑似」**：没有人工确认之前不自动改映射配置——改错了比不改
    更糟（值会折到错的字段上）。
    """
    alias_map = alias_map or active_alias_map()
    owner = str(getattr(view, "owner", "") or "").strip()
    label = str(getattr(view, "label", "") or view.name)
    configured: Mapping[str, Mapping[str, Any]] = getattr(view, "columns", {}) or {}

    if not probed:
        # 一列都没探到 → **不断言**（视图可能压根不存在或没建成）。
        # 探不到列时把「配置里的每一列」都报成缺失，等于凭空造出一片假警报。
        return DriftReport(
            view=view.name,
            label=label,
            owner=owner,
            mapping_version=mapping_version,
            items=(),
            probed={},
        )

    items: list[DriftItem] = []
    # 别名表折出来的字段 → 库里的列名（用于配对疑似改名）
    folded: dict[str, list[str]] = {}
    for column in probed:
        canonical = alias_map.canonical(column)
        folded.setdefault(canonical, []).append(column)

    consumed: set[str] = set()  # 已被配成改名列的新增列，不再单独报「新增」
    renamed_pairs: dict[str, str] = {}

    for column, meta in configured.items():
        field_name = str(meta.get("field") or column)
        expected_type = str(meta.get("type") or "text")
        required = bool(meta.get("required"))
        probe = probed.get(column)
        if probe is not None:
            actual = probe.canonical_type
            allowed = _TYPE_COMPATIBILITY.get(expected_type, frozenset({"other"}))
            if actual not in allowed:
                items.append(
                    DriftItem(
                        kind=DRIFT_TYPE_CHANGED,
                        view=view.name,
                        column=column,
                        field=field_name,
                        expected=expected_type,
                        actual=actual,
                        severity=SEVERITY_BLOCKING if required else SEVERITY_WARNING,
                        suggestion=(
                            f"视图 {view.name} 的列 {column} 类型与配置不符"
                            f"（配置声明 {expected_type}，库里是 {actual}）："
                            f"请与{owner or '信息科接口岗'}确认这一列是否改过类型；"
                            f"在改配置前这一列的值不参与判定"
                        ),
                    )
                )
            continue

        # 列不在库里：先看能不能配成改名
        candidates = [
            name
            for name in folded.get(field_name, [])
            if name not in configured and name not in consumed
        ]
        if candidates:
            new_name = sorted(candidates)[0]
            consumed.add(new_name)
            renamed_pairs[column] = new_name
            items.append(
                DriftItem(
                    kind=DRIFT_COLUMN_RENAMED,
                    view=view.name,
                    column=column,
                    field=field_name,
                    expected=expected_type,
                    actual="",
                    severity=SEVERITY_BLOCKING if required else SEVERITY_WARNING,
                    paired_column=new_name,
                    suggestion=(
                        f"视图 {view.name} 里配置声明的列 {column} 找不到，"
                        f"但库里多出 {new_name}（疑似改名列）："
                        f"请与{owner or '信息科接口岗'}确认后，"
                        f"把 {MAPPING_FILE_HINT} 里 {column} 改成 {new_name}；"
                        f"确认前不自动改配置"
                    ),
                )
            )
            continue

        items.append(
            DriftItem(
                kind=DRIFT_COLUMN_MISSING,
                view=view.name,
                column=column,
                field=field_name,
                expected=expected_type,
                actual="",
                severity=SEVERITY_BLOCKING if required else SEVERITY_WARNING,
                suggestion=(
                    f"视图 {view.name} 里没有配置声明的列 {column}"
                    + ("（必填）" if required else "（非必填）")
                    + f"：请向{owner or '信息科接口岗'}确认这一列是改名还是撤掉；"
                    f"改名就在 {MAPPING_FILE_HINT} 里改列名，"
                    f"撤掉就先与输血科确认这一环该由谁提供"
                ),
            )
        )

    for column, probe in probed.items():
        if column in configured or column in consumed:
            continue
        items.append(
            DriftItem(
                kind=DRIFT_COLUMN_ADDED,
                view=view.name,
                column=column,
                field=alias_map.canonical(column),
                expected="",
                actual=probe.canonical_type,
                severity=SEVERITY_INFO,
                suggestion=(
                    f"视图 {view.name} 里多出配置没声明的列 {column}：已忽略"
                    f"（不落袋链、不进审核记录）；"
                    f"请信息科在 {MAPPING_FILE_HINT} 里补上映射，否则这栏的数据不会进审核记录"
                ),
            )
        )

    return DriftReport(
        view=view.name,
        label=label,
        owner=owner,
        mapping_version=mapping_version,
        items=tuple(items),
        probed=dict(probed),
    )


# ---------------------------------------------------------------------------
# 拒收与留痕
# ---------------------------------------------------------------------------


def probe_unavailable_report(
    view: Any, *, mapping_version: str = "", reason: str = ""
) -> DriftReport:
    """结构没探到时的结论：**不断言**，只留一条说明。

    视图不存在、只读账号没权限、库连不上——这些都不是「列结构漂移」，
    而是取数本身的问题，让取数那一步按它自己的错误码报（错误语义不能
    被探列改写）。这里只留一句说明，随链记进事件链。
    """
    return DriftReport(
        view=view.name,
        label=str(getattr(view, "label", "") or view.name),
        owner=str(getattr(view, "owner", "") or ""),
        mapping_version=mapping_version,
        items=(
            DriftItem(
                kind=DRIFT_PROBE_UNAVAILABLE,
                view=view.name,
                column="",
                field="",
                expected="",
                actual="",
                severity=SEVERITY_WARNING,
                suggestion=(
                    f"视图 {view.name} 的列结构没探到"
                    + (f"（{reason}）" if reason else "")
                    + "：本轮不做列结构比对，取数失败时按取数错误处置"
                ),
            ),
        ),
        probed={},
    )


def reject_on_blocking(report: DriftReport) -> None:
    """有阻断漂移就拒收该视图。

    拒收时说清三件事：**哪一列**、**该向谁要**、**改哪个文件**。

    错误码沿用受理层既有约定：**列名对不上**（缺列 / 疑似改名）用
    ``E_SQL_COLUMN_UNKNOWN``，**类型变了**用 ``E_SQL_COLUMN_TYPE_CHANGED``——
    码不随文案变，历史失败记录才对得上账。
    """
    blocking = report.blocking
    if not blocking:
        return
    columns = "、".join(item.column for item in blocking)
    who = report.owner or "信息科接口岗"
    version = report.mapping_version or "未标版本"

    missing_blockers = [
        item
        for item in blocking
        if item.kind in (DRIFT_COLUMN_MISSING, DRIFT_COLUMN_RENAMED)
    ]
    if missing_blockers:
        code = "E_SQL_COLUMN_UNKNOWN"
        detail = "、".join(
            f"{item.column}"
            + (f"（疑似改名为 {item.paired_column}）" if item.paired_column else "")
            for item in missing_blockers
        )
        message = (
            f"视图 {report.view} 与列名映射配置对不上：{detail}；"
            f"该视图不予受理，请向{who}确认后更新 {MAPPING_FILE_HINT}"
            f"（当前配置版本 {version}）"
        )
    else:
        code = "E_SQL_COLUMN_TYPE_CHANGED"
        detail = "、".join(
            f"{item.column}（配置声明 {item.expected}，库里是 {item.actual}）"
            for item in blocking
        )
        message = (
            f"视图 {report.view} 的必填列类型与列名映射配置不符：{detail}；"
            f"该视图不予受理，请向{who}确认这一列是否改过类型，并更新 "
            f"{MAPPING_FILE_HINT}（当前配置版本 {version}）"
        )

    raise SchemaDriftError(
        message,
        report=report,
        code=code,
        field_path=f"view.{report.view}",
        value=columns,
        expected=report.label or report.view,
        target_type="sql_view",
        source=(
            f"视图 {report.view} · 映射 {MAPPING_FILE_HINT}"
            f" · 版本 {version} · 咨询 {who}"
        ),
    )


def record_mapping_version(chain: Any, mapping: Any) -> EventRecord | None:
    """把映射配置的版本记进链的事件链。

    事后有人问「这一袋是按哪一版映射判的」，答案在链自己的事件链里。
    """
    version = str(getattr(mapping, "version", "") or "")
    views = sorted(getattr(mapping, "views", {}) or {})
    column_count = sum(
        len(getattr(spec, "columns", {}) or {})
        for spec in (getattr(mapping, "views", {}) or {}).values()
    )
    payload = {
        "mapping_version": version,
        "views": views,
        "view_count": len(views),
        "column_count": column_count,
    }
    digest = hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode(
            "utf-8"
        )
    ).hexdigest()[:16]
    record = EventRecord(
        seq=len(getattr(chain, "events", ())) + 1,
        kind=EVENT_MAPPING_VERSION,
        bag_no=getattr(chain, "bag_no", ""),
        at=datetime.now(),
        subject="受理层",
        source_hash=digest,
        field_path="sql_mapping.version",
        detail=payload,
    )
    add_event = getattr(chain, "add_event", None)
    if add_event is None:  # pragma: no cover - 只接受袋链
        return record
    return add_event(record)


def record_config_drift(chain: Any, report: DriftReport) -> EventRecord | None:
    """把配置漂移记进链的事件链（**只记坐标与列名，不记原始值**）。

    新增列这类非阻断漂移不拦受理，但要留痕——信息科靠这条事件回填映射。
    """
    if not report.has_drift:
        return None
    payload = {
        "view": report.view,
        "mapping_version": report.mapping_version,
        "added": [item.column for item in report.added],
        "missing": [item.column for item in report.missing],
        "renamed": [
            {"from": item.column, "to": item.paired_column} for item in report.renamed
        ],
        "type_changes": [
            {
                "column": item.column,
                "expected": item.expected,
                "actual": item.actual,
            }
            for item in report.type_changes
        ],
        "notes": [
            item.suggestion
            for item in report.items
            if item.kind == DRIFT_PROBE_UNAVAILABLE
        ],
        "blocking": [item.column for item in report.blocking],
        "item_count": len(report.items),
    }
    digest = hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode(
            "utf-8"
        )
    ).hexdigest()[:16]
    record = EventRecord(
        seq=len(getattr(chain, "events", ())) + 1,
        kind=EVENT_CONFIG_DRIFT,
        bag_no=getattr(chain, "bag_no", ""),
        at=datetime.now(),
        subject="受理层",
        source_hash=digest,
        field_path=f"view.{report.view}",
        detail=payload,
    )
    add_event = getattr(chain, "add_event", None)
    if add_event is None:  # pragma: no cover - 只接受袋链
        return record
    return add_event(record)
