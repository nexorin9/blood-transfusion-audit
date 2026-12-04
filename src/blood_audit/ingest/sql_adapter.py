"""② 只读视图适配器：输血科台账库 / HIS 的只读视图。

真实院内取数不长成 ``GET /api/v1/...``。第二常见的形态是**数据库只读视图**：
信息科给一个只读账号，DBA 在输血科台账库上开三个视图：

* ``blood_request``   —— 用血申请（含知情同意与适应证判断签字）
* ``blood_issue``     —— 配血与发血
* ``transfusion_record`` —— 输血执行、输后管理与不良反应

**只读是硬纪律**：本模块只发 ``SELECT``；任何非只读语句在执行前就被挡住
（:func:`assert_read_only_statement`），抛 ``E_SQL_NOT_READONLY``。写库的事
不该由受理层干——受理层只读，写回走另一条出站链路。

**列名不写死**：视图名与列名到统一字段名的映射走 ``sql_mapping.yaml``，
改列名改配置不改码；缺必填列 → 拒绝受理并点名缺哪一列、该找谁。

**失败必须可读**：连不上、只读账号无权限、视图不存在、列名对不上、数据不是
UTF-8，各有固定错误码（见 ``blood_audit.errors.INGEST_ERROR_CODES``）。

凭据从环境变量读（``BLOOD_DB_DSN`` / ``BLOOD_DB_USER`` / ``BLOOD_DB_PASSWORD``），
源码里不留硬编码。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

from ..errors import IngestError
from ..models import BagChain, Observation
from .fieldcheck import SourceLayout
from .fieldmap import active_alias_map, record_alias_fold
from .normalize import TIMESTAMP_FIELDS, merge_flat, normalize_chain, parse_timestamp
from .schema_drift import (
    DriftReport,
    detect_drift,
    probe_unavailable_report,
    probe_view_columns,
    record_config_drift,
    record_mapping_version,
    reject_on_blocking,
)

__all__ = [
    "DEFAULT_MAPPING_PATH",
    "SqlAdapter",
    "SqlConfig",
    "SqlMapping",
    "ViewSpec",
    "assert_read_only_statement",
    "classify_db_error",
    "load_mapping",
]

#: 列名映射配置的默认位置（随包分发，院内可另置一份用环境变量覆盖）
DEFAULT_MAPPING_PATH = Path(__file__).parent / "sql_mapping.yaml"

#: 只读语句白名单：只允许 SELECT 与 WITH（CTE），其余一律拒绝
_READONLY_PREFIX = ("select", "with")

#: 只进观察条目、**不进袋链字段**的字段（三种形态必须逐字段相等，
#: 观察三列在所有形态里都只落在 ``chain.observations`` 上）
_OBSERVATION_ONLY_FIELDS: frozenset[str] = frozenset(
    {"observation_item", "observation_value", "observation_at", "recorder"}
)

#: 非只读语句的识别特征（用于给出更具体的提示）
_WRITE_KEYWORDS = (
    "insert",
    "update",
    "delete",
    "merge",
    "drop",
    "alter",
    "truncate",
    "create",
    "grant",
    "revoke",
    "commit",
    "rollback",
)


def assert_read_only_statement(sql: str) -> None:
    """只读闸门：非 ``SELECT`` / ``WITH`` 语句一律拒绝。

    受理层的职责是读；写回走另一条出站链路（带幂等键与审计）。
    """
    statement = (sql or "").strip().lower()
    if not statement:
        raise IngestError(
            "空语句",
            code="E_SQL_NOT_READONLY",
            field_path="sql",
            value="",
            expected="SELECT / WITH 开头的只读语句",
            target_type="sql_view",
        )
    head = statement.split(None, 1)[0]
    if head not in _READONLY_PREFIX:
        raise IngestError(
            f"只读通道拒绝执行非只读语句（{head.upper()}）",
            code="E_SQL_NOT_READONLY",
            field_path="sql",
            value=statement[:120],
            expected="SELECT / WITH 开头的只读语句",
            target_type="sql_view",
        )
    for keyword in _WRITE_KEYWORDS:
        if re.search(rf"\b{keyword}\b", statement):
            raise IngestError(
                f"只读通道拒绝执行含写关键字的语句（{keyword.upper()}）",
                code="E_SQL_NOT_READONLY",
                field_path="sql",
                value=statement[:120],
                expected="SELECT / WITH 开头的只读语句",
                target_type="sql_view",
            )


@dataclass(frozen=True)
class ViewSpec:
    """一个视图的映射说明。"""

    name: str
    label: str
    key: str
    columns: dict[str, dict[str, Any]]
    #: 这一列该找谁要。列缺了、类型变了，报错里直接点名——现场不用再打电话
    #: 问「这个找谁」。
    owner: str = ""
    #: 这个视图是**哪一侧**记的：``blood_bank``（输血科台账）或 ``bedside``
    #: （床旁记录）。两侧记了同一个字段且值不同 → **不静默合并**，记成一条
    #: 跨段记录，交给跨段口径仲裁按发血时间定夺。
    side: str = ""

    @property
    def required_columns(self) -> tuple[str, ...]:
        return tuple(
            name for name, spec in self.columns.items() if spec.get("required")
        )

    def select_sql(self) -> str:
        """按映射生成 SELECT 语句（列名来自配置，改列名不改码）。"""
        columns = ", ".join(self.columns.keys())
        return f"SELECT {columns} FROM {self.name}"


@dataclass(frozen=True)
class SqlMapping:
    """整份列名映射配置。"""

    version: str
    views: dict[str, ViewSpec]

    def view(self, name: str) -> ViewSpec:
        try:
            return self.views[name]
        except KeyError as exc:
            raise IngestError(
                f"映射配置里没有视图 {name}",
                code="E_INGEST_MODE_UNKNOWN",
                field_path=f"mapping.views.{name}",
                value=name,
                expected="/".join(sorted(self.views)),
                target_type="sql_mapping",
                source="sql_mapping.yaml",
            ) from exc

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "views": {
                name: {
                    "label": spec.label,
                    "key": spec.key,
                    "columns": {
                        column: dict(meta) for column, meta in spec.columns.items()
                    },
                }
                for name, spec in self.views.items()
            },
        }


def load_mapping(path: Path | str | None = None) -> SqlMapping:
    """读列名映射配置。"""
    import yaml

    config_path = Path(path) if path else DEFAULT_MAPPING_PATH
    if not config_path.exists():
        raise IngestError(
            f"列名映射配置不存在：{config_path}",
            code="E_SQL_COLUMN_UNKNOWN",
            field_path="mapping.file",
            value=str(config_path),
            expected="sql_mapping.yaml",
            target_type="sql_mapping",
            source=str(config_path),
        )
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    views: dict[str, ViewSpec] = {}
    for name, spec in (raw.get("views") or {}).items():
        columns = {
            column: dict(meta or {})
            for column, meta in (spec.get("columns") or {}).items()
        }
        views[name] = ViewSpec(
            name=name,
            label=str(spec.get("label") or name),
            key=str(spec.get("key") or "bag_no"),
            columns=columns,
            owner=str(spec.get("owner") or ""),
            side=str(spec.get("side") or ""),
        )
    if not views:
        raise IngestError(
            "列名映射配置里一个视图都没有",
            code="E_SQL_COLUMN_UNKNOWN",
            field_path="mapping.views",
            value=str(config_path),
            expected="至少一个视图定义",
            target_type="sql_mapping",
            source=str(config_path),
        )
    return SqlMapping(version=str(raw.get("version") or "unversioned"), views=views)


@dataclass(frozen=True)
class SqlConfig:
    """只读视图连接配置。凭据从环境变量来。"""

    dsn: str
    user: str = ""
    password: str = ""
    timeout: float = 10.0
    mapping_path: Path | None = None


class SqlAdapter:
    """② 只读视图适配器。

    产出**统一袋链**：与正式接口、床旁投递表落下来的结构逐字段相等
    （conformance 测试在 ``tests/test_adapters.py``）。
    """

    kind = "sql"

    def __init__(
        self,
        config: SqlConfig,
        mapping: SqlMapping | None = None,
        engine: Any | None = None,
    ) -> None:
        self.config = config
        self.mapping = mapping or load_mapping(config.mapping_path)
        self._engine = engine

    # -- 连接 -------------------------------------------------------------

    def _connect(self) -> Any:
        """建连接。**只开只读**：URL 里不带写权限，账号由信息科配成只读。"""
        if self._engine is not None:
            return self._engine
        from sqlalchemy import create_engine

        url = self.config.dsn
        if self.config.user:
            separator = "&" if "?" in url else "?"
            url = f"{url}{separator}user={self.config.user}"
        if self.config.password:
            separator = "&" if "?" in url else "?"
            url = f"{url}{separator}password={self.config.password}"
        try:
            return create_engine(url, future=True)
        except Exception as exc:  # 引擎建不起来：连接串或驱动的问题
            raise IngestError(
                f"只读视图连不上：{exc}",
                code="E_SQL_UNREACHABLE",
                field_path="db.connect",
                value=str(exc)[:200],
                expected="可连通的只读 DSN",
                target_type="sql_view",
                source="BLOOD_DB_DSN",
            ) from exc

    def _query(self, engine: Any, sql: str, view: str) -> list[Mapping[str, Any]]:
        """执行一条只读查询，把 DBAPI 故障翻译成固定错误码。"""
        assert_read_only_statement(sql)
        from sqlalchemy import text

        try:
            with engine.connect() as connection:
                result = connection.execute(text(sql))
                return [dict(row) for row in result.mappings().all()]
        except Exception as exc:
            raise classify_db_error(exc, view=view, sql=sql) from exc

    # -- 取数 -------------------------------------------------------------

    def probe_schema(
        self, *, engine: Any | None = None, enforce: bool = True
    ) -> list[DriftReport]:
        """探一遍三个视图的结构，给出漂移结论。

        **先探列再取数**：拉数之前先比对列名映射配置，缺必填列 / 必填列类型
        变了 → 该视图**不予受理**，报错点名缺哪一列、该向谁要、改哪个文件；
        新增列这类非阻断漂移忽略但记账（写一条配置漂移事件）。

        探列只发元数据 ``SELECT``，一条写语句都不发。

        ``enforce=False`` 时**只报告不拒收**——运维查结构（``cli sql-drift``）
        与回归用例走这条路径。

        **结构没探到就不断言**：视图不存在、只读账号没权限、库连不上——
        这些是取数本身的问题，交给取数那一步按它自己的错误码报，探列不
        改写错误语义（否则同一个故障会冒出两个码，统计对不上账）。
        """
        engine = engine if engine is not None else self._connect()
        alias_map = active_alias_map()
        reports: list[DriftReport] = []
        for view_name in self.mapping.views:
            view = self.mapping.view(view_name)
            try:
                probed = probe_view_columns(engine, view_name)
            except IngestError as exc:
                reports.append(
                    probe_unavailable_report(
                        view, mapping_version=self.mapping.version, reason=exc.code
                    )
                )
                continue
            if not probed:
                # 探不到列（多见于视图不存在）：不断言，交给取数报错
                reports.append(
                    probe_unavailable_report(
                        view,
                        mapping_version=self.mapping.version,
                        reason="没探到列",
                    )
                )
                continue
            report = detect_drift(
                view,
                probed,
                alias_map=alias_map,
                mapping_version=self.mapping.version,
            )
            if enforce:
                reject_on_blocking(report)
            reports.append(report)
        return reports

    def fetch(self) -> list[BagChain]:
        """读三个视图，按袋号归并成统一袋链。

        顺序：**先探列 → 再取数**。探列发现阻断漂移就地拒收（不让一条
        结构对不上的视图把链拼成缺胳膊少腿的样子）；非阻断漂移记进事件链。
        """
        engine = self._connect()
        reports = self.probe_schema(engine=engine)
        parts: dict[str, dict[str, Any]] = {}
        rows_by_view: dict[str, list[Mapping[str, Any]]] = {}
        order: list[str] = []
        #: 跨段记录：同一规范字段**两侧各记了一份且值不同** → 两份都留着，
        #: 不静默合并（谁也不覆盖谁），交给跨段口径仲裁按发血时间定夺。
        crosses: dict[str, list[dict[str, Any]]] = {}
        #: 每个字段是谁先填上的（视图名 + 侧别），用来判断是不是跨段。
        filled_by: dict[str, dict[str, tuple[str, str]]] = {}

        for view_name in self.mapping.views:
            view = self.mapping.view(view_name)
            rows = self._query(engine, view.select_sql(), view_name)
            rows_by_view[view_name] = rows
            for row in rows:
                bag_no = str(row.get(view.key) or "").strip()
                if not bag_no:
                    continue
                if bag_no not in parts:
                    parts[bag_no] = {}
                    order.append(bag_no)
                mapped = self._map_row(view, row)
                self._collect_cross_records(
                    bag_no,
                    parts[bag_no],
                    mapped,
                    view=view,
                    crosses=crosses,
                    filled_by=filled_by,
                )
                parts[bag_no] = merge_flat(parts[bag_no], mapped)

        chains: list[BagChain] = []
        alias_map = active_alias_map()
        # 只留**院内自己加的**那几条折列（内置表的折列随包分发，不进事件链）
        folds = {
            alias: canonical
            for alias, canonical in alias_map.folds(
                column
                for view in self.mapping.views.values()
                for column in view.columns
            ).items()
            if alias in alias_map.site_overrides
        }
        for bag_no in order:
            chain = normalize_chain(parts[bag_no], source_kind="sql")
            chain.bag_no = bag_no
            chain.fields["bag_no"] = bag_no
            chain.covered_fields = self._covered_fields()
            if crosses.get(bag_no):
                chain.fields["cross_records"] = list(crosses[bag_no])
            observations = self._observations(rows_by_view, bag_no)
            chain.observations.extend(observations)
            record_alias_fold(
                chain,
                folds,
                alias_map=alias_map,
                source_label="只读视图",
            )
            # 这一条链是按哪一版列名映射取的、视图结构有没有漂移，都记进
            # 它自己的事件链（事后说得清）。
            record_mapping_version(chain, self.mapping)
            for report in reports:
                record_config_drift(chain, report)
            chains.append(chain)
        return chains

    def _covered_fields(self) -> frozenset[str]:
        """本映射里各视图实际提供的规范字段（判定内核据此判「缺项」）。

        视图里没有的列 = 这一环不由本视图作证，判定内核不去挑它的毛病。
        """
        names: set[str] = set()
        for view in self.mapping.views.values():
            for spec in view.columns.values():
                field = str(spec.get("field") or "").strip()
                if field:
                    names.add(field)
        return frozenset(names)

    def _collect_cross_records(
        self,
        bag_no: str,
        existing: Mapping[str, Any],
        mapped: Mapping[str, Any],
        *,
        view: ViewSpec,
        crosses: dict[str, list[dict[str, Any]]],
        filled_by: dict[str, dict[str, tuple[str, str]]],
    ) -> None:
        """记下**两侧各记了一份**的字段（不静默合并）。

        现场真相：同一个字段，血库的台账记一份、床旁的记录再记一份，两边值
        不一样时（发血时间差几分钟、输血开始时间台账写错了），合并成一条就
        没人知道有过两种说法。这里**两份都留着**，写清各自来自哪个视图的
        哪一列，交给跨段口径仲裁按发血时间定夺；跨不过去就挂起等人裁定。
        """
        side = view.side
        if not side:
            return
        bag_filled = filled_by.setdefault(bag_no, {})
        for field_name, value in mapped.items():
            previous = bag_filled.get(field_name)
            if previous is None:
                bag_filled[field_name] = (view.name, side)
                continue
            previous_view, previous_side = previous
            if previous_side == side:
                continue
            if existing.get(field_name) == value:
                # 两侧记的是同一个值 → 不是冲突，不用记跨段记录
                continue
            records = crosses.setdefault(bag_no, [])
            if any(
                item["field_path"] == field_name
                and item["side"] == previous_side
                for item in records
            ):
                # 这一对已经记过了（同一个视图多行时别重复记）
                continue
            records.append(
                _cross_record(
                    field_name,
                    side=previous_side,
                    value=existing.get(field_name),
                    source_anchor=f"视图 {previous_view} · {field_name}",
                )
            )
            records.append(
                _cross_record(
                    field_name,
                    side=side,
                    value=value,
                    source_anchor=f"视图 {view.name} · {field_name}",
                )
            )

    def source_layout(self) -> SourceLayout:
        """这份映射的**来源版图**：哪些栏在、坐标是哪个视图的哪一列、单位写没写。

        单位看映射配置里的 ``unit:``——视图列名不带单位信息，配置里声明了
        才算数；没声明的容量列会被字段级校验报「单位缺失」。
        """
        present: set[str] = set()
        coordinates: dict[str, str] = {}
        units: dict[str, str] = {}
        for view in self.mapping.views.values():
            for column, spec in view.columns.items():
                field = str(spec.get("field") or "").strip()
                if not field:
                    continue
                present.add(field)
                coordinates.setdefault(field, f"视图 {view.name}.{column}")
                unit = str(spec.get("unit") or "").strip()
                if unit:
                    units.setdefault(field, unit)
        return SourceLayout(
            kind="sql",
            label="只读视图",
            present=frozenset(present),
            coordinates=coordinates,
            units=units,
            config_version=self.mapping.version,
        )

    def probe(self) -> bool:
        """探活：查一次申请视图。"""
        try:
            engine = self._connect()
            view = self.mapping.view("blood_request")
            self._query(engine, view.select_sql(), "blood_request")
        except IngestError:
            return False
        return True

    # -- 行 → 规范字段 -----------------------------------------------------

    def _map_row(self, view: ViewSpec, row: Mapping[str, Any]) -> dict[str, Any]:
        """按映射把一行视图数据折成规范字段。

        缺必填列 → 拒绝受理该视图（点名缺哪一列、该找谁），不用默认值蒙混。
        **列缺了**与**列在但这行没值**是两回事：后者是行级问题（值脏），
        交给字段级校验器报，不在这里拦下整张视图。
        """
        missing = [column for column in view.required_columns if column not in row]
        if missing:
            raise IngestError(
                f"视图 {view.name} 缺必填列：{'、'.join(missing)}",
                code="E_SQL_COLUMN_UNKNOWN",
                field_path=f"view.{view.name}",
                value="、".join(missing),
                expected=view.label,
                target_type="sql_view",
                source=view.name,
            )

        mapped: dict[str, Any] = {}
        for column, meta in view.columns.items():
            value = row.get(column)
            if value is None or value == "":
                continue
            field_name = str(meta.get("field") or column)
            if field_name in _OBSERVATION_ONLY_FIELDS:
                continue
            mapped[field_name] = value
        return mapped

    def _observations(
        self, rows_by_view: Mapping[str, list[Mapping[str, Any]]], bag_no: str
    ) -> list[Observation]:
        """输中观察条目（来自 transfusion_record 视图的观察三列）。"""
        observations: list[Observation] = []
        for row in rows_by_view.get("transfusion_record", []):
            if str(row.get("bag_no") or "").strip() != bag_no:
                continue
            item = str(row.get("observation_item") or "").strip()
            value = str(row.get("observation_value") or "").strip()
            if not item and not value:
                continue
            observed_at = None
            raw_at = row.get("observation_at")
            if raw_at:
                try:
                    observed_at = parse_timestamp(str(raw_at))
                except ValueError:
                    observed_at = None
            observations.append(
                Observation(
                    item=item,
                    value=value,
                    observed_at=observed_at,
                    recorder=str(row.get("observation_recorder") or "").strip(),
                    source_row=0,
                )
            )
        return observations


def classify_db_error(exc: Exception, *, view: str, sql: str) -> IngestError:
    """把 DBAPI 故障翻译成固定错误码。

    现场只知道「连不上」没法处置；这里按故障特征给出**该找谁、缺什么**：
    认证 / 授权 → 找数据库管理员要只读授权；列名对不上 → 改映射配置；
    视图不存在 → 确认视图名；字符集不对 → 让信息科统一 UTF-8。
    """
    text = str(exc)
    lowered = text.lower()

    permission_markers = (
        "access denied",
        "permission denied",
        "not authorized",
        "password authentication failed",
        "ora-01031",
        "ora-28000",
        "privilege",
        "readonly transaction",
    )
    column_markers = (
        "no such column",
        "unknown column",
        "ora-00904",
        "invalid identifier",
    )
    table_markers = (
        "no such table",
        "ora-00942",
        "does not exist",
        "unknown table",
        "invalid object name",
    )
    encoding_markers = (
        "could not decode to utf-8",
        "codec can't decode",
        "unicodedecodeerror",
        "invalid utf-8",
    )
    unreachable_markers = (
        "unable to open database file",
        "could not connect",
        "connection refused",
        "name or service not known",
        "connection reset",
        "timed out",
        "timeout",
        "no such host",
    )

    def _hit(markers: Sequence[str]) -> bool:
        return any(marker in lowered for marker in markers)

    hint = ""
    if _hit(permission_markers):
        code = "E_SQL_PERMISSION_DENIED"
        message = f"只读账号无权限：{text[:160]}"
        hint = "BLOOD_DB_USER / BLOOD_DB_PASSWORD"
    elif _hit(column_markers):
        code = "E_SQL_COLUMN_UNKNOWN"
        message = f"视图 {view} 的列名对不上：{text[:160]}"
        hint = "src/blood_audit/ingest/sql_mapping.yaml"
    elif _hit(table_markers):
        code = "E_SQL_VIEW_MISSING"
        message = f"视图 {view} 不存在：{text[:160]}"
        hint = "BLOOD_DB_DSN"
    elif _hit(encoding_markers):
        code = "E_SQL_ENCODING"
        message = f"视图 {view} 返回的数据不是 UTF-8：{text[:160]}"
        hint = "BLOOD_DB_DSN"
    elif _hit(unreachable_markers):
        code = "E_SQL_UNREACHABLE"
        message = f"只读视图连不上：{text[:160]}"
        hint = "BLOOD_DB_DSN"
    else:
        code = "E_SQL_UNREACHABLE"
        message = f"只读视图查询失败：{text[:160]}"
        hint = "BLOOD_DB_DSN"

    source = f"{view} · {sql[:80]}"
    if hint:
        source = f"{source} · {hint}"

    return IngestError(
        message,
        code=code,
        field_path=f"view.{view}",
        value=text[:200],
        expected="可读的只读视图与只读授权",
        target_type="sql_view",
        source=source,
    )


#: 旧名保留（内部引用已统一走 :func:`classify_db_error`）
_classify_db_error = classify_db_error


def _cross_record(
    field_name: str,
    *,
    side: str,
    value: Any,
    source_anchor: str,
) -> dict[str, Any]:
    """一条跨段记录（血库侧或床旁侧各一份）。

    时间字段解析成 ``datetime``——裁定要把它**写回链上**，写回去的必须是
    能被链上那个字段接住的值，不是原始字符串。
    """
    parsed: Any = value
    at: Any = None
    if field_name in TIMESTAMP_FIELDS:
        try:
            parsed = parse_timestamp(str(value))
            at = parsed
        except ValueError:
            parsed = value
    elif isinstance(value, str) and len(value.strip()) >= 16 and value.strip()[4] == "-":
        try:
            at = parse_timestamp(value.strip())
            parsed = at
        except ValueError:
            pass
    return {
        "field_path": field_name,
        "side": side,
        "at": at,
        "value": parsed,
        "source_anchor": source_anchor,
    }
