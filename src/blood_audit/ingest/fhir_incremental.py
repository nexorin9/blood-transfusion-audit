"""① 正式接口的增量拉取：游标续传 · 资源幂等 · 回执语义 · 部分成功。

正式接口不是「一次拉全量」。院内 FHIR 服务器一天里会持续产出与修改资源：
申请来了、发血了、观察回传了、袋被撤了。本模块把「持续取回来」这件事做实：

=========================================  ==========================================
能力                                         现场口径
=========================================  ==========================================
**游标续传**                                 按 ``_lastUpdated`` 拉增量，游标落本地状态表；进程重启后从上次游标接着拉
**资源幂等**                                 同一资源 id 重复拉取**不产生第二条链上节点**，重复事实留痕（计数 + 事件）
**回执语义**                                 409「袋已被占用」判为**重复发血**并留痕；404「资源被撤」在链上标「资源缺失」
**部分成功**                                 一批里几条失败，已成功的**照常入库**，失败的落失败清单**可重放**，不整批回滚
=========================================  ==========================================

**游标只走过「连续成功的前缀」**：一旦某条资源没拉下来，游标就停在它前面那条，
下一轮会把它重拉一遍（**不丢**）；重拉到的资源命中幂等台账（**不重**）。
边界用 ``ge`` 而不是 ``gt``——同一时间戳上的资源会被重取一次，台账挡住重复，
宁可多取一次，也不漏掉一条。

三张表挂在受理台**同一个库、同一个连接池**上（与事件流共用事务边界）：

* ``fhir_cursor`` —— 每类资源一个游标；
* ``fhir_resource_ledger`` —— 已入库资源的幂等台账（主键 = 资源键，幂等键唯一索引）；
* ``fhir_pull_failure`` —— 失败清单，重放时**只重拉这几条**。

**幂等键复用 M4 的口径**：发血类资源用 ``袋号:dispense:事件号``（与
:func:`~blood_audit.chain.machine.ChainMachine.dispense_idempotency_key` 同一把
尺子），其余资源用 ``袋号:fhir:类型:资源id``；台账上的唯一索引从**结构上**保证
同一资源不会产生第二条链上节点。

对应源产品客户端 crate 导出面上的**增量结果流式回流**职责
（``EngineCoreOutputStream`` / ``EngineCoreStreamDelivery``：同一批资源按顺序取回、
逐条交付、重复的不重发）。源 ``client/stream.rs`` 本轮未摘录，语义参照 +
本轮自实现并自测。
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterable, Mapping, Sequence

from sqlalchemy import Boolean, DateTime, Integer, String, Text
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from ..chain.machine import ChainMachine, ChainTransitionError
from ..errors import IngestError
from ..models import BagChain, ChainIssue, parse_iso_datetime
from ..stream.events import (
    SourceAnchor,
    StreamEvent,
    hash_payload,
    ingest_duplicate_dispense_event,
    ingest_duplicate_resource_event,
    ingest_pull_failed_event,
    ingest_resource_event,
    ingest_resource_missing_event,
)
from ..stream.store import StreamStore
from .fhir_adapter import (
    FhirAdapter,
    MERGE_ORDER,
    RESOURCE_TYPES,
    covered_fields_for,
    normalizer_for,
    own_bag_no,
    referenced_keys,
    resource_key,
    subject_admission_no,
)
from .normalize import (
    TRANSIENT_FIELDS,
    merge_flat,
    normalize_chain,
    register_transient,
)
from .redact import patient_ref_for

__all__ = [
    "STATUS_DUPLICATE",
    "STATUS_DUPLICATE_DISPENSE",
    "STATUS_FAILED",
    "STATUS_INGESTED",
    "STATUS_RESOURCE_MISSING",
    "STATUS_UNBAGGED",
    "FhirFailureRow",
    "FhirCursorRow",
    "FhirLedgerStore",
    "FhirResourceRow",
    "IncrementalFhirClient",
    "PullResult",
    "ResourceOutcome",
]

# —— 单条资源的处理结论 ——
#: 资源已入库
STATUS_INGESTED = "ingested"
#: 同一资源重复到达（幂等命中，**不产生第二条链上节点**）
STATUS_DUPLICATE = "duplicate"
#: 重复发血（服务器 409「袋已被占用」，或同袋来了第二条发血事件）
STATUS_DUPLICATE_DISPENSE = "duplicate_dispense"
#: 资源已被撤回（404），链上标「资源缺失」
STATUS_RESOURCE_MISSING = "resource_missing"
#: 资源归不到具体袋次（挂起等人裁定，不静默丢弃）
STATUS_UNBAGGED = "unbagged"
#: 申请级资源还没绑到袋次（**袋号是发血时才编的**，等血袋资源到达即自动归袋）
STATUS_PENDING_BINDING = "pending_binding"
#: 这条没拉下来（落失败清单待重放）
STATUS_FAILED = "failed"

#: **申请级**资源：它本身不带袋号，靠血袋资源回指绑定。
#:
#: 申请单先到、血袋后到是现场的常态（袋号是发血时才编的），因此这类资源在
#: 还没绑上袋次时**不是异常**——它只是「还没绑上」，等血袋资源到达即自动归袋。
REQUEST_LEVEL_TYPES: tuple[str, ...] = ("ServiceRequest",)

#: 默认要**逐条复核**的资源类型。
#:
#: 只复核发血类资源：409「袋已被占用」与 404「资源被撤」都发生在发血环节，
#: 其余资源读回来就是事实本身，不必为每条多打一次接口。
DEFAULT_REVALIDATE_TYPES: tuple[str, ...] = ("BiologicallyDerivedProductDispense",)

#: FHIR 的时间戳形态（``2026-01-05T07:50:00+08:00`` / ``…Z``）→ 项目口径
#: （``2026-01-05 07:50``）。
#:
#: 项目里的时间是**墙上时间**（病历上写的那种），不是时刻点；FHIR 服务器给的
#: 带时区偏移的 ISO 时间在这里折成墙上时间再落库，免得整条链的时间字段因为
#: 解析不了而整片留空。
_TIMESTAMP_OFFSET_RE = re.compile(
    r"^(?P<head>\d{4}-\d{2}-\d{2})[T ](?P<clock>\d{2}:\d{2}(?::\d{2})?)"
    r"(?:Z|[+-]\d{2}:?\d{2})?$"
)


def canonical_timestamp(text: str) -> str:
    """把 FHIR 的 ISO 时间折成项目口径的墙上时间（折不了就原样留着）。"""
    raw = (text or "").strip()
    if not raw:
        return ""
    matched = _TIMESTAMP_OFFSET_RE.match(raw)
    if not matched:
        return raw
    clock = matched.group("clock")
    if len(clock) == 5:
        clock = f"{clock}:00"
    return f"{matched.group('head')} {clock}"


# ---------------------------------------------------------------------------
# 三张表
# ---------------------------------------------------------------------------


class _FhirBase(DeclarativeBase):
    pass


class FhirCursorRow(_FhirBase):
    """游标表：每类资源一个 ``_lastUpdated`` 游标。"""

    __tablename__ = "fhir_cursor"

    resource_type: Mapped[str] = mapped_column(String(64), primary_key=True)
    cursor: Mapped[str] = mapped_column(String(64), default="")
    updated_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class FhirResourceRow(_FhirBase):
    """幂等台账：已入库的资源。

    ``resource_key``（``类型/id``）是主键；``idempotency_key`` 上有唯一索引——
    **同一资源不可能产生第二条链上节点**，这条保证落在数据库结构上，不是
    「记得别写重复」。

    ``ingested=False`` 的是**占位行**：资源还没到，但已被别的资源引用过
    （申请单先到、血袋后到时的中间态），占位行只记「它归哪一袋」。
    """

    __tablename__ = "fhir_resource_ledger"

    resource_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    resource_type: Mapped[str] = mapped_column(String(64), index=True, default="")
    resource_id: Mapped[str] = mapped_column(String(64), default="")
    bag_no: Mapped[str] = mapped_column(String(64), index=True, default="")
    idempotency_key: Mapped[str | None] = mapped_column(
        String(160), unique=True, nullable=True, default=None
    )
    fields_json: Mapped[str] = mapped_column(Text, default="{}")
    last_updated: Mapped[str] = mapped_column(String(64), default="")
    ingested: Mapped[bool] = mapped_column(Boolean, default=True)
    ingest_count: Mapped[int] = mapped_column(Integer, default=1)
    first_seen_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class FhirFailureRow(_FhirBase):
    """失败清单：这一条没拉下来，等着重放。"""

    __tablename__ = "fhir_pull_failure"

    resource_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    resource_type: Mapped[str] = mapped_column(String(64), default="")
    resource_id: Mapped[str] = mapped_column(String(64), default="")
    bag_no: Mapped[str] = mapped_column(String(64), default="")
    code: Mapped[str] = mapped_column(String(48), default="")
    message: Mapped[str] = mapped_column(Text, default="")
    anchor: Mapped[str] = mapped_column(Text, default="")
    attempts: Mapped[int] = mapped_column(Integer, default=1)
    last_failed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    replayed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


# ---------------------------------------------------------------------------
# 结果形态
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ResourceOutcome:
    """一条资源的处理结论。"""

    resource_key: str
    resource_type: str
    resource_id: str
    bag_no: str
    status: str
    code: str = ""
    message: str = ""
    anchor: str = ""
    idempotency_key: str = ""
    replayable: bool = False
    attempts: int = 0
    repeat_count: int = 0
    last_updated: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "resource_key": self.resource_key,
            "resource_type": self.resource_type,
            "resource_id": self.resource_id,
            "bag_no": self.bag_no,
            "status": self.status,
            "code": self.code,
            "message": self.message,
            "anchor": self.anchor,
            "idempotency_key": self.idempotency_key,
            "replayable": self.replayable,
            "attempts": self.attempts,
            "repeat_count": self.repeat_count,
            "last_updated": self.last_updated,
        }


@dataclass
class PullResult:
    """一轮拉取（或一轮重放）的运行摘要。"""

    pages: int = 0
    fetched: int = 0
    ingested: int = 0
    duplicates: int = 0
    duplicate_dispenses: int = 0
    missing: int = 0
    unbagged: int = 0
    pending_bindings: int = 0
    failed: list[ResourceOutcome] = field(default_factory=list)
    outcomes: list[ResourceOutcome] = field(default_factory=list)
    cursors_before: dict[str, str] = field(default_factory=dict)
    cursors_after: dict[str, str] = field(default_factory=dict)
    affected_bags: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        """这一轮有没有留下待重放的失败。"""
        return not self.failed

    def to_dict(self) -> dict[str, Any]:
        return {
            "pages": self.pages,
            "fetched": self.fetched,
            "ingested": self.ingested,
            "duplicates": self.duplicates,
            "duplicate_dispenses": self.duplicate_dispenses,
            "missing": self.missing,
            "unbagged": self.unbagged,
            "pending_bindings": self.pending_bindings,
            "failed_count": len(self.failed),
            "failed": [item.to_dict() for item in self.failed],
            "cursors_before": dict(self.cursors_before),
            "cursors_after": dict(self.cursors_after),
            "affected_bags": list(self.affected_bags),
        }


# ---------------------------------------------------------------------------
# 台账
# ---------------------------------------------------------------------------


class FhirLedgerStore:
    """游标 + 幂等台账 + 失败清单。

    挂在受理台**同一个引擎**上（共用连接池与事务边界）：台账、袋链状态与
    事件流要能一起提交——「资源入库了但事件没落」是最难查的那种错。
    """

    def __init__(self, engine) -> None:
        self._engine = engine
        _FhirBase.metadata.create_all(engine)
        self._sessionmaker = sessionmaker(
            bind=engine, expire_on_commit=False, future=True
        )

    @property
    def engine(self):
        return self._engine

    def session(self) -> Session:
        return self._sessionmaker()

    # -- 游标 -------------------------------------------------------------

    def get_cursor(self, resource_type: str, *, session: Session | None = None) -> str:
        def _read(sess: Session) -> str:
            row = sess.get(FhirCursorRow, resource_type)
            return row.cursor if row else ""

        if session is not None:
            return _read(session)
        with self.session() as own:
            return _read(own)

    def set_cursor(
        self,
        resource_type: str,
        cursor: str,
        *,
        at: datetime | None = None,
        session: Session | None = None,
    ) -> None:
        moment = at or datetime.now()

        def _write(sess: Session) -> None:
            row = sess.get(FhirCursorRow, resource_type)
            if row is None:
                row = FhirCursorRow(resource_type=resource_type)
                sess.add(row)
            row.cursor = cursor
            row.updated_at = moment

        if session is not None:
            _write(session)
            return
        with self.session() as own, own.begin():
            _write(own)

    # -- 幂等台账 ---------------------------------------------------------

    def get_row(
        self, resource_key: str, *, session: Session | None = None
    ) -> FhirResourceRow | None:
        def _read(sess: Session) -> FhirResourceRow | None:
            return sess.get(FhirResourceRow, resource_key)

        if session is not None:
            return _read(session)
        with self.session() as own:
            return _read(own)

    def seen(
        self, resource_key: str, *, session: Session | None = None
    ) -> FhirResourceRow | None:
        """这条资源**已经入库过**吗（占位行不算）。"""
        row = self.get_row(resource_key, session=session)
        if row is None or not row.ingested:
            return None
        return row

    def register(
        self,
        *,
        resource_key: str,
        resource_type: str,
        resource_id: str,
        bag_no: str,
        idempotency_key: str | None,
        fields: Mapping[str, Any],
        last_updated: str = "",
        at: datetime | None = None,
        session: Session | None = None,
    ) -> FhirResourceRow:
        """登记一条已入库资源（占位行则补齐）。"""
        moment = at or datetime.now()
        payload = json.dumps(fields, ensure_ascii=False, default=str)

        def _write(sess: Session) -> FhirResourceRow:
            row = sess.get(FhirResourceRow, resource_key)
            if row is None:
                row = FhirResourceRow(resource_key=resource_key)
                sess.add(row)
            row.resource_type = resource_type
            row.resource_id = resource_id
            row.bag_no = bag_no or row.bag_no
            row.idempotency_key = idempotency_key
            row.fields_json = payload
            row.last_updated = last_updated
            row.ingested = True
            row.ingest_count = (row.ingest_count or 0) + 1
            row.first_seen_at = row.first_seen_at or moment
            row.last_seen_at = moment
            return row

        if session is not None:
            return _write(session)
        with self.session() as own, own.begin():
            return _write(own)

    def link_reference(
        self,
        *,
        resource_key: str,
        resource_type: str,
        resource_id: str,
        bag_no: str,
        session: Session | None = None,
    ) -> None:
        """记一笔「这个上游资源归这一袋」（占位行）。"""
        if not bag_no:
            return

        def _write(sess: Session) -> None:
            row = sess.get(FhirResourceRow, resource_key)
            if row is None:
                sess.add(
                    FhirResourceRow(
                        resource_key=resource_key,
                        resource_type=resource_type,
                        resource_id=resource_id,
                        bag_no=bag_no,
                        idempotency_key=None,
                        fields_json="{}",
                        ingested=False,
                        ingest_count=0,
                        first_seen_at=datetime.now(),
                        last_seen_at=datetime.now(),
                    )
                )
                return
            if not row.bag_no:
                row.bag_no = bag_no

        if session is not None:
            _write(session)
            return
        with self.session() as own, own.begin():
            _write(own)

    def resources_for_bag(
        self, bag_no: str, *, session: Session | None = None
    ) -> list[FhirResourceRow]:
        def _read(sess: Session) -> list[FhirResourceRow]:
            rows = (
                sess.query(FhirResourceRow)
                .filter(FhirResourceRow.bag_no == bag_no)
                .filter(FhirResourceRow.ingested.is_(True))
                .order_by(FhirResourceRow.first_seen_at.asc())
                .all()
            )
            return list(rows)

        if session is not None:
            return _read(session)
        with self.session() as own:
            return _read(own)

    def bag_of(self, resource_key: str, *, session: Session | None = None) -> str:
        row = self.get_row(resource_key, session=session)
        return row.bag_no if row else ""

    def bump_ingest_count(
        self, resource_key: str, *, session: Session | None = None
    ) -> int:
        def _write(sess: Session) -> int:
            row = sess.get(FhirResourceRow, resource_key)
            if row is None:
                return 0
            row.ingest_count = (row.ingest_count or 0) + 1
            row.last_seen_at = datetime.now()
            return row.ingest_count

        if session is not None:
            return _write(session)
        with self.session() as own, own.begin():
            return _write(own)

    # -- 失败清单 ---------------------------------------------------------

    def record_failure(
        self, outcome: ResourceOutcome, *, session: Session | None = None
    ) -> FhirFailureRow:
        moment = datetime.now()

        def _write(sess: Session) -> FhirFailureRow:
            row = sess.get(FhirFailureRow, outcome.resource_key)
            if row is None:
                row = FhirFailureRow(resource_key=outcome.resource_key)
                sess.add(row)
            row.resource_type = outcome.resource_type
            row.resource_id = outcome.resource_id
            row.bag_no = outcome.bag_no
            row.code = outcome.code
            row.message = outcome.message
            row.anchor = outcome.anchor
            row.attempts = (row.attempts or 0) + 1
            row.last_failed_at = moment
            row.replayed_at = None
            return row

        if session is not None:
            return _write(session)
        with self.session() as own, own.begin():
            return _write(own)

    def pending_failures(self, *, session: Session | None = None) -> list[FhirFailureRow]:
        def _read(sess: Session) -> list[FhirFailureRow]:
            rows = (
                sess.query(FhirFailureRow)
                .order_by(FhirFailureRow.last_failed_at.asc())
                .all()
            )
            return list(rows)

        if session is not None:
            return _read(session)
        with self.session() as own:
            return _read(own)

    def clear_failure(
        self, resource_key: str, *, session: Session | None = None
    ) -> None:
        def _write(sess: Session) -> None:
            row = sess.get(FhirFailureRow, resource_key)
            if row is not None:
                sess.delete(row)

        if session is not None:
            _write(session)
            return
        with self.session() as own, own.begin():
            _write(own)

    def mark_replayed(
        self, resource_key: str, *, session: Session | None = None
    ) -> None:
        def _write(sess: Session) -> None:
            row = sess.get(FhirFailureRow, resource_key)
            if row is not None:
                row.replayed_at = datetime.now()

        if session is not None:
            _write(session)
            return
        with self.session() as own, own.begin():
            _write(own)


# ---------------------------------------------------------------------------
# 增量拉取客户端
# ---------------------------------------------------------------------------


class IncrementalFhirClient:
    """正式接口的增量拉取客户端。

    参数
    ----
    adapter:
        正式接口适配器（真实实现是 httpx，测试用替身——协议一致）。
    store:
        受理台的落库口（事件流与袋链状态）。台账挂在**同一个引擎**上。
    machine:
        环节状态机。默认读包内 ``stages.yaml``；发血事件的幂等键与唯一键
        拒绝都由它给出（**复用 M4 的尺子**，不另写一套）。
    revalidate_types:
        要**逐条复核**的资源类型（见 :data:`DEFAULT_REVALIDATE_TYPES`）。
    """

    def __init__(
        self,
        adapter: FhirAdapter,
        store: StreamStore,
        *,
        machine: ChainMachine | None = None,
        revalidate_types: Sequence[str] = DEFAULT_REVALIDATE_TYPES,
        page_size: int = 0,
    ) -> None:
        self.adapter = adapter
        self.store = store
        self.machine = machine or ChainMachine()
        self.revalidate_types = tuple(revalidate_types)
        self.page_size = page_size or adapter.config.page_size
        self.ledger = FhirLedgerStore(store.engine)

    # -- 主路径 -----------------------------------------------------------

    def pull(self, resource_types: Iterable[str] | None = None) -> PullResult:
        """拉一轮增量。

        返回的 :class:`PullResult` 里带着游标的前后值：拉完看一眼就知道
        「这轮从哪儿拉到哪儿」。
        """
        types = tuple(resource_types or RESOURCE_TYPES)
        result = PullResult()
        for resource_type in types:
            cursor_before = self.ledger.get_cursor(resource_type)
            result.cursors_before[resource_type] = cursor_before
            try:
                resources, pages = self.adapter.fetch_pages(
                    resource_type, self._query(cursor_before)
                )
            except IngestError as exc:
                # 整类拉不起来：这一类的游标**不动**（下一轮整类重拉），
                # 其余类型照常拉——**不整批回滚**。
                outcome = ResourceOutcome(
                    resource_key=f"{resource_type}/*",
                    resource_type=resource_type,
                    resource_id="",
                    bag_no="",
                    status=STATUS_FAILED,
                    code=exc.code,
                    message=exc.message,
                    anchor=exc.source or "",
                    replayable=True,
                )
                result.failed.append(outcome)
                result.outcomes.append(outcome)
                self._record_failure(outcome)
                result.cursors_after[resource_type] = cursor_before
                continue

            result.pages += pages
            result.fetched += len(resources)
            cursor_after = cursor_before
            blocked = False
            for resource in resources:
                outcome = self._process(resource_type, resource)
                result.outcomes.append(outcome)
                if outcome.status == STATUS_FAILED:
                    result.failed.append(outcome)
                    blocked = True
                    continue
                self._count(result, outcome)
                if outcome.bag_no and outcome.bag_no not in result.affected_bags:
                    result.affected_bags.append(outcome.bag_no)
                if not blocked:
                    cursor_after = outcome.last_updated or cursor_after
            self.ledger.set_cursor(resource_type, cursor_after)
            result.cursors_after[resource_type] = cursor_after
        return result

    def replay_failures(self, *, limit: int = 100) -> PullResult:
        """重放失败清单：**只重拉失败的那几条**，成功的早入库了不动。"""
        result = PullResult()
        rows = self.ledger.pending_failures()
        for row in rows[: max(1, int(limit))]:
            if not row.resource_id:
                # 整类拉取失败（没有具体资源 id）：这一类重拉时自然会被带上
                self.ledger.mark_replayed(row.resource_key)
                continue
            try:
                resource = self._refetch(row.resource_type, row.resource_id)
            except IngestError as exc:
                outcome = ResourceOutcome(
                    resource_key=row.resource_key,
                    resource_type=row.resource_type,
                    resource_id=row.resource_id,
                    bag_no=row.bag_no,
                    status=STATUS_FAILED,
                    code=exc.code,
                    message=exc.message,
                    anchor=row.anchor,
                    replayable=True,
                    attempts=(row.attempts or 0) + 1,
                )
                result.failed.append(outcome)
                result.outcomes.append(outcome)
                self._record_failure(outcome)
                continue
            outcome = self._process(row.resource_type, resource)
            result.outcomes.append(outcome)
            if outcome.status == STATUS_FAILED:
                result.failed.append(outcome)
                continue
            self.ledger.clear_failure(row.resource_key)
            self._count(result, outcome)
        result.fetched = len(result.outcomes)
        return result

    @staticmethod
    def _count(result: PullResult, outcome: ResourceOutcome) -> None:
        """把一条资源的结论记进运行摘要。

        ``ingested`` 的口径是「**登记进幂等台账**」——归袋还在等的（申请单
        先到）与归不上袋次的（挂起等人裁定）都算登记过，只是各带一个自己的
        计数。
        """
        if outcome.status == STATUS_DUPLICATE:
            result.duplicates += 1
            return
        if outcome.status == STATUS_RESOURCE_MISSING:
            result.missing += 1
            return
        result.ingested += 1
        if outcome.status == STATUS_DUPLICATE_DISPENSE:
            result.duplicate_dispenses += 1
        elif outcome.status == STATUS_UNBAGGED:
            result.unbagged += 1
        elif outcome.status == STATUS_PENDING_BINDING:
            result.pending_bindings += 1

    # -- 单条资源 ---------------------------------------------------------

    def _process(
        self, resource_type: str, resource: Mapping[str, Any]
    ) -> ResourceOutcome:
        """处理一条资源：幂等 → 回执语义 → 归袋 → 落库。"""
        rid = str(resource.get("id") or "")
        key = resource_key(resource) or f"{resource_type}/{rid}"
        last_updated = _last_updated(resource)
        anchor = f"FHIR {resource_type}/{rid}"

        # ① 幂等：同一资源 id 重复拉取 → 不产生第二条链上节点
        seen = self.ledger.seen(key)
        if seen is not None:
            count = self.ledger.bump_ingest_count(key)
            event = ingest_duplicate_resource_event(
                seen.bag_no,
                at=datetime.now(),
                resource_type=resource_type,
                resource_id=rid,
                resource_key=key,
                idempotency_key=seen.idempotency_key or "",
                repeat_count=count,
                anchor=_anchor(resource_type, rid),
                source_hash=hash_payload(resource),
            )
            self._append_event(event)
            return ResourceOutcome(
                resource_key=key,
                resource_type=resource_type,
                resource_id=rid,
                bag_no=seen.bag_no,
                status=STATUS_DUPLICATE,
                anchor=anchor,
                idempotency_key=seen.idempotency_key or "",
                repeat_count=count,  # type: ignore[call-arg]
                last_updated=last_updated,
            )

        # ② 回执语义：逐条复核发血类资源
        #    404 = 资源被撤；409 = 袋已被占用（判重复发血）
        if resource_type in self.revalidate_types and rid:
            response = self.adapter.read_resource(resource_type, rid)
            if response.status_code == 404:
                return self._mark_resource_missing(
                    resource_type, rid, key, resource, anchor
                )
            if response.status_code == 409:
                return self._judge_duplicate_dispense(
                    resource_type, rid, key, resource, anchor, status_code=409
                )
            if response.status_code >= 400:
                return self._fail(
                    resource_type,
                    rid,
                    key,
                    resource,
                    anchor,
                    code="E_FHIR_SERVER_ERROR"
                    if response.status_code >= 500
                    else "E_FHIR_REJECTED",
                    message=f"FHIR 服务器返回 {response.status_code}",
                )

        # ③ 归袋
        bag_no = self._resolve_bag(resource)

        # ④ 规范化 → 落台账 → 重建袋链 → 落库
        fields = self._normalize_resource(resource_type, resource)
        idempotency_key = self._idempotency_key(bag_no, resource_type, rid)

        with self.store.session() as session, session.begin():
            self.ledger.register(
                resource_key=key,
                resource_type=resource_type,
                resource_id=rid,
                bag_no=bag_no,
                idempotency_key=idempotency_key,
                fields=fields,
                last_updated=last_updated,
                session=session,
            )
            for reference in referenced_keys(resource):
                self.ledger.link_reference(
                    resource_key=reference,
                    resource_type=reference.split("/", 1)[0],
                    resource_id=reference.split("/", 1)[-1],
                    bag_no=bag_no,
                    session=session,
                )

            events: list[StreamEvent] = []
            if not bag_no:
                # 还没绑上袋次：申请级资源是**常态**（袋号发血时才编），
                # 血袋资源一到就自动归袋；血袋级资源绑不上才是真异常。
                is_request_level = resource_type in REQUEST_LEVEL_TYPES
                outcome = ResourceOutcome(
                    resource_key=key,
                    resource_type=resource_type,
                    resource_id=rid,
                    bag_no="",
                    status=STATUS_PENDING_BINDING
                    if is_request_level
                    else STATUS_UNBAGGED,
                    code="" if is_request_level else "E_FHIR_UNBAGGED",
                    message="还没绑上袋次，等血袋资源到达后自动归袋"
                    if is_request_level
                    else "这条资源归不到具体袋次，挂起等人裁定",
                    anchor=anchor,
                    idempotency_key=idempotency_key,
                    last_updated=last_updated,
                )
                event = ingest_resource_event(
                    "",
                    at=datetime.now(),
                    resource_type=resource_type,
                    resource_id=rid,
                    resource_key=key,
                    idempotency_key=idempotency_key,
                    last_updated=last_updated,
                    anchor=_anchor(resource_type, rid),
                    source_hash=hash_payload(resource),
                )
                event.detail["code"] = outcome.code
                event.detail["reason"] = outcome.message
                events.append(event)
                if is_request_level:
                    self.store.append_event(events[0], session=session)
                else:
                    chain = _empty_chain("", resource_type)
                    chain.add_issue(
                        ChainIssue(
                            code="E_FHIR_UNBAGGED",
                            field_path=f"{resource_type}/{rid}",
                            message=outcome.message,
                            value=rid,
                            expected="带 bag-no 扩展或可回溯的引用",
                            severity="warn",
                        )
                    )
                    self.store.apply_chain(chain, events, session=session)
                return outcome

            chain, conflicts = self._rebuild_chain(bag_no, session=session)
            events.append(
                ingest_resource_event(
                    bag_no,
                    at=datetime.now(),
                    resource_type=resource_type,
                    resource_id=rid,
                    resource_key=key,
                    idempotency_key=idempotency_key,
                    last_updated=last_updated,
                    anchor=_anchor(resource_type, rid),
                    source_hash=hash_payload(resource),
                )
            )
            status = STATUS_INGESTED
            code = ""
            message = ""
            for conflict in conflicts:
                chain.add_issue(
                    ChainIssue(
                        code=conflict["code"],
                        field_path=conflict["field_path"],
                        message=conflict["message"],
                        value=conflict["event_no"],
                        expected="同一袋号只登记一条发血事件",
                        severity="error",
                    )
                )
                events.append(
                    ingest_duplicate_dispense_event(
                        bag_no,
                        at=datetime.now(),
                        event_no=conflict["event_no"],
                        idempotency_key=conflict["idempotency_key"],
                        existing_event_nos=conflict["existing_event_nos"],
                        reason=conflict["message"],
                        anchor=_anchor(resource_type, rid),
                        source_hash=hash_payload(resource),
                    )
                )
                status = STATUS_DUPLICATE_DISPENSE
                code = conflict["code"]
                message = conflict["message"]
            self.store.apply_chain(chain, events, session=session)

        return ResourceOutcome(
            resource_key=key,
            resource_type=resource_type,
            resource_id=rid,
            bag_no=bag_no,
            status=status,
            code=code,
            message=message,
            anchor=anchor,
            idempotency_key=idempotency_key,
            last_updated=last_updated,
        )

    # -- 三条特殊结论 -----------------------------------------------------

    def _mark_resource_missing(
        self,
        resource_type: str,
        rid: str,
        key: str,
        resource: Mapping[str, Any],
        anchor: str,
    ) -> ResourceOutcome:
        """404：资源已被撤回 → 链上标「资源缺失」，不静默丢弃。"""
        bag_no = self._resolve_bag(resource)
        event = ingest_resource_missing_event(
            bag_no,
            at=datetime.now(),
            resource_type=resource_type,
            resource_id=rid,
            resource_key=key,
            status_code=404,
            anchor=_anchor(resource_type, rid),
            source_hash=hash_payload(resource),
        )
        if bag_no:
            with self.store.session() as session, session.begin():
                chain, _ = self._rebuild_chain(bag_no, session=session)
                chain.add_issue(
                    ChainIssue(
                        code="E_FHIR_NOT_FOUND",
                        field_path=f"{resource_type}/{rid}",
                        message=(
                            f"这条 {resource_type} 已被撤回（404），"
                            "链上标「资源缺失」，请核对是否为误撤"
                        ),
                        value=rid,
                        expected="资源可读，或由院方撤回并留痕",
                        severity="warn",
                    )
                )
                self.store.apply_chain(chain, [event], session=session)
        else:
            self._append_event(event)
        return ResourceOutcome(
            resource_key=key,
            resource_type=resource_type,
            resource_id=rid,
            bag_no=bag_no,
            status=STATUS_RESOURCE_MISSING,
            code="E_FHIR_NOT_FOUND",
            message="资源已被撤回（404），链上标「资源缺失」",
            anchor=anchor,
        )

    def _judge_duplicate_dispense(
        self,
        resource_type: str,
        rid: str,
        key: str,
        resource: Mapping[str, Any],
        anchor: str,
        *,
        status_code: int = 409,
    ) -> ResourceOutcome:
        """409「袋已被占用」→ 判为**重复发血**并留痕，不当作普通错误吞掉。

        是不是真的一袋两发由输血科人工裁定；本产品只负责**把这条事实记下来**，
        并把链标出来——吞掉它，重复发血就永远查不出来。
        """
        bag_no = self._resolve_bag(resource)
        idempotency_key = self._idempotency_key(bag_no, resource_type, rid)
        existing = self._existing_dispense_event_nos(bag_no)
        message = (
            f"服务器回 {status_code}「袋已被占用」，判为重复发血并留痕，"
            "转输血科人工核对这袋血到底发给了谁"
        )
        event = ingest_duplicate_dispense_event(
            bag_no,
            at=datetime.now(),
            event_no=rid,
            idempotency_key=idempotency_key,
            existing_event_nos=existing,
            status_code=status_code,
            reason=message,
            anchor=_anchor(resource_type, rid),
            source_hash=hash_payload(resource),
        )
        if bag_no:
            with self.store.session() as session, session.begin():
                chain, _ = self._rebuild_chain(bag_no, session=session)
                chain.add_issue(
                    ChainIssue(
                        code="E_DUPLICATE_DISPENSE",
                        field_path=idempotency_key,
                        message=message,
                        value=rid,
                        expected="同一袋号只登记一条发血事件",
                        severity="error",
                    )
                )
                self.store.apply_chain(chain, [event], session=session)
        else:
            self._append_event(event)
        return ResourceOutcome(
            resource_key=key,
            resource_type=resource_type,
            resource_id=rid,
            bag_no=bag_no,
            status=STATUS_DUPLICATE_DISPENSE,
            code="E_DUPLICATE_DISPENSE",
            message=message,
            anchor=anchor,
            idempotency_key=idempotency_key,
        )

    def _fail(
        self,
        resource_type: str,
        rid: str,
        key: str,
        resource: Mapping[str, Any],
        anchor: str,
        *,
        code: str,
        message: str,
    ) -> ResourceOutcome:
        """这条没拉下来：落失败清单待重放（同批已成功的**不整批回滚**）。"""
        outcome = ResourceOutcome(
            resource_key=key,
            resource_type=resource_type,
            resource_id=rid,
            bag_no=self._resolve_bag(resource),
            status=STATUS_FAILED,
            code=code,
            message=message,
            anchor=anchor,
            replayable=True,
        )
        self._record_failure(outcome)
        self._append_event(
            ingest_pull_failed_event(
                outcome.bag_no,
                at=datetime.now(),
                resource_type=resource_type,
                resource_id=rid,
                resource_key=key,
                code=code,
                message=message,
                anchor=_anchor(resource_type, rid),
            )
        )
        return outcome

    # -- 内部 -------------------------------------------------------------

    def _query(self, cursor: str) -> dict[str, str]:
        """这一轮带什么查询参数去拉。

        边界用 ``ge``（大于等于）而不是 ``gt``：同一时间戳上的资源会被重取
        一次，幂等台账挡住重复——**宁可多取一次，也不漏掉一条**。
        """
        query = {"_count": str(self.page_size)}
        if cursor:
            query["_lastUpdated"] = f"ge{cursor}"
        return query

    def _normalize_resource(
        self, resource_type: str, resource: Mapping[str, Any]
    ) -> dict[str, Any]:
        """资源 → 规范字段（折时间、算脱敏标识，患者原值不留存）。

        **患者标识只透传**：扩展里的 ``admission-no`` / ``patient-name`` 折出来
        就是住院号与姓名——登记进脱敏器之后**立刻丢掉**，台账里只留算好的
        ``patient_ref``。
        """
        normalizer = normalizer_for(resource_type)
        fields = dict(normalizer(resource)) if normalizer else {}
        for key in list(fields):
            if key in TRANSIENT_FIELDS:
                register_transient(key, fields.pop(key))
        for key, value in list(fields.items()):
            if key.endswith("_at") and isinstance(value, str):
                fields[key] = canonical_timestamp(value)
        if resource_type == "ServiceRequest":
            admission_no = subject_admission_no(resource)
            if admission_no:
                register_transient("_admission_no", admission_no)
                fields["patient_ref"] = patient_ref_for(admission_no)
            display = _subject_display(resource)
            if display:
                register_transient("_patient_name", display)
        return fields

    def _resolve_bag(self, resource: Mapping[str, Any]) -> str:
        """归袋：自己认得 → 顺引用回上游资源（台账里查它归哪一袋）。"""
        own = own_bag_no(resource)
        if own:
            return own
        for reference in referenced_keys(resource):
            bag_no = self.ledger.bag_of(reference)
            if bag_no:
                return bag_no
        return ""

    def _idempotency_key(self, bag_no: str, resource_type: str, rid: str) -> str:
        """幂等键：发血类**复用 M4 的键**，其余用同一族格式。"""
        if resource_type == "BiologicallyDerivedProductDispense":
            return self.machine.dispense_idempotency_key(
                BagChain(bag_no=bag_no), rid
            )
        return f"{bag_no}:fhir:{resource_type}:{rid}"

    def _existing_dispense_event_nos(self, bag_no: str) -> list[str]:
        """这一袋已经登记过的发血事件号。"""
        if not bag_no:
            return []
        rows = self.ledger.resources_for_bag(bag_no)
        return [
            row.resource_id
            for row in rows
            if row.resource_type == "BiologicallyDerivedProductDispense"
        ]

    def _rebuild_chain(
        self, bag_no: str, *, session: Session | None = None
    ) -> tuple[BagChain, list[dict[str, Any]]]:
        """按台账重建这一袋的链，并把发血事件**用 M4 的尺子**登记一遍。

        第二条发血事件会被 M4 的唯一键拒绝（``E_DUPLICATE_DISPENSE``），
        冲突以 :class:`dict` 列表返回，由调用方落成链上问题与事件。
        """
        rows = self.ledger.resources_for_bag(bag_no, session=session)
        by_type: dict[str, list[dict[str, Any]]] = {}
        observations: list[dict[str, Any]] = []
        dispense_rows: list[Any] = []
        for row in rows:
            try:
                fields = json.loads(row.fields_json or "{}")
            except json.JSONDecodeError:  # pragma: no cover - 台账内容损坏时的兜底
                fields = {}
            if not isinstance(fields, dict):
                fields = {}
            by_type.setdefault(row.resource_type, []).append(fields)
            if row.resource_type == "Observation":
                observations.append(fields)
            if row.resource_type == "BiologicallyDerivedProductDispense":
                dispense_rows.append(row)

        parts: list[Mapping[str, Any]] = []
        for resource_type in MERGE_ORDER:
            for fields in by_type.get(resource_type, []):
                parts.append(fields)
        flat = merge_flat(*parts)
        chain = normalize_chain(flat, source_kind="fhir", observations=observations)
        chain.bag_no = bag_no
        chain.fields["bag_no"] = bag_no
        chain.covered_fields = covered_fields_for(by_type)

        conflicts: list[dict[str, Any]] = []
        for row in dispense_rows:
            issued_at = None
            issued_by = ""
            for candidate in by_type.get("BiologicallyDerivedProductDispense", []):
                raw_at = candidate.get("issued_at")
                if raw_at:
                    issued_at = parse_iso_datetime(str(raw_at))
                    issued_by = str(candidate.get("issued_by") or "")
                    break
            try:
                self.machine.record_dispense(
                    chain,
                    event_no=row.resource_id,
                    issued_at=issued_at,
                    issued_by=issued_by,
                    source_anchor=f"FHIR {row.resource_type}/{row.resource_id}",
                )
            except ChainTransitionError as exc:
                conflicts.append(
                    {
                        "code": exc.code,
                        "message": exc.render(),
                        "event_no": row.resource_id,
                        "idempotency_key": exc.field_path,
                        "existing_event_nos": self._existing_dispense_event_nos(bag_no),
                        "field_path": exc.field_path,
                    }
                )
        return chain, conflicts

    def _refetch(self, resource_type: str, resource_id: str) -> dict[str, Any]:
        """重放时把那条资源重新取回来。"""
        response = self.adapter.read_resource(resource_type, resource_id)
        if response.status_code != 200:
            raise IngestError(
                f"FHIR 服务器返回 {response.status_code}",
                code="E_FHIR_SERVER_ERROR"
                if response.status_code >= 500
                else "E_FHIR_NOT_FOUND"
                if response.status_code == 404
                else "E_FHIR_REJECTED",
                field_path="http.status",
                value=response.status_code,
                expected="2xx",
                target_type=resource_type,
                source=f"FHIR {resource_type}/{resource_id}",
            )
        payload = response.payload
        if not isinstance(payload, Mapping):
            raise IngestError(
                "FHIR 返回的不是资源 JSON",
                code="E_FHIR_MALFORMED",
                field_path="http.body",
                value=str(payload)[:200],
                expected="FHIR 资源 JSON",
                target_type=resource_type,
                source=f"FHIR {resource_type}/{resource_id}",
            )
        resource = dict(payload)
        resource.setdefault("resourceType", resource_type)
        resource.setdefault("id", resource_id)
        return resource

    def _record_failure(self, outcome: ResourceOutcome) -> None:
        self.ledger.record_failure(outcome)

    def _append_event(self, event: StreamEvent) -> None:
        self.store.append_event(event)


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------


def _empty_chain(bag_no: str, source_kind: str = "fhir") -> BagChain:
    """空链（资源归不到袋次时也要留一条链，链上带着那条问题）。"""
    chain = BagChain(bag_no=bag_no, source_kind=source_kind)
    chain.fields["bag_no"] = bag_no
    return chain


def _last_updated(resource: Mapping[str, Any]) -> str:
    meta = resource.get("meta")
    if isinstance(meta, Mapping):
        return str(meta.get("lastUpdated") or "")
    return ""


def _subject_display(resource: Mapping[str, Any]) -> str:
    """申请单上的患者显示名——**只登记进脱敏器**，不落库。"""
    subject = resource.get("subject")
    if isinstance(subject, Mapping):
        return str(subject.get("display") or "")
    return ""


def _anchor(resource_type: str, resource_id: str) -> SourceAnchor:
    """原文锚点：只存坐标（FHIR 资源 id + 字段路径），不存原始值。"""
    return SourceAnchor(
        source_kind="fhir",
        resource_id=resource_id,
        field_path=resource_type,
    )
