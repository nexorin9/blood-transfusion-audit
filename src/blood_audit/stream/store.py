"""事件与袋链状态的落库：同事务写入、按全局序号顺序读回。

受理台是**常驻**的——进程重启之后，链还在哪一环、事件排到第几条，都必须
还在。因此状态不留在内存里，落库。

两条硬约束：

* **同事务**：链状态与它产生的事件在一个事务里落库。要么都成，要么都不成
  ——不留「链推进了但事件丢了」的半条状态（事件链是审计凭据，缺一段就
  对不上账）。
* **按序号顺序读回**：事件带**全局**单调序号，补发接口
  ``/events?after=<seq>`` 按它取，**不重不漏**。

落库位置默认 ``data/blood_audit.db``（SQLite；生产换 PostgreSQL，只改连接串）。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from sqlalchemy import (
    Boolean,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    create_engine,
    event as sa_event,
    func,
    insert as sql_insert,
)
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from ..drill_scope import DRILL_BAG_PREFIX, DRILL_SOURCE_KIND, is_drill_record
from ..models import BagChain, StageState
from .events import SourceAnchor, StreamEvent

__all__ = [
    "AdmissionRejectionRow",
    "ChainSnapshot",
    "IdempotencyKeyRow",
    "PendingWritebackRow",
    "SESSION_WRITTEN_KEY",
    "StreamStore",
    "create_schema",
    "default_db_url",
    "ensure_sqlite_dir",
    "upsert_chain_state",
]

#: 默认落库位置（相对项目根）。data/ 已在 .gitignore 里。
DEFAULT_DB_URL = "sqlite:///data/blood_audit.db"


def default_db_url() -> str:
    """默认连接串。生产由 ``BLOOD_AUDIT_DB_URL`` 覆盖。"""
    return DEFAULT_DB_URL


class _Base(DeclarativeBase):
    pass


class ChainStateRow(_Base):
    """袋链状态表（一袋一行）。"""

    __tablename__ = "chain_state"

    bag_no: Mapped[str] = mapped_column(String(64), primary_key=True)
    request_no: Mapped[str] = mapped_column(String(64), default="")
    requesting_dept: Mapped[str] = mapped_column(String(64), default="")
    priority: Mapped[str] = mapped_column(String(32), default="常规")
    emergency: Mapped[bool] = mapped_column(Boolean, default=False)
    stage: Mapped[str] = mapped_column(String(64), default="")
    stage_seq: Mapped[int] = mapped_column(Integer, default=0)
    state: Mapped[str] = mapped_column(String(32), default="")
    patient_ref: Mapped[str] = mapped_column(String(64), default="")
    config_version: Mapped[str] = mapped_column(String(64), default="")
    responsible_staff: Mapped[str] = mapped_column(String(64), default="")
    responsible_dept: Mapped[str] = mapped_column(String(64), default="")
    due_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    source_kind: Mapped[str] = mapped_column(String(32), default="")
    degraded: Mapped[bool] = mapped_column(Boolean, default=False)
    payload: Mapped[str] = mapped_column(Text, default="{}")


class StreamEventRow(_Base):
    """事件表（一事件一行，序号全局单调）。"""

    __tablename__ = "stream_event"

    seq: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    kind: Mapped[str] = mapped_column(String(48), index=True)
    bag_no: Mapped[str] = mapped_column(String(64), index=True)
    group_key: Mapped[str] = mapped_column(String(64), default="")
    at: Mapped[datetime] = mapped_column(DateTime, index=True)
    subject: Mapped[str] = mapped_column(String(64), default="")
    subject_dept: Mapped[str] = mapped_column(String(64), default="")
    source_hash: Mapped[str] = mapped_column(String(64), default="")
    anchor: Mapped[str] = mapped_column(Text, default="")
    detail: Mapped[str] = mapped_column(Text, default="{}")


class IdempotencyKeyRow(_Base):
    """幂等键登记表：**键上落唯一索引**，同一键只能登记一次。

    这张表是**跨进程**的那道闸：链上的台账跟着链走，进程内重复回传由台账
    拦；两个进程（受理台 + 投递目录监听）同时登记同一把键时，数据库的
    唯一索引会挡下第二条——谁先登记谁算数，另一条只能算重复。
    """

    __tablename__ = "idempotency_key"
    __table_args__ = (Index("ux_idempotency_key", "key", unique=True),)

    key: Mapped[str] = mapped_column(String(128), primary_key=True)
    bag_no: Mapped[str] = mapped_column(String(64), index=True, default="")
    kind: Mapped[str] = mapped_column(String(16), default="")
    seq: Mapped[int] = mapped_column(Integer, default=0)
    event_no: Mapped[str] = mapped_column(String(64), default="")
    content_hash: Mapped[str] = mapped_column(String(64), default="")
    node_id: Mapped[str] = mapped_column(String(64), default="")
    first_seen_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    repeat_count: Mapped[int] = mapped_column(Integer, default=0)
    status: Mapped[str] = mapped_column(String(16), default="registered")
    detail: Mapped[str] = mapped_column(Text, default="{}")


class PendingWritebackRow(_Base):
    """写回待办队列表（一笔欠账一行）。

    **回写失败不能丢**：受理台是常驻服务，重启一次就丢掉待办，等于把
    「写回失败」变成了「静默丢失」——病案里永远缺这条临床用血记录，而受
    理台上看不出它缺。因此队列落库。

    键：袋号 + 写回类型（唯一索引）——同一袋同一类型只欠一笔，重试是这一
    笔的重试，不是新的一笔。
    """

    __tablename__ = "pending_writeback"
    __table_args__ = (
        Index("ux_pending_writeback_key", "bag_no", "writeback_type", unique=True),
    )

    bag_no: Mapped[str] = mapped_column(String(64), primary_key=True)
    writeback_type: Mapped[str] = mapped_column(String(32), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), default="")
    request_body_hash: Mapped[str] = mapped_column(String(96), default="")
    #: 要重发的那一份报文（JSON）。留着它，重试才是「同一份报文再发一次」。
    payload: Mapped[str] = mapped_column(Text, default="{}")
    status: Mapped[str] = mapped_column(String(16), default="pending")
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    first_failed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    last_failed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    stage: Mapped[str] = mapped_column(String(64), default="")
    dept: Mapped[str] = mapped_column(String(64), default="")
    last_error: Mapped[str] = mapped_column(String(64), default="")
    last_reason: Mapped[str] = mapped_column(Text, default="")
    last_disposition: Mapped[str] = mapped_column(Text, default="")
    last_status_code: Mapped[int] = mapped_column(Integer, default=0)
    manual_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    written_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class AdmissionRejectionRow(_Base):
    """拒绝台账（一次拒收一行，**只增不改**）。

    拒收发生在受理台之外：临床在科室打电话、床旁在护士站回传。事后总有人
    问「这条为什么没进来」——这本账就是答案：**依据**（按哪一版口径、上限
    多少）、**当时的在途数**、**被拒的袋号**，三样齐全。

    键：拒收编号（唯一索引）——同一笔拒收重复写入会被数据库挡下，而不是
    变成两条一模一样的记录。
    """

    __tablename__ = "admission_rejection"
    __table_args__ = (
        Index("ux_admission_rejection_no", "rejection_no", unique=True),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    rejection_no: Mapped[str] = mapped_column(String(64), index=True)
    at: Mapped[datetime] = mapped_column(DateTime, index=True)
    code: Mapped[str] = mapped_column(String(48), default="")
    reason: Mapped[str] = mapped_column(Text, default="")
    basis: Mapped[str] = mapped_column(Text, default="")
    bag_no: Mapped[str] = mapped_column(String(64), index=True, default="")
    request_no: Mapped[str] = mapped_column(String(64), default="")
    requesting_dept: Mapped[str] = mapped_column(String(64), default="")
    priority: Mapped[str] = mapped_column(String(32), default="常规")
    emergency: Mapped[bool] = mapped_column(Boolean, default=False)
    in_flight: Mapped[int] = mapped_column(Integer, default=0)
    emergency_in_flight: Mapped[int] = mapped_column(Integer, default=0)
    limit: Mapped[int] = mapped_column(Integer, default=0)
    capacity: Mapped[int] = mapped_column(Integer, default=0)
    policy_version: Mapped[str] = mapped_column(String(64), default="")


@dataclass(frozen=True)
class ChainSnapshot:
    """一条袋链的落库视图。"""

    bag_no: str
    request_no: str
    requesting_dept: str
    priority: str
    emergency: bool
    stage: str
    stage_seq: int
    state: str
    patient_ref: str
    config_version: str
    responsible_staff: str
    responsible_dept: str
    due_at: datetime | None
    started_at: datetime | None
    updated_at: datetime | None
    source_kind: str
    degraded: bool
    payload: dict[str, Any] = field(default_factory=dict)

    @property
    def responsible(self) -> str:
        if self.responsible_dept and self.responsible_staff:
            return f"{self.responsible_dept}·{self.responsible_staff}"
        return self.responsible_dept or self.responsible_staff

    @property
    def is_terminal(self) -> bool:
        return self.state in (StageState.CLOSED.value, StageState.VOIDED.value)

    @property
    def fallback(self) -> dict[str, Any]:
        """兜底路由状态（没人可派时这一环找过谁、等了多久）。

        存在袋链的持久化载荷里（``fields.fallback``），由兜底路由写。**没有
        走过兜底就是空字典**——总览据此决定要不要显示「已尝试 N 跳」。
        """
        fields = self.payload.get("fields")
        if not isinstance(fields, dict):
            return {}
        state = fields.get("fallback")
        return dict(state) if isinstance(state, dict) else {}

    @property
    def arbitration(self) -> dict[str, Any]:
        """跨段口径待裁定状态（血库与床旁两套记录对不上，等人裁定）。

        存在袋链的持久化载荷里（``fields.arbitration``），由裁定接线层写。
        **没有待裁定的冲突就是空字典**——总览据此决定要不要标黄。
        """
        fields = self.payload.get("fields")
        if not isinstance(fields, dict):
            return {}
        state = fields.get("arbitration")
        return dict(state) if isinstance(state, dict) else {}

    @property
    def sentinel(self) -> dict[str, Any]:
        """哨兵状态（这条链正被哪条不可达的通道卡着）。

        存在袋链的持久化载荷里（``fields.sentinel``），由哨兵接线层写。
        **没有触发过哨兵就是空字典**——总览据此决定要不要标红，详情抽屉据此
        给出「最后成功时间」与「已连续失败 N 次」。
        """
        fields = self.payload.get("fields")
        if not isinstance(fields, dict):
            return {}
        state = fields.get("sentinel")
        return dict(state) if isinstance(state, dict) else {}

    def remaining_seconds(self, now: datetime) -> int:
        if self.due_at is None:
            return 0
        return int((self.due_at - now).total_seconds())

    @property
    def requested_at(self) -> datetime | None:
        """申请时间。

        落在链的载荷里（``fields.request_at``），不是一个独立列——申请时间随
        受理形态一起进来（床旁表可能没有这一栏，FHIR 一定有）。总览表要能
        「按申请时间排序」，就得把它从载荷里取出来摆平。
        """
        fields = self.payload.get("fields")
        if isinstance(fields, dict):
            raw = fields.get("request_at")
            if raw:
                return _parse_dt(raw)
        view = self.payload.get("stages_view")
        if isinstance(view, dict):
            request = view.get("request")
            if isinstance(request, dict):
                return _parse_dt(request.get("requested_at"))
        return None

    def to_dict(self, now: datetime | None = None) -> dict[str, Any]:
        moment = now or datetime.now()
        return {
            "bag_no": self.bag_no,
            "request_no": self.request_no,
            "requesting_dept": self.requesting_dept,
            "priority": self.priority,
            "emergency": self.emergency,
            "stage": self.stage,
            "stage_seq": self.stage_seq,
            "state": self.state,
            "patient_ref": self.patient_ref,
            "config_version": self.config_version,
            "responsible": self.responsible,
            "responsible_staff": self.responsible_staff,
            "responsible_dept": self.responsible_dept,
            "due_at": self.due_at.isoformat(sep=" ") if self.due_at else None,
            "started_at": self.started_at.isoformat(sep=" ")
            if self.started_at
            else None,
            "updated_at": self.updated_at.isoformat(sep=" ")
            if self.updated_at
            else None,
            "requested_at": self.requested_at.isoformat(sep=" ")
            if self.requested_at
            else None,
            "remaining_seconds": self.remaining_seconds(moment),
            "source_kind": self.source_kind,
            "degraded": self.degraded,
            "fallback": self.fallback,
            "arbitration": self.arbitration,
            "sentinel": self.sentinel,
        }


def ensure_sqlite_dir(url: str) -> None:
    """SQLite 文件所在目录不存在就建一个（data/ 首次启动时常常还没有）。"""
    prefix = "sqlite:///"
    if not url.startswith(prefix):
        return
    raw = url[len(prefix) :]
    if not raw or raw == ":memory:":
        return
    Path(raw).expanduser().parent.mkdir(parents=True, exist_ok=True)


def create_schema(engine) -> None:
    """建运行态表（袋链状态 + 事件流）。

    单独抽出来是因为**审计事件链**（:mod:`blood_audit.audit.chain_store`）与运行态
    事件流共用同一个库：两张表要在同一个连接池、同一个事务边界里写。

    多进程部署时几个进程会同时建表——``checkfirst`` 只是「先看一眼」，两个
    进程仍可能同时判定「不存在」然后同时建。撞上「已存在」当成功处理（表
    确实在），不因此把服务起不来。
    """
    try:
        _Base.metadata.create_all(engine)
    except OperationalError as exc:  # pragma: no cover - 并发建表
        message = str(exc).lower()
        if "already exists" not in message and "duplicate" not in message:
            raise


def _parse_dt(value: Any) -> datetime | None:
    """把 ISO 时间串还原成 datetime；认不出就给 None（不猜时间）。"""
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return datetime.fromisoformat(value.strip())
        except ValueError:
            return None
    return None


#: 会话级台账：记下这个事务里**已经写过状态行**的袋号。
#:
#: 链状态在一次写入里往往被写两遍——运行态事件流写一遍（``apply_chain``），
#: 审计事件链再写一遍（``apply_transition``）。写两遍不算错，但载荷要算两遍
#: （整条链展开 + 脱敏走一遍），压测（Task 42）量出来这是第二大开销。记下
#: 「这条袋的状态这个事务里已经写过」，第二遍就不必再算一次载荷。
SESSION_WRITTEN_KEY = "blood_audit.chain_state_written"


def upsert_chain_state(
    session: Session, chain: BagChain, *, at: datetime | None = None
) -> ChainStateRow:
    """把一条袋链的当前状态写进 ``chain_state``（**投影**，不是历史）。

    状态表是「现在在哪一环」的**投影**；**历史在事件链里**。因此这里允许覆盖
    状态行——覆盖的是投影，不是凭据。审计链（:mod:`blood_audit.audit.chain_store`）
    的记录才是不可改写的那一份。

    写完在会话里留个记号（:data:`SESSION_WRITTEN_KEY`）：同一事务里再有人要
    写同一条袋的状态，可以直接跳过载荷重算。
    """
    moment = at or datetime.now()
    payload = chain.to_dict()
    node = chain.stages[-1] if chain.stages else None
    responsible = node.responsible if node else None
    row = session.get(ChainStateRow, chain.bag_no)
    if row is None:
        row = ChainStateRow(bag_no=chain.bag_no)
        session.add(row)
    row.request_no = chain.request.request_no
    row.requesting_dept = chain.request.requesting_dept
    row.priority = chain.request.priority
    row.emergency = chain.request.emergency
    row.stage = chain.stage
    row.stage_seq = node.seq if node else 0
    row.state = chain.state.value
    row.patient_ref = chain.patient_ref or ""
    row.config_version = str(chain.fields.get("config_version") or "")
    row.responsible_staff = responsible.staff_id if responsible else ""
    row.responsible_dept = responsible.dept if responsible else ""
    row.due_at = node.due_at if node else None
    row.started_at = node.started_at if node else None
    row.updated_at = moment
    row.source_kind = chain.source_kind
    row.degraded = chain.degraded
    row.payload = json.dumps(payload, ensure_ascii=False, default=str)
    written = session.info.setdefault(SESSION_WRITTEN_KEY, set())
    written.add(chain.bag_no)
    return row


class StreamStore:
    """事件与袋链状态的落库口。

    只暴露**追加**与**读回**：没有 update、也没有 delete——事件链是审计凭据，
    历史不可改写。
    """

    def __init__(self, url: str | None = None) -> None:
        self._url = url or default_db_url()
        ensure_sqlite_dir(self._url)
        connect_args = {}
        if self._url.startswith("sqlite"):
            connect_args["check_same_thread"] = False
        self._engine = create_engine(self._url, future=True, connect_args=connect_args)

        @sa_event.listens_for(self._engine, "connect")
        def _tune_sqlite(dbapi_connection, _record):  # pragma: no cover - 连接钩子
            if not self._url.startswith("sqlite"):
                return
            cursor = dbapi_connection.cursor()
            try:
                cursor.execute("PRAGMA foreign_keys=ON")
                # 写并发三件套（压测 Task 42 量出来的）：
                #   WAL —— 写不挡读。默认的 delete 日志模式下，一次写事务
                #   会把整库锁住，受理台开着的时候读接口只能干等；
                #   busy_timeout —— 撞上别的写事务时排队等，而不是立刻
                #   抛 "database is locked"；
                #   synchronous=NORMAL —— WAL 下断电也不会丢已提交的
                #   事务（只可能丢最后一次 checkpoint），换来的是提交
                #   不用每次 fsync 两次。
                # 内存库（sqlite://）不支持 WAL，PRAGMA 会自己退回去。
                cursor.execute("PRAGMA journal_mode=WAL")
                cursor.execute("PRAGMA synchronous=NORMAL")
                cursor.execute("PRAGMA busy_timeout=30000")
            except Exception:  # noqa: BLE001 - PRAGMA 不支持时按默认模式跑
                pass
            finally:
                cursor.close()

        create_schema(self._engine)
        self._sessionmaker = sessionmaker(
            bind=self._engine, expire_on_commit=False, future=True
        )

    # -- 基本件 -----------------------------------------------------------

    @property
    def url(self) -> str:
        return self._url

    @property
    def engine(self):
        """底层引擎。审计事件链与运行态事件流共用它——共用连接池，才能共用事务。"""
        return self._engine

    def session(self) -> Session:
        return self._sessionmaker()

    def close(self) -> None:
        self._engine.dispose()

    # -- 事件 -------------------------------------------------------------

    def append_event(self, event: StreamEvent, *, session: Session | None = None) -> StreamEvent:
        """追加一条事件并回填全局序号。"""
        if session is not None:
            return self._append_events(session, [event])[0]
        with self.session() as own, own.begin():
            return self._append_events(own, [event])[0]

    def append_events(
        self, events: Iterable[StreamEvent], *, session: Session | None = None
    ) -> list[StreamEvent]:
        """批量追加（同一事务）。

        传入 ``session`` 时**借用调用方的事务**——审计事件链与运行态事件流要能
        在同一事务里落库，不留「链推进了但事件丢了」的半条状态。
        """
        batch = list(events)
        if session is not None:
            return self._append_events(session, batch)
        with self.session() as own, own.begin():
            return self._append_events(own, batch)

    def _append_events(
        self, session: Session, events: Iterable[StreamEvent]
    ) -> list[StreamEvent]:
        rows = []
        for event in events:
            row = self._to_event_row(event)
            session.add(row)
            rows.append(row)
        session.flush()
        return [self._from_event_row(row) for row in rows]

    def events_after(self, after: int = 0, limit: int = 200) -> list[StreamEvent]:
        """取序号大于 ``after`` 的事件，**按序号升序**返回。

        序号是自增主键，因此不会重；升序返回，因此不漏。
        """
        with self.session() as session:
            rows = (
                session.query(StreamEventRow)
                .filter(StreamEventRow.seq > after)
                .order_by(StreamEventRow.seq.asc())
                .limit(max(1, int(limit)))
                .all()
            )
            return [self._from_event_row(row) for row in rows]

    def last_seq(self) -> int:
        """当前最大序号（没有事件时为 0）。"""
        with self.session() as session:
            row = (
                session.query(StreamEventRow)
                .order_by(StreamEventRow.seq.desc())
                .first()
            )
            return int(row.seq) if row else 0

    def count_events(self, kind: str | None = None) -> int:
        with self.session() as session:
            query = session.query(StreamEventRow)
            if kind:
                query = query.filter(StreamEventRow.kind == kind)
            return int(query.count())

    # -- 袋链状态 ---------------------------------------------------------

    def save_chain(
        self,
        chain: BagChain,
        *,
        at: datetime | None = None,
        session: Session | None = None,
    ) -> None:
        """把一条袋链的当前状态落库（同事务，只写状态）。"""
        if session is not None:
            upsert_chain_state(session, chain, at=at)
            return
        with self.session() as own, own.begin():
            upsert_chain_state(own, chain, at=at)

    def apply_chain(
        self,
        chain: BagChain,
        events: Sequence[StreamEvent] = (),
        *,
        at: datetime | None = None,
        session: Session | None = None,
    ) -> list[StreamEvent]:
        """**同事务**写入袋链状态与它产生的事件。

        链状态与事件要么一起成功、要么一起回滚——不留「链推进了但事件丢了」
        的半条状态。传入 ``session`` 时借用调用方的事务，与审计事件链同事务落库。
        """
        if session is not None:
            return self._write_chain(session, chain, events, at)
        with self.session() as own, own.begin():
            return self._write_chain(own, chain, events, at)

    def _write_chain(
        self,
        session: Session,
        chain: BagChain,
        events: Sequence[StreamEvent],
        at: datetime | None,
    ) -> list[StreamEvent]:
        upsert_chain_state(session, chain, at=at)
        self._sync_idempotency(session, chain, at=at)
        return self._append_events(session, events)

    def _sync_idempotency(
        self, session: Session, chain: BagChain, *, at: datetime | None = None
    ) -> None:
        """把链上的幂等台账同步进 ``idempotency_key`` 表（同事务）。

        表上**唯一索引**是跨进程的那道闸：受理台与投递目录监听同时登记同一把
        键时，第二个进程登记不上，只能算重复。

        **批量登记**：一把链上通常挂着七八把键（每个环节一把）。逐把「查一次
        再插一次」意味着十几条往返——压测（Task 42）量出来这一段占了整条
        写入路径的一半时间。现在改成「一次查全 + 一次批量插」，撞上跨进程
        抢键时退回逐把登记，撞上的那把算重复（口径不变）。
        """
        moment = at or datetime.now()
        payload = chain.fields.get("idempotency")
        if not isinstance(payload, Mapping):
            return
        records = payload.get("records")
        if not isinstance(records, Mapping):
            return
        wanted: dict[str, Mapping[str, Any]] = {}
        for key, item in records.items():
            if isinstance(item, Mapping):
                wanted[str(key)] = item
        if not wanted:
            return

        known = {
            row.key: row
            for row in session.query(IdempotencyKeyRow)
            .filter(IdempotencyKeyRow.key.in_(list(wanted)))
            .all()
        }
        missing: list[dict[str, Any]] = []
        for key, item in wanted.items():
            first_seen = _parse_dt(item.get("first_seen_at")) or moment
            last_seen = _parse_dt(item.get("last_seen_at")) or moment
            target = int(item.get("repeat_count") or 0)
            row = known.get(key)
            if row is None:
                missing.append(
                    {
                        "key": key,
                        "bag_no": str(item.get("bag_no") or chain.bag_no),
                        "kind": str(item.get("kind") or ""),
                        "seq": int(item.get("seq") or 0),
                        "event_no": str(item.get("event_no") or ""),
                        "content_hash": str(item.get("content_hash") or ""),
                        "node_id": str(item.get("node_id") or ""),
                        "first_seen_at": first_seen,
                        "last_seen_at": last_seen,
                        # 首次登记就把重复次数记到链上ledger说的那一次：
                        # 计数只增不减，不因为换了批量写法就少记一次。
                        "repeat_count": target,
                        "status": "registered",
                        "detail": json.dumps({}, ensure_ascii=False),
                    }
                )
                continue
            # 已存在（别的进程先登记过）→ 计数一律补齐，只增不减
            current = int(row.repeat_count or 0)
            if target > current:
                row.repeat_count = target
                row.last_seen_at = last_seen
        if not missing:
            return
        try:
            with session.begin_nested():
                session.execute(sql_insert(IdempotencyKeyRow), missing)
        except IntegrityError:
            # 别的进程抢先把某把键登记了 → 撞上的那把算重复，不整批失败
            for item in missing:
                self.claim_idempotency_key(
                    key=item["key"],
                    bag_no=item["bag_no"],
                    kind=item["kind"],
                    seq=item["seq"],
                    event_no=item["event_no"],
                    content_hash=item["content_hash"],
                    node_id=item["node_id"],
                    at=item["first_seen_at"],
                    session=session,
                )

    def get_chain(self, bag_no: str) -> ChainSnapshot | None:
        with self.session() as session:
            row = session.get(ChainStateRow, bag_no)
            return self._from_chain_row(row) if row else None

    def load_chains(
        self,
        *,
        include_terminal: bool = False,
        include_drill: bool = False,
    ) -> list[ChainSnapshot]:
        """在途袋次列表（默认只给未闭环的，且**不含演练袋次**）。

        默认按**剩余时限升序**排：最紧急的排最前——审核岗一屏看到的是
        「哪袋快超时了」，不是「哪袋先进来」。

        ``include_drill=False``（默认）把带演练标记的袋次挡在外面：演练
        袋次不是真实用血单，不该出现在审核岗的在途清单里。要看演练现场时
        显式打开这个参数。
        """
        with self.session() as session:
            rows = session.query(ChainStateRow).order_by(ChainStateRow.stage_seq.asc()).all()
            snapshots = [self._from_chain_row(row) for row in rows]
        if not include_terminal:
            snapshots = [item for item in snapshots if not item.is_terminal]
        if not include_drill:
            snapshots = [
                item
                for item in snapshots
                if not is_drill_record(
                    {"bag_no": item.bag_no, "source_kind": item.source_kind}
                )
            ]
        now = datetime.now()
        snapshots.sort(
            key=lambda item: (
                item.remaining_seconds(now),
                item.updated_at or datetime.min,
            )
        )
        return snapshots

    def chain_count(
        self,
        *,
        include_terminal: bool = False,
        include_drill: bool = False,
    ) -> int:
        """在途袋次**条数**（不是清单）。

        这里用 SQL ``COUNT`` 而不是把整张链状态表读回来数——准入闸门每受理
        一条申请就要问一次「现在在途几条」，读回来数等于每收一条单就把全院
        在途袋次反序列化一遍：1000 条在途时，受理接口整体退化成 O(N²)。
        压测（Task 42）量到的受理延迟就是这么堆上来的。

        过滤口径与 :meth:`load_chains` **完全一致**：终态（已闭环 / 已作废）
        默认不算在途，演练袋次默认不算。
        """
        with self.session() as session:
            query = session.query(func.count(ChainStateRow.bag_no))
            if not include_terminal:
                query = query.filter(
                    ChainStateRow.state.notin_(
                        [StageState.CLOSED.value, StageState.VOIDED.value]
                    )
                )
            if not include_drill:
                query = query.filter(
                    ChainStateRow.source_kind != DRILL_SOURCE_KIND,
                    ~ChainStateRow.bag_no.like(f"{DRILL_BAG_PREFIX}%"),
                )
            return int(query.scalar() or 0)

    # -- 幂等键 -----------------------------------------------------------

    def claim_idempotency_key(
        self,
        *,
        key: str,
        bag_no: str = "",
        kind: str = "",
        seq: int = 0,
        event_no: str = "",
        content_hash: str = "",
        node_id: str = "",
        at: datetime | None = None,
        session: Session | None = None,
    ) -> tuple[bool, dict[str, Any]]:
        """登记一把幂等键，返回 ``(是否首次登记, 那一行)``。

        键上落**唯一索引**：同一把键第二次登记会被数据库挡下
        （``IntegrityError``），不会长出第二条登记行——跨进程抢同一把键时，
        谁先登记谁算数，另一条只能算重复。
        """
        moment = at or datetime.now()

        def _claim(sess: Session) -> tuple[bool, dict[str, Any]]:
            existing = sess.get(IdempotencyKeyRow, key)
            if existing is not None:
                return False, self._from_key_row(existing)
            try:
                with sess.begin_nested():
                    row = IdempotencyKeyRow(
                        key=key,
                        bag_no=bag_no,
                        kind=kind,
                        seq=seq,
                        event_no=event_no,
                        content_hash=content_hash,
                        node_id=node_id,
                        first_seen_at=moment,
                        last_seen_at=moment,
                        repeat_count=0,
                        status="registered",
                        detail=json.dumps({}, ensure_ascii=False),
                    )
                    sess.add(row)
                    sess.flush()
            except IntegrityError:
                existing = sess.get(IdempotencyKeyRow, key)
                if existing is None:  # pragma: no cover - 非唯一键冲突时的兜底
                    raise
                return False, self._from_key_row(existing)
            return True, self._from_key_row(row)

        if session is not None:
            return _claim(session)
        with self.session() as own, own.begin():
            return _claim(own)

    def bump_idempotency_key(
        self,
        key: str,
        *,
        at: datetime | None = None,
        session: Session | None = None,
    ) -> int:
        """重复回传命中同一把键 → 累计重复计数，返回累计次数。

        计数**只增不减**：重复事实不被丢弃，审核岗能看到这条环节被重发过几次。
        """
        moment = at or datetime.now()

        def _bump(sess: Session) -> int:
            row = sess.get(IdempotencyKeyRow, key)
            if row is None:
                return 0
            row.repeat_count = int(row.repeat_count or 0) + 1
            row.last_seen_at = moment
            sess.flush()
            return int(row.repeat_count)

        if session is not None:
            return _bump(session)
        with self.session() as own, own.begin():
            return _bump(own)

    def get_idempotency_key(self, key: str) -> dict[str, Any] | None:
        """取一把幂等键的登记行。"""
        with self.session() as session:
            row = session.get(IdempotencyKeyRow, key)
            return self._from_key_row(row) if row is not None else None

    def idempotency_keys(self, bag_no: str = "") -> list[dict[str, Any]]:
        """幂等键登记列表（按袋号过滤，空串为全部）。"""
        with self.session() as session:
            query = session.query(IdempotencyKeyRow)
            if bag_no:
                query = query.filter(IdempotencyKeyRow.bag_no == bag_no)
            rows = query.order_by(IdempotencyKeyRow.key.asc()).all()
            return [self._from_key_row(row) for row in rows]

    @staticmethod
    def _from_key_row(row: IdempotencyKeyRow) -> dict[str, Any]:
        try:
            detail = json.loads(row.detail or "{}")
        except json.JSONDecodeError:  # pragma: no cover - 落库内容损坏时的兜底
            detail = {}
        return {
            "key": row.key,
            "bag_no": row.bag_no,
            "kind": row.kind,
            "seq": int(row.seq or 0),
            "event_no": row.event_no,
            "content_hash": row.content_hash,
            "node_id": row.node_id,
            "first_seen_at": row.first_seen_at.isoformat(sep=" ")
            if row.first_seen_at
            else "",
            "last_seen_at": row.last_seen_at.isoformat(sep=" ")
            if row.last_seen_at
            else "",
            "repeat_count": int(row.repeat_count or 0),
            "status": row.status,
            "detail": detail if isinstance(detail, dict) else {},
        }

    # -- 写回待办队列 -----------------------------------------------------

    def upsert_pending_writeback(self, item: Mapping[str, Any]) -> None:
        """把一条写回待办写进 ``pending_writeback``（同键覆盖）。

        报文本体（``payload``）一并落库：重试要发的是**同一份报文**，不是
        按现在的链重新拼一份。
        """
        payload = item.get("payload") or {}
        with self.session() as session, session.begin():
            row = session.get(
                PendingWritebackRow,
                (str(item.get("bag_no") or ""), str(item.get("writeback_type") or "")),
            )
            if row is None:
                row = PendingWritebackRow(
                    bag_no=str(item.get("bag_no") or ""),
                    writeback_type=str(item.get("writeback_type") or ""),
                )
                session.add(row)
            row.idempotency_key = str(item.get("idempotency_key") or "")
            row.request_body_hash = str(item.get("request_body_hash") or "")
            row.payload = json.dumps(payload, ensure_ascii=False, default=str)
            row.status = str(item.get("status") or "pending")
            row.retry_count = int(item.get("retry_count") or 0)
            row.first_failed_at = _parse_dt(item.get("first_failed_at"))
            row.last_failed_at = _parse_dt(item.get("last_failed_at"))
            row.next_retry_at = _parse_dt(item.get("next_retry_at"))
            row.stage = str(item.get("stage") or "")
            row.dept = str(item.get("dept") or "")
            row.last_error = str(item.get("last_error") or "")
            row.last_reason = str(item.get("last_reason") or "")
            row.last_disposition = str(item.get("last_disposition") or "")
            row.last_status_code = int(item.get("last_status_code") or 0)
            row.manual_at = _parse_dt(item.get("manual_at"))
            row.written_at = _parse_dt(item.get("written_at"))
            row.updated_at = datetime.now()
            session.flush()

    def list_pending_writeback(self, status: str = "") -> list[dict[str, Any]]:
        """写回待办列表（按登记先后）。``status`` 过滤，空串为全部。"""
        with self.session() as session:
            query = session.query(PendingWritebackRow)
            if status:
                query = query.filter(PendingWritebackRow.status == status)
            rows = query.order_by(PendingWritebackRow.bag_no.asc()).all()
            return [self._from_pending_row(row) for row in rows]

    def delete_pending_writeback(self, bag_no: str, writeback_type: str) -> int:
        """删掉一条待办（人工确认这条已经不需要了）。返回删掉的行数。"""
        with self.session() as session, session.begin():
            row = session.get(PendingWritebackRow, (bag_no, writeback_type))
            if row is None:
                return 0
            session.delete(row)
            session.flush()
            return 1

    def record_admission_rejection(
        self,
        record: Mapping[str, Any],
        *,
        session: Session | None = None,
    ) -> dict[str, Any]:
        """登记一条拒收凭据（**只增不改**）。

        同一个拒收编号重复登记会被唯一索引挡下——重复写入不会变成两条一模一样
        的记录。调用方若要把台账行与事件写在同一事务里，把 ``session`` 传进来。
        """
        payload = dict(record)
        if session is not None:
            self._write_admission_rejection(session, payload)
            return payload
        with self.session() as own_session, own_session.begin():
            self._write_admission_rejection(own_session, payload)
        return payload

    @staticmethod
    def _write_admission_rejection(
        session: Session,
        payload: Mapping[str, Any],
    ) -> None:
        rejection_no = str(payload.get("rejection_no") or "")
        existing = (
            session.query(AdmissionRejectionRow)
            .filter(AdmissionRejectionRow.rejection_no == rejection_no)
            .first()
            if rejection_no
            else None
        )
        if existing is not None:
            # 同一笔拒收不重写：台账只增不改，重复登记直接跳过。
            return
        row = AdmissionRejectionRow(
            rejection_no=rejection_no,
            at=_parse_dt(payload.get("at")) or datetime.now(),
            code=str(payload.get("code") or ""),
            reason=str(payload.get("reason") or ""),
            basis=str(payload.get("basis") or ""),
            bag_no=str(payload.get("bag_no") or ""),
            request_no=str(payload.get("request_no") or ""),
            requesting_dept=str(payload.get("requesting_dept") or ""),
            priority=str(payload.get("priority") or "常规"),
            emergency=bool(payload.get("emergency")),
            in_flight=int(payload.get("in_flight") or 0),
            emergency_in_flight=int(payload.get("emergency_in_flight") or 0),
            limit=int(payload.get("limit") or 0),
            capacity=int(payload.get("capacity") or 0),
            policy_version=str(payload.get("policy_version") or ""),
        )
        session.add(row)
        session.flush()

    def list_admission_rejections(
        self,
        *,
        limit: int = 100,
        emergency_only: bool = False,
        bag_no: str = "",
    ) -> list[dict[str, Any]]:
        """拒绝台账（**最近的在前**）。

        台账行只增不改，因此这里的返回顺序就是发生的先后倒序。
        """
        with self.session() as session:
            query = session.query(AdmissionRejectionRow)
            if emergency_only:
                query = query.filter(AdmissionRejectionRow.emergency.is_(True))
            if bag_no:
                query = query.filter(AdmissionRejectionRow.bag_no == bag_no)
            rows = query.order_by(AdmissionRejectionRow.id.desc()).all()
            items = [self._from_rejection_row(row) for row in rows]
        if limit > 0:
            items = items[:limit]
        return items

    @staticmethod
    def _from_rejection_row(row: AdmissionRejectionRow) -> dict[str, Any]:
        return {
            "rejection_no": row.rejection_no,
            "at": row.at.isoformat(sep=" ") if row.at else "",
            "code": row.code,
            "reason": row.reason,
            "basis": row.basis,
            "bag_no": row.bag_no,
            "request_no": row.request_no,
            "requesting_dept": row.requesting_dept,
            "priority": row.priority,
            "emergency": bool(row.emergency),
            "in_flight": int(row.in_flight or 0),
            "emergency_in_flight": int(row.emergency_in_flight or 0),
            "limit": int(row.limit or 0),
            "capacity": int(row.capacity or 0),
            "policy_version": row.policy_version,
        }

    @staticmethod
    def _from_pending_row(row: PendingWritebackRow) -> dict[str, Any]:
        try:
            payload = json.loads(row.payload or "{}")
        except json.JSONDecodeError:  # pragma: no cover - 落库内容损坏时的兜底
            payload = {}
        return {
            "bag_no": row.bag_no,
            "writeback_type": row.writeback_type,
            "idempotency_key": row.idempotency_key,
            "request_body_hash": row.request_body_hash,
            "payload": payload if isinstance(payload, dict) else {},
            "status": row.status,
            "retry_count": int(row.retry_count or 0),
            "first_failed_at": row.first_failed_at.isoformat(sep=" ")
            if row.first_failed_at
            else "",
            "last_failed_at": row.last_failed_at.isoformat(sep=" ")
            if row.last_failed_at
            else "",
            "next_retry_at": row.next_retry_at.isoformat(sep=" ")
            if row.next_retry_at
            else "",
            "stage": row.stage,
            "dept": row.dept,
            "last_error": row.last_error,
            "last_reason": row.last_reason,
            "last_disposition": row.last_disposition,
            "last_status_code": int(row.last_status_code or 0),
            "manual_at": row.manual_at.isoformat(sep=" ") if row.manual_at else "",
            "written_at": row.written_at.isoformat(sep=" ") if row.written_at else "",
        }

    # -- 行 ↔ 模型的转换 ---------------------------------------------------

    def _upsert_chain(
        self, session: Session, chain: BagChain, *, at: datetime | None = None
    ) -> ChainStateRow:
        """保留的薄封装：真正的写入在模块级 :func:`upsert_chain_state`。"""
        return upsert_chain_state(session, chain, at=at)

    @staticmethod
    def _to_event_row(event: StreamEvent) -> StreamEventRow:
        return StreamEventRow(
            kind=event.kind,
            bag_no=event.bag_no,
            group_key=event.group,
            at=event.at,
            subject=event.subject,
            subject_dept=event.subject_dept,
            source_hash=event.source_hash,
            anchor=json.dumps(
                event.anchor.to_dict() if event.anchor else {}, ensure_ascii=False
            ),
            detail=json.dumps(event.detail, ensure_ascii=False, default=str),
        )

    @staticmethod
    def _from_event_row(row: StreamEventRow) -> StreamEvent:
        anchor_payload = {}
        try:
            anchor_payload = json.loads(row.anchor or "{}")
        except json.JSONDecodeError:  # pragma: no cover - 落库内容损坏时的兜底
            anchor_payload = {}
        detail_payload: dict[str, Any] = {}
        try:
            detail_payload = json.loads(row.detail or "{}")
        except json.JSONDecodeError:  # pragma: no cover
            detail_payload = {}
        return StreamEvent(
            kind=row.kind,
            bag_no=row.bag_no,
            at=row.at,
            subject=row.subject,
            subject_dept=row.subject_dept,
            group=row.group_key,
            source_hash=row.source_hash,
            anchor=(
                SourceAnchor.from_dict(anchor_payload) if anchor_payload else None
            ),
            detail=detail_payload,
            seq=int(row.seq),
        )

    @staticmethod
    def _from_chain_row(row: ChainStateRow) -> ChainSnapshot:
        try:
            payload = json.loads(row.payload or "{}")
        except json.JSONDecodeError:  # pragma: no cover
            payload = {}
        return ChainSnapshot(
            bag_no=row.bag_no,
            request_no=row.request_no,
            requesting_dept=row.requesting_dept,
            priority=row.priority,
            emergency=bool(row.emergency),
            stage=row.stage,
            stage_seq=int(row.stage_seq),
            state=row.state,
            patient_ref=row.patient_ref,
            config_version=row.config_version,
            responsible_staff=row.responsible_staff,
            responsible_dept=row.responsible_dept,
            due_at=row.due_at,
            started_at=row.started_at,
            updated_at=row.updated_at,
            source_kind=row.source_kind,
            degraded=bool(row.degraded),
            payload=payload,
        )
