"""只增不改的事件链：审计凭据层。

运行态事件流（:mod:`blood_audit.stream.store`）回答的是「**现在**正在发生什么」
——环节推进到了第几环、告警有没有发出去、SSE 该补发哪几条。它服务的是看板与
补发。

本模块回答的是另一件事：**已经发生过的事不许改**。

两条硬约束：

* **只增不改**：审计链只有追加口。数据库层面用触发器兜住——``UPDATE`` 与
  ``DELETE`` 一律被引擎拒绝（``E_AUDIT_APPEND_ONLY``），不是靠上层「记得别改」。
  迎检时有人拿着数据库连接串去改一条记录，改不动——这才是凭据。
* **不留半条状态**：链状态与它产生的事件在**同一事务**里落库。迁移失败时两者
  一起回滚，不会留下「链推进了但事件丢了」的半截状态——事后对不上账。

每条审计记录带四样东西，缺一条就说不清是谁在什么时候干了什么：

====================  ==================================================
**主体工号**           谁干的（``subject`` / ``subject_dept``），不是「系统处理了」
**时间**               事情发生的时刻（``at``），不是入库时刻
**来源报文哈希**       同一份报文重复到达能被认出（``source_hash``），去重与对账靠它
**原文锚点**           说的是原始记录里的哪一处（``anchor``），**只存坐标不存原始值**
====================  ==================================================

落库位置与运行态事件流**同一个库**（默认 ``data/blood_audit.db``）——共用连接池，
才能把「链状态 + 运行态事件 + 审计记录」写进**同一个事务**。

对应源产品 ``rust/src/engine-core-client/src/lib.rs`` 导出面上的
``EngineCoreStreamDelivery``（**分组不合并、顺序交付**的类型职责）：审计链同样
是**有序、逐条、不合并、不可回改**的交付记录。源 ``client/stream.rs`` 本轮未
摘录，语义参照 + 本项目自己实现并自测。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Iterable, Mapping, Sequence

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Integer,
    String,
    Text,
    UniqueConstraint,
    create_engine,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from ..drill_scope import is_drill_record
from ..models import BagChain, EventRecord
from ..stream.events import StreamEvent
from ..stream.store import (
    SESSION_WRITTEN_KEY,
    create_schema,
    default_db_url,
    ensure_sqlite_dir,
    upsert_chain_state,
)

__all__ = [
    "APPEND_ONLY_ERROR_CODE",
    "AUDIT_APPEND_ONLY_DDL",
    "AuditChainError",
    "AuditChainStore",
    "AuditRecord",
    "record_from_event",
    "records_from_events",
]

#: 试图改写或删除审计记录时的固定错误码。**码不随文案变**——事后统计
#: 「有多少条记录被人动过」靠的就是它。
APPEND_ONLY_ERROR_CODE = "E_AUDIT_APPEND_ONLY"

#: 审计链层的固定错误码（码 → 含义 + 处置建议）。全系统总表
#: （:mod:`blood_audit.audit.error_registry`）把各表汇总成一张。
AUDIT_ERROR_CODES: dict[str, dict[str, str]] = {
    APPEND_ONLY_ERROR_CODE: {
        "含义": "试图改写或删除已落库的审计记录",
        "处置": "审计记录只增不改；写错了由医务科走更正流程另起一条，不在原记录上抹除",
    },
}


class AuditChainError(RuntimeError):
    """审计链层的硬拒绝：试图改写或删除已落库的记录。

    与受理层的错误对象同源：带**字段路径**与**值回显**，让人当场知道动的是
    哪一条。
    """

    code = APPEND_ONLY_ERROR_CODE

    def __init__(
        self,
        message: str,
        *,
        code: str = APPEND_ONLY_ERROR_CODE,
        field_path: str = "",
        value: Any = None,
        source: str = "",
    ) -> None:
        self.code = code
        self.message = message
        self.field_path = field_path
        self.value = value
        self.source = source
        super().__init__(self.render())

    def render(self) -> str:
        parts = [f"[{self.code}] {self.message}"]
        if self.field_path:
            parts.append(f"字段路径={self.field_path}")
        if self.value is not None:
            parts.append(f"实际值={self.value!r}")
        if self.source:
            parts.append(f"来源={self.source}")
        return "；".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "field_path": self.field_path,
            "value": self.value,
            "source": self.source,
        }


# ---------------------------------------------------------------------------
# 记录形态
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AuditRecord:
    """一条审计记录。

    ``chain_seq`` 是**状态机链上事件**的序号（袋内序号），与运行态事件的全局
    序号不是一回事：链内序号用来给「同一条链事件被写了两遍」去重，全局序号
    用来给审计记录本身排序。
    """

    bag_no: str
    kind: str
    at: datetime
    subject: str = ""
    subject_dept: str = ""
    source_hash: str = ""
    anchor: str = ""
    detail: dict[str, Any] = field(default_factory=dict)
    chain_seq: int | None = None
    seq: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "bag_no": self.bag_no,
            "chain_seq": self.chain_seq,
            "kind": self.kind,
            "at": self.at.isoformat(sep=" "),
            "subject": self.subject,
            "subject_dept": self.subject_dept,
            "source_hash": self.source_hash,
            "anchor": self.anchor,
            "detail": dict(self.detail),
        }


def record_from_event(event: StreamEvent) -> AuditRecord:
    """运行态事件 → 审计记录。

    **只带坐标不帶原始值**：锚点取 :meth:`SourceAnchor.display`（人读的坐标），
    不把患者姓名与住院号抄进审计链。
    """
    return AuditRecord(
        bag_no=event.bag_no,
        kind=event.kind,
        at=event.at,
        subject=event.subject,
        subject_dept=event.subject_dept,
        source_hash=event.source_hash,
        anchor=event.anchor.display() if event.anchor else "",
        detail=dict(event.detail),
    )


def records_from_events(events: Iterable[StreamEvent]) -> list[AuditRecord]:
    return [record_from_event(event) for event in events]


def _record_from_chain_event(bag_no: str, event: EventRecord) -> AuditRecord:
    """状态机链上事件 → 审计记录。

    链上事件已经带齐了四样东西：主体（``subject``）、时间（``at``）、来源报文
    哈希（``source_hash``）、原文锚点（``field_path``）。
    """
    return AuditRecord(
        bag_no=bag_no,
        kind=event.kind,
        at=event.at,
        subject=event.subject,
        source_hash=event.source_hash,
        anchor=event.field_path,
        detail=dict(event.detail),
        chain_seq=event.seq,
    )


# ---------------------------------------------------------------------------
# 表
# ---------------------------------------------------------------------------


class _AuditBase(DeclarativeBase):
    pass


class AuditChainEventRow(_AuditBase):
    """审计事件行：一行一条，**只增不改**。

    两条 ``CHECK`` 约束不是装饰：``subject`` / ``kind`` / ``anchor`` 的长度上限
    让「写不进去」变成一次**确定性的失败**（而不是悄悄截断），也因此成为
    「事务不留半条状态」的可复核证据：故意写一条超长主体，整笔事务必须回滚。
    """

    __tablename__ = "audit_chain_event"
    __table_args__ = (
        CheckConstraint("length(subject) <= 64", name="ck_audit_subject_len"),
        CheckConstraint("length(kind) <= 64", name="ck_audit_kind_len"),
        CheckConstraint("length(anchor) <= 512", name="ck_audit_anchor_len"),
        # 链内序号唯一：同一条链事件被写两遍会被唯一键挡住。
        # NULL 在唯一约束里互不相等，因此运行态事件（chain_seq 为空）不受影响。
        UniqueConstraint("bag_no", "chain_seq", name="uq_audit_bag_chain_seq"),
    )

    seq: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    bag_no: Mapped[str] = mapped_column(String(64), index=True)
    chain_seq: Mapped[int | None] = mapped_column(Integer, nullable=True)
    kind: Mapped[str] = mapped_column(String(64), index=True)
    at: Mapped[datetime] = mapped_column(DateTime, index=True)
    subject: Mapped[str] = mapped_column(String(64), default="")
    subject_dept: Mapped[str] = mapped_column(String(64), default="")
    source_hash: Mapped[str] = mapped_column(String(64), default="")
    anchor: Mapped[str] = mapped_column(Text, default="")
    detail: Mapped[str] = mapped_column(Text, default="{}")


#: 数据库层面的「只增不改」闸门。**不是**靠上层记得别改。
#:
#: SQLite 用 ``BEFORE UPDATE`` / ``BEFORE DELETE`` 触发器直接 ``RAISE(ABORT)``；
#: PostgreSQL 用一个 ``plpgsql`` 触发器函数（同样在 ``BEFORE UPDATE/DELETE`` 上
#: 抛异常）。两种引擎的报错都带着同一个错误码 ``E_AUDIT_APPEND_ONLY``。
AUDIT_APPEND_ONLY_DDL: dict[str, tuple[str, ...]] = {
    "sqlite": (
        """
        CREATE TRIGGER IF NOT EXISTS audit_chain_event_no_update
        BEFORE UPDATE ON audit_chain_event
        BEGIN
            SELECT RAISE(ABORT, 'audit_chain_event is append-only: E_AUDIT_APPEND_ONLY');
        END
        """,
        """
        CREATE TRIGGER IF NOT EXISTS audit_chain_event_no_delete
        BEFORE DELETE ON audit_chain_event
        BEGIN
            SELECT RAISE(ABORT, 'audit_chain_event is append-only: E_AUDIT_APPEND_ONLY');
        END
        """,
    ),
    "postgresql": (
        """
        DO $outer$
        BEGIN
            -- 多进程部署（uvicorn workers / gunicorn）时，几个进程会**同时**
            -- 装这道闸门。DROP TRIGGER + CREATE TRIGGER 互相撞车会让子进程
            -- 起不来——用事务级咨询锁把它们串起来，装完自动释放。
            PERFORM pg_advisory_xact_lock(20261204);
            CREATE OR REPLACE FUNCTION blood_audit_audit_chain_event_append_only()
            RETURNS trigger AS $inner$
            BEGIN
                RAISE EXCEPTION
                    'audit_chain_event is append-only: E_AUDIT_APPEND_ONLY';
            END;
            $inner$ LANGUAGE plpgsql;
            DROP TRIGGER IF EXISTS audit_chain_event_no_update ON audit_chain_event;
            CREATE TRIGGER audit_chain_event_no_update
                BEFORE UPDATE ON audit_chain_event
                FOR EACH ROW
                EXECUTE FUNCTION blood_audit_audit_chain_event_append_only();
            DROP TRIGGER IF EXISTS audit_chain_event_no_delete ON audit_chain_event;
            CREATE TRIGGER audit_chain_event_no_delete
                BEFORE DELETE ON audit_chain_event
                FOR EACH ROW
                EXECUTE FUNCTION blood_audit_audit_chain_event_append_only();
        END
        $outer$;
        """,
    ),
}


# ---------------------------------------------------------------------------
# 落库口
# ---------------------------------------------------------------------------


class AuditChainStore:
    """只增不改的审计事件链。

    参数
    ----
    url:
        数据库连接串。默认与运行态事件流同一个库
        （``data/blood_audit.db``；生产换 PostgreSQL，只改连接串）。
    engine:
        **复用**已有的引擎。受理台把运行态事件流与审计链挂在**同一个连接池**
        上，两层的写入才能在同一个事务里完成。
    clock:
        时钟钩子（测试里固定时间用）。
    """

    def __init__(
        self,
        url: str | None = None,
        *,
        engine: Any | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._clock = clock or (lambda: datetime.now())
        if engine is not None:
            self._engine = engine
            self._url = str(getattr(engine, "url", ""))
        else:
            self._url = url or default_db_url()
            ensure_sqlite_dir(self._url)
            connect_args = {}
            if self._url.startswith("sqlite"):
                connect_args["check_same_thread"] = False
            self._engine = create_engine(
                self._url, future=True, connect_args=connect_args
            )
        # 运行态表（chain_state / stream_event）与审计表在同一个库里
        create_schema(self._engine)
        _AuditBase.metadata.create_all(self._engine)
        self._install_append_only_guards()
        self._sessionmaker = sessionmaker(
            bind=self._engine, expire_on_commit=False, future=True
        )

    # -- 基本件 -----------------------------------------------------------

    @property
    def url(self) -> str:
        return self._url

    @property
    def engine(self):
        return self._engine

    def session(self) -> Session:
        return self._sessionmaker()

    def close(self) -> None:
        self._engine.dispose()

    def _install_append_only_guards(self) -> None:
        """装上「只增不改」的数据库闸门。"""
        statements = AUDIT_APPEND_ONLY_DDL.get(self._engine.dialect.name, ())
        if not statements:
            return
        with self._engine.begin() as conn:
            for statement in statements:
                conn.execute(text(statement))

    # -- 追加 -------------------------------------------------------------

    def append(self, record: AuditRecord, *, session: Session | None = None) -> AuditRecord:
        """追加一条审计记录。"""
        rows = self.append_many([record], session=session)
        return rows[0]

    def append_many(
        self,
        records: Iterable[AuditRecord],
        *,
        session: Session | None = None,
    ) -> list[AuditRecord]:
        """批量追加（同一事务）。"""
        batch = list(records)
        if session is not None:
            return self._write_records(session, batch)
        with self.session() as own, own.begin():
            return self._write_records(own, batch)

    def apply_transition(
        self,
        chain: BagChain,
        records: Iterable[AuditRecord] = (),
        *,
        chain_events: Sequence[EventRecord] | None = None,
        at: datetime | None = None,
        session: Session | None = None,
        write_chain_state: bool | None = None,
    ) -> list[AuditRecord]:
        """**同事务**写入链状态与事件链。

        * 链状态（``chain_state`` 投影）；
        * 运行态事件对应的审计记录；
        * 状态机链上事件对应的审计记录（按 ``(袋号, 链内序号)`` 去重，重复写
          同一条会被唯一键挡住，不会出现两条一样的）。

        **迁移失败时三者一起回滚**——不留半条状态：链不会停在没留下记录的新
        环节上，事件链也不会凭空多出一条。

        ``write_chain_state``：链状态写不写。

        * ``None``（默认）——**这个事务里已经写过这条袋的状态就不重复写**
          （运行态事件流那边通常刚写过）。载荷展开加脱敏走一遍不便宜，压测
          （Task 42）量出来这是写入路径的第二大开销。
        * ``True`` —— 强制再写一遍。
        * ``False`` —— 一律不写（调用方自己写过了）。

        调用方若在 ``apply_chain`` 之后**改了链**又不想重写状态行，必须自己
        再调一次 ``save_chain``——否则屏上的当前环节会停在改动前的那一环。
        """
        batch = list(records)
        if session is not None:
            return self._apply(
                session, chain, batch, chain_events, at, write_chain_state
            )
        with self.session() as own, own.begin():
            return self._apply(
                own, chain, batch, chain_events, at, write_chain_state
            )

    def _apply(
        self,
        session: Session,
        chain: BagChain,
        records: Sequence[AuditRecord],
        chain_events: Sequence[EventRecord] | None,
        at: datetime | None,
        write_chain_state: bool | None = None,
    ) -> list[AuditRecord]:
        moment = at or self._clock()
        # 顺序要紧：链状态先写，随后任何一条记录写失败都会把状态一起回滚——
        # 这正是「不留半条状态」要证明的事。
        if write_chain_state is None:
            already_written = chain.bag_no in session.info.get(
                SESSION_WRITTEN_KEY, set()
            )
            write_chain_state = not already_written
        if write_chain_state:
            upsert_chain_state(session, chain, at=moment)
        written = self._write_records(session, records)

        events = list(chain_events) if chain_events is not None else list(chain.events)
        already = self._written_chain_seqs(session, chain.bag_no)
        rows = []
        for event in events:
            if event.seq in already:
                continue
            row = self._row_from_record(
                _record_from_chain_event(chain.bag_no, event)
            )
            session.add(row)
            rows.append(row)
        session.flush()
        return written + [self._from_row(row) for row in rows]

    def _write_records(
        self, session: Session, records: Sequence[AuditRecord]
    ) -> list[AuditRecord]:
        rows = []
        for record in records:
            row = self._row_from_record(record)
            session.add(row)
            rows.append(row)
        session.flush()
        return [self._from_row(row) for row in rows]

    # -- 读回 -------------------------------------------------------------

    def events(
        self,
        bag_no: str | None = None,
        *,
        after_seq: int = 0,
        limit: int = 1000,
        include_drill: bool = False,
    ) -> list[AuditRecord]:
        """读回审计记录（按全局序号升序）。

        默认**不含演练记录**（``include_drill=False``）：审核记录是要交出去
        的凭据，演练袋次的记录混进去，底稿就废了。要把演练也摆出来看时，
        显式打开这个参数。
        """
        with self.session() as session:
            query = session.query(AuditChainEventRow).filter(
                AuditChainEventRow.seq > max(0, int(after_seq))
            )
            if bag_no:
                query = query.filter(AuditChainEventRow.bag_no == bag_no)
            rows = query.order_by(AuditChainEventRow.seq.asc()).limit(
                max(1, int(limit))
            ).all()
            records = [self._from_row(row) for row in rows]
        if include_drill:
            return records
        return [record for record in records if not is_drill_record(record)]

    def chain_events(self, bag_no: str, *, include_drill: bool = False) -> list[AuditRecord]:
        """某袋次的**状态机链上事件**（九环节时间线就靠它）。"""
        return [
            record
            for record in self.events(bag_no, include_drill=include_drill)
            if record.chain_seq is not None
        ]

    def count(self, kind: str | None = None, *, include_drill: bool = False) -> int:
        """审计记录条数。

        默认**不含演练记录**——这是「真实审核记录有多少条」的口径。
        """
        with self.session() as session:
            query = session.query(AuditChainEventRow)
            if kind:
                query = query.filter(AuditChainEventRow.kind == kind)
            rows = query.all()
        if include_drill:
            return len(rows)
        return len([row for row in rows if not is_drill_record(self._from_row(row))])

    def last_seq(self) -> int:
        with self.session() as session:
            row = (
                session.query(AuditChainEventRow)
                .order_by(AuditChainEventRow.seq.desc())
                .first()
            )
            return int(row.seq) if row else 0

    def _written_chain_seqs(self, session: Session, bag_no: str) -> set[int]:
        rows = (
            session.query(AuditChainEventRow.chain_seq)
            .filter(
                AuditChainEventRow.bag_no == bag_no,
                AuditChainEventRow.chain_seq.isnot(None),
            )
            .all()
        )
        return {int(item[0]) for item in rows}

    # -- 拒绝改写与删除 ----------------------------------------------------

    def update_event(self, seq: int, **changes: Any) -> None:
        """**改写审计记录——一律拒绝。**

        方法留着不是为了改，是为了把「不许改」写成一个**能被调用、能被断言**
        的拒绝点：上层误调时立刻拿到固定错误码，而不是默默改了历史。
        """
        raise AuditChainError(
            "审计链只增不改：已落库的记录不允许改写",
            field_path=f"audit_chain_event.seq={seq}",
            value=seq,
            source="审计事件链",
        )

    def delete_event(self, seq: int) -> None:
        """**删除审计记录——一律拒绝。**"""
        raise AuditChainError(
            "审计链只增不改：已落库的记录不允许删除",
            field_path=f"audit_chain_event.seq={seq}",
            value=seq,
            source="审计事件链",
        )

    # -- 行 ↔ 记录的转换 ---------------------------------------------------

    @staticmethod
    def _row_from_record(record: AuditRecord) -> AuditChainEventRow:
        return AuditChainEventRow(
            bag_no=record.bag_no,
            chain_seq=record.chain_seq,
            kind=record.kind,
            at=record.at,
            subject=record.subject,
            subject_dept=record.subject_dept,
            source_hash=record.source_hash,
            anchor=record.anchor,
            detail=json.dumps(record.detail, ensure_ascii=False, default=str),
        )

    @staticmethod
    def _from_row(row: AuditChainEventRow) -> AuditRecord:
        try:
            detail = json.loads(row.detail or "{}")
        except json.JSONDecodeError:  # pragma: no cover - 落库内容损坏时的兜底
            detail = {}
        if not isinstance(detail, dict):
            detail = {}
        return AuditRecord(
            bag_no=row.bag_no,
            kind=row.kind,
            at=row.at,
            subject=row.subject,
            subject_dept=row.subject_dept,
            source_hash=row.source_hash,
            anchor=row.anchor,
            detail=detail,
            chain_seq=int(row.chain_seq) if row.chain_seq is not None else None,
            seq=int(row.seq),
        )


def audit_record_from_mapping(payload: Mapping[str, Any]) -> AuditRecord:
    """从字典还原审计记录（导出物与对账脚本用）。"""
    at = payload.get("at")
    moment = datetime.fromisoformat(str(at)) if isinstance(at, str) and at else datetime.now()
    detail = payload.get("detail")
    chain_seq = payload.get("chain_seq")
    return AuditRecord(
        bag_no=str(payload.get("bag_no") or ""),
        kind=str(payload.get("kind") or ""),
        at=moment,
        subject=str(payload.get("subject") or ""),
        subject_dept=str(payload.get("subject_dept") or ""),
        source_hash=str(payload.get("source_hash") or ""),
        anchor=str(payload.get("anchor") or ""),
        detail=dict(detail) if isinstance(detail, Mapping) else {},
        chain_seq=int(chain_seq) if isinstance(chain_seq, int) else None,
        seq=int(payload.get("seq") or 0),
    )
