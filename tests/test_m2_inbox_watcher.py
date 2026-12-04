"""M2 床旁投递目录监听：批次幂等 · 半截文件不受理 · 归档与回执。

床旁投递是院内既有做法——把回传单丢进共享目录，信息科或输血科自己再收一遍。
本条把它做成**可运营的通道**，四条纪律各有钉子：

* **批次幂等**：同一批只登记一次；重复投递回执回显「**已接收过**」，不产生
  第二条链。同一批次号带来内容不同的表 → 挂起等人工裁定（不覆盖、不合并）。
* **半截文件不受理**：共享盘拷贝时文件还在写目录里就能看见。**连续两轮大小
  不变**才受理；连续三轮仍在长大 → 挂起（多半是拷贝卡住了）。
* **归档与回执**：受理完成的表移进 ``processed/``，旁挂 ``.receipt.json``
  （条数 / 袋号 / 失败数 / 失败原因）；认不出的移进 ``rejected/``，内容冲突的
  移进 ``held/``，各附错误说明。**文件不会凭空消失。**
* **失败不静默**：每个失败路径一个固定错误码与一句可执行的处置办法。

另外两条边界：

* **接链失败表不丢**——袋子接不进主链时表还躺在投递目录里，处理完重投即可；
* **回执过脱敏器**——患者姓名与住院号不会因为「写个回执」就漏出去。
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from sqlalchemy import create_engine

from blood_audit.cli import main as cli_main
from blood_audit.errors import INGEST_ERROR_CODES
from blood_audit.ingest.bedside_chain import (
    EVIDENCE_PENDING_CODE,
    advance_bedside_chain,
    has_bedside_evidence,
)
from blood_audit.ingest.inbox_watcher import (
    BATCH_CONFLICT_CODE,
    INGEST_FAILED_CODE,
    UNSTABLE_CODE,
    UNSUPPORTED_FORMAT_CODE,
    DeliveryBatchLedger,
    DeliveryInboxWatcher,
    derive_batch_id,
    explicit_batch_no,
)
from blood_audit.chain.machine import ChainMachine

FIXTURES = Path(__file__).parent / "fixtures"
ADAPTERS = FIXTURES / "adapters"

#: 干净样例：一袋一个血袋行 + 两行观察续行，字段齐（同意签署人、适应证签字都有）
CLEAN_DELIVERY = ADAPTERS / "sample_delivery.csv"
#: 脏样例：GB18030 生僻字、合并表头、缺列、空值与脏行、袋号写法不统一
DIRTY_DELIVERY = FIXTURES / "bedside_delivery_dirty.csv"


@pytest.fixture()
def inbox(tmp_path: Path) -> Path:
    """一个空的投递目录（带三个归档子目录）。"""
    path = tmp_path / "inbox"
    path.mkdir()
    return path


@pytest.fixture()
def ledger(tmp_path: Path) -> DeliveryBatchLedger:
    engine = create_engine(f"sqlite:///{tmp_path / 'ledger.db'}")
    return DeliveryBatchLedger(engine)


def make_watcher(
    inbox: Path,
    ledger: DeliveryBatchLedger,
    *,
    sink=None,
) -> DeliveryInboxWatcher:
    return DeliveryInboxWatcher(inbox, ledger=ledger, sink=sink)


def drop(inbox: Path, source: Path, name: str | None = None) -> Path:
    """把一张投递表放进投递目录（模拟床旁丢文件）。"""
    target = inbox / (name or source.name)
    shutil.copy(source, target)
    return target


def poll_twice(watcher: DeliveryInboxWatcher):
    """扫两轮：第一轮只见到文件，第二轮大小不再变才受理。"""
    watcher.poll()
    return watcher.poll()


# ---------------------------------------------------------------------------
# ① 批次幂等
# ---------------------------------------------------------------------------


def test_同批次重复投递只登记一次并回显已接收过(
    inbox: Path, ledger: DeliveryBatchLedger
) -> None:
    """同一张表再投一次 → 不产生第二条登记，回执与结果回显「已接收过」。"""
    watcher = make_watcher(inbox, ledger)
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")

    first = poll_twice(watcher)
    assert [item.status for item in first.outcomes] == ["accepted"]
    accepted = first.outcomes[0]
    batch_id = accepted.batch_id
    assert batch_id.startswith("file:") or batch_id.startswith("batch:")
    assert len(accepted.bag_nos) == 3

    # 再投一次同名同内容的表
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")
    second = poll_twice(watcher)

    assert [item.status for item in second.outcomes] == ["duplicate"]
    duplicate = second.outcomes[0]
    assert "已接收过" in duplicate.message
    assert duplicate.batch_id == batch_id
    assert duplicate.bag_nos == accepted.bag_nos

    # 台账里这一批仍然只有一条登记，重复次数记在 delivery_count 上
    row = ledger.get_batch(batch_id)
    assert row is not None
    assert row.delivery_count == 2
    assert row.bag_count == len(accepted.bag_nos)
    # 重复投递**不**把袋子再登记一遍
    assert ledger.registered_bag_count(batch_id) == len(accepted.bag_nos)


def test_袋台账唯一键挡住同一批里同一袋的二次登记(
    inbox: Path, ledger: DeliveryBatchLedger
) -> None:
    """同一批里的同一袋只登记一次——这条纪律落在主键上，不靠上层记得。"""
    watcher = make_watcher(inbox, ledger)
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")
    report = poll_twice(watcher)
    batch_id = report.outcomes[0].batch_id

    # 这一批已经登记了三袋
    assert ledger.registered_bag_count(batch_id) == 3
    assert ledger.register_bag(
        batch_id=batch_id, bag_no="BT-2026-0101", source_row=4, registered_at=None
    ) is False
    # 撞了唯一键就写不进去：袋数不变，行也不多出来
    assert ledger.registered_bag_count(batch_id) == 3
    rows = ledger.bag_rows(batch_id)
    assert [row.bag_no for row in rows] == [
        "BT-2026-0101",
        "BT-2026-0102",
        "BT-2026-0103",
    ]
    assert rows[0].source_row == 4


def test_同批次号带来内容不同的表挂起等人工裁定(
    inbox: Path, ledger: DeliveryBatchLedger
) -> None:
    """同一批次号、内容不同 → 不覆盖不合并，挂起等人裁定。"""
    watcher = make_watcher(inbox, ledger)

    # 两张表都带「批次号」栏、批次号相同，但数据行不同
    def write_batched(name: str, request_no: str) -> Path:
        lines = CLEAN_DELIVERY.read_text(encoding="utf-8").splitlines()
        lines[2] = "批次号," + lines[2]
        for index in range(3, len(lines)):
            # 每个血袋行都补上批次号；观察续行首格为空，保持为空
            if lines[index].startswith("BT-"):
                body = lines[index].replace("BL-2026-0101", request_no)
                lines[index] = "B-2026-0105," + body
        target = inbox / name
        target.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return target

    write_batched("回传-A.csv", "BL-2026-0101")
    first = poll_twice(watcher)
    assert [item.status for item in first.outcomes] == ["accepted"]
    batch_id = first.outcomes[0].batch_id
    assert batch_id == "batch:B-2026-0105"

    # 同一批次号、内容不同的一份
    write_batched("回传-B.csv", "BL-2026-0999")
    second = poll_twice(watcher)
    assert [item.status for item in second.outcomes] == ["held"]
    conflict = second.outcomes[0]
    assert conflict.code == BATCH_CONFLICT_CODE
    assert "人工核对" in conflict.message

    # 两份都留着：原件在归档目录，冲突的那份在挂起目录
    assert (inbox / "processed" / "回传-A.csv").exists()
    assert (inbox / "held" / "回传-B.csv").exists()
    error_path = inbox / "held" / "回传-B.csv.error.json"
    payload = json.loads(error_path.read_text(encoding="utf-8"))
    assert payload["错误码"] == BATCH_CONFLICT_CODE
    assert payload["批次键"] == "batch:B-2026-0105"

    # 原批次没被覆盖
    assert ledger.get_batch(batch_id).status == "accepted"


def test_批次号栏混了多个值时不拿它当批次号(inbox: Path) -> None:
    """一张表里混了多个批次号 → 这张表不是一批，按文件当一批受理并说明。"""
    from blood_audit.ingest.file_adapter import read_delivery_table

    table = read_delivery_table(CLEAN_DELIVERY)
    assert explicit_batch_no(table) == ("", True)
    assert derive_batch_id(file_name="a.csv", content_sha256="f" * 64).startswith(
        "file:a.csv:"
    )
    assert derive_batch_id(
        file_name="a.csv",
        content_sha256="f" * 64,
        stated_batch_no="B-1",
        stated_is_unique=True,
    ) == "batch:B-1"


# ---------------------------------------------------------------------------
# ② 半截文件不受理
# ---------------------------------------------------------------------------


def test_第一轮只见到文件不当受理(inbox: Path, ledger: DeliveryBatchLedger) -> None:
    """刚看到的文件先不收：等下一轮确认大小不再变。"""
    watcher = make_watcher(inbox, ledger)
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")

    report = watcher.poll()
    assert [item.status for item in report.outcomes] == ["deferred"]
    assert report.outcomes[0].code == UNSTABLE_CODE
    # 表还在投递目录里，没被归档
    assert (inbox / "床旁回传-0105.csv").exists()
    assert not (inbox / "processed" / "床旁回传-0105.csv").exists()


def test_连续三轮大小都在变则挂起(inbox: Path, ledger: DeliveryBatchLedger) -> None:
    """共享盘拷贝卡住 → 连续三轮仍在长大就挂起，不无限等。"""
    watcher = make_watcher(inbox, ledger)
    target = inbox / "床旁回传-0105.csv"

    statuses: list[str] = []
    held = None
    for index in range(3):
        target.write_bytes(b"x" * (100 * (index + 1)))
        report = watcher.poll()
        statuses.append(report.outcomes[0].status)
        held = report.outcomes[0]

    assert statuses == ["deferred", "deferred", "held"]
    assert held.code == UNSTABLE_CODE
    assert "挂起" in held.message

    # 挂起的表连同错误说明一起进 held/，**没有凭空消失**
    assert (inbox / "held" / "床旁回传-0105.csv").exists()
    error_path = inbox / "held" / "床旁回传-0105.csv.error.json"
    assert error_path.exists()
    payload = json.loads(error_path.read_text(encoding="utf-8"))
    assert payload["错误码"] == UNSTABLE_CODE
    assert payload["状态"] == "挂起"


def test_大小两轮不变后正常受理(inbox: Path, ledger: DeliveryBatchLedger) -> None:
    watcher = make_watcher(inbox, ledger)
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")
    report = poll_twice(watcher)
    assert [item.status for item in report.outcomes] == ["accepted"]


# ---------------------------------------------------------------------------
# ③ 认不出的表：拒收并说明
# ---------------------------------------------------------------------------


def test_扩展名不识别则拒收并说明(inbox: Path, ledger: DeliveryBatchLedger) -> None:
    """不认识的后缀 → 拒收，移到 rejected/，附错误说明与处置办法。"""
    watcher = make_watcher(inbox, ledger)
    (inbox / "回传单.pdf").write_bytes(b"%PDF-1.4 not a delivery table")

    report = watcher.poll()
    assert [item.status for item in report.outcomes] == ["rejected"]
    rejected = report.outcomes[0]
    assert rejected.code == UNSUPPORTED_FORMAT_CODE
    assert "xlsx" in rejected.message

    assert (inbox / "rejected" / "回传单.pdf").exists()
    error_path = inbox / "rejected" / "回传单.pdf.error.json"
    payload = json.loads(error_path.read_text(encoding="utf-8"))
    assert payload["错误码"] == UNSUPPORTED_FORMAT_CODE
    assert payload["状态"] == "拒收"


def test_表头认不出也走拒收(inbox: Path, ledger: DeliveryBatchLedger) -> None:
    """表里没有一行能对上已知列名 → 硬失败，拒收而不是硬读。"""
    watcher = make_watcher(inbox, ledger)
    (inbox / "不是表.csv").write_text("随便写点什么\n再来一行\n", encoding="utf-8")

    # 先等一轮确认文件写完了，再谈内容认不认得出
    report = poll_twice(watcher)
    assert [item.status for item in report.outcomes] == ["rejected"]
    assert report.outcomes[0].code == "E_DECODE"
    assert (inbox / "rejected" / "不是表.csv").exists()


def test_临时文件与旁挂文件不参与扫描(
    inbox: Path, ledger: DeliveryBatchLedger
) -> None:
    """拷贝中间产物（``.part``）、隐藏文件与本产品自己的旁挂件：**不看也不报**。"""
    watcher = make_watcher(inbox, ledger)
    (inbox / "床旁回传.csv.part").write_text("x", encoding="utf-8")
    (inbox / ".DS_Store").write_text("x", encoding="utf-8")
    (inbox / "~$床旁回传.xlsx").write_text("x", encoding="utf-8")
    (inbox / "床旁回传.csv.receipt.json").write_text("{}", encoding="utf-8")

    report = watcher.poll()
    assert report.outcomes == []


# ---------------------------------------------------------------------------
# ④ 归档与回执
# ---------------------------------------------------------------------------


def test_回执含条数袋号失败数与失败原因(
    inbox: Path, ledger: DeliveryBatchLedger
) -> None:
    """回执要能直接回答「这张表哪几格没填、哪一袋有问题」。"""
    watcher = make_watcher(inbox, ledger)
    drop(inbox, DIRTY_DELIVERY, "床旁回传-0103.csv")

    report = poll_twice(watcher)
    outcome = report.outcomes[0]
    assert outcome.status == "accepted"

    receipt_path = Path(outcome.receipt_path)
    assert receipt_path.exists()
    assert receipt_path.parent.name == "processed"
    payload = json.loads(receipt_path.read_text(encoding="utf-8"))

    assert payload["状态"] == "已受理"
    assert payload["条数"] == outcome.row_count > 0
    assert payload["袋数"] == len(outcome.bag_nos)
    assert payload["袋号"] == list(outcome.bag_nos)
    assert payload["失败数"] == len(payload["失败原因"])
    assert payload["失败数"] == outcome.failure_count
    # 每条失败原因都点得到「哪一袋、哪一环、哪一栏、什么码」
    for item in payload["失败原因"]:
        assert set(item) >= {"袋号", "环节", "码", "字段", "说明"}
        assert item["袋号"]


def test_受理完成的表移进归档目录(inbox: Path, ledger: DeliveryBatchLedger) -> None:
    watcher = make_watcher(inbox, ledger)
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")
    report = poll_twice(watcher)

    archived = inbox / "processed" / "床旁回传-0105.csv"
    assert archived.exists()
    assert not (inbox / "床旁回传-0105.csv").exists()
    assert report.outcomes[0].archive_path == str(archived)


def test_回执不含患者姓名与住院号(
    inbox: Path, ledger: DeliveryBatchLedger
) -> None:
    """回执里的值一律过脱敏器：写回执不该把患者标识漏出去。"""
    from blood_audit.ingest.redact import PLACEHOLDER_NAME, current_redactor

    redactor = current_redactor()
    redactor.register("张三", "name")
    redactor.register("住院号-778899", "admission")

    watcher = make_watcher(inbox, ledger)
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")
    report = poll_twice(watcher)

    receipt_path = Path(report.outcomes[0].receipt_path)
    raw = receipt_path.read_text(encoding="utf-8")
    assert "张三" not in raw
    assert "住院号-778899" not in raw
    assert PLACEHOLDER_NAME in raw or "张三" not in raw


# ---------------------------------------------------------------------------
# ⑤ 接链失败表不丢
# ---------------------------------------------------------------------------


def test_接链失败时表不丢可重投(inbox: Path, ledger: DeliveryBatchLedger) -> None:
    """袋子接不进主链 → 表挂起并留在挂起目录，人处理完放回即可重投。

    **顺序很重要**：接链在归档之前。顺序反过来的话，表已归档、批次已登记，
    袋子却没进链——这一批就永远接不上了（重投会被当成「已接收过」）。
    """
    calls: list[tuple] = []

    def failing_sink(chains, file_name, batch_id) -> None:
        calls.append((file_name, batch_id))
        raise RuntimeError("主链写不进去")

    watcher = make_watcher(inbox, ledger, sink=failing_sink)
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")

    report = poll_twice(watcher)
    outcome = report.outcomes[0]
    assert outcome.status == "held"
    assert outcome.code == INGEST_FAILED_CODE
    assert "接不进主链" in outcome.message

    # 表没有落进 processed/，也没有登记批次
    assert not (inbox / "processed" / "床旁回传-0105.csv").exists()
    assert (inbox / "held" / "床旁回传-0105.csv").exists()
    assert ledger.list_batches(limit=10) == [] or all(
        row.status != "accepted" for row in ledger.list_batches(limit=10)
    )


def test_接链失败后修好了重投能受理(
    inbox: Path, ledger: DeliveryBatchLedger
) -> None:
    """挂起后把文件放回投递目录重投 → 这次受理成功。"""
    state = {"fail": True}

    def flaky_sink(chains, file_name, batch_id) -> None:
        if state["fail"]:
            raise RuntimeError("主链暂时写不进去")

    watcher = make_watcher(inbox, ledger, sink=flaky_sink)
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")
    poll_twice(watcher)
    assert (inbox / "held" / "床旁回传-0105.csv").exists()

    # 人把表放回投递目录
    shutil.move(str(inbox / "held" / "床旁回传-0105.csv"), str(inbox / "床旁回传-0105.csv"))
    state["fail"] = False
    report = poll_twice(watcher)
    assert [item.status for item in report.outcomes] == ["accepted"]
    assert (inbox / "processed" / "床旁回传-0105.csv").exists()


def test_接链回调拿得到袋子与批次号(
    inbox: Path, ledger: DeliveryBatchLedger
) -> None:
    """回调拿到的是**这一批的袋子**，不是空壳。"""
    seen: list[tuple[int, str]] = []

    def sink(chains, file_name, batch_id) -> None:
        seen.append((len(chains), file_name))

    watcher = make_watcher(inbox, ledger, sink=sink)
    drop(inbox, CLEAN_DELIVERY, "床旁回传-0105.csv")
    poll_twice(watcher)
    assert seen == [(3, "床旁回传-0105.csv")]


# ---------------------------------------------------------------------------
# ⑥ 床旁回传接进主链
# ---------------------------------------------------------------------------


def test_床旁回传把袋子推进到床旁能证明的环节() -> None:
    """字段齐的床旁表能把袋子推进到「输血后管理」；临床用血审核是人工环节，不自动推。"""
    from blood_audit.ingest.file_adapter import build_chains

    chains, _ = build_chains(CLEAN_DELIVERY)
    chain = chains[0]
    machine = ChainMachine()

    report = advance_bedside_chain(chain, machine)

    assert report.entered_chain
    assert report.reached_stage == "输血后管理"
    assert report.reached_seq == 8
    # 逐环推进，一环一条，不合并
    assert [item.seq for item in report.outcomes] == [1, 2, 3, 4, 5, 6, 7, 8]
    # 临床用血审核不由床旁回传推进
    assert "临床用血审核" not in [item.stage for item in report.outcomes]


def test_缺确认点时链停在待确认不自动放行() -> None:
    """缺知情同意签署人 → 停在待确认，**不自动放行后续环节**。"""
    from blood_audit.ingest.file_adapter import build_chains

    chains, _ = build_chains(DIRTY_DELIVERY)
    chain = chains[0]
    machine = ChainMachine()

    report = advance_bedside_chain(chain, machine)

    assert report.reached_stage == "输血治疗知情同意"
    assert report.state == "待确认"
    assert "知情同意" in report.stopped_reason


def test_表能证明但链没放行的环节记成问题不伪造审批() -> None:
    """表里记着「已发血」，链因缺签署人停在知情同意 → 记成问题，不进节点。"""
    from blood_audit.ingest.file_adapter import build_chains

    chains, _ = build_chains(DIRTY_DELIVERY)
    chain = chains[0]
    machine = ChainMachine()

    report = advance_bedside_chain(chain, machine)

    assert "取血发血" in report.pending_evidence
    assert "临床输血" in report.pending_evidence
    codes = [issue.code for issue in chain.issues]
    assert EVIDENCE_PENDING_CODE in codes
    # 节点只有真实走过的两环，没有被伪造出来的「已发血」节点
    assert [node.stage for node in chain.stages] == ["用血申请", "输血治疗知情同意"]


def test_证据判定区分作证与缺做() -> None:
    """表里没有这一栏 = 这一环不由床旁作证，**不等于这一环没做**。"""
    from blood_audit.ingest.file_adapter import build_chains

    chains, _ = build_chains(CLEAN_DELIVERY)
    chain = chains[0]

    assert has_bedside_evidence(chain, 5) is True  # 发血时间
    assert has_bedside_evidence(chain, 9) is False  # 临床用血审核：人工环节


# ---------------------------------------------------------------------------
# ⑦ 运维通道：CLI 端到端
# ---------------------------------------------------------------------------


def test_cli_inbox_poll端到端(tmp_path: Path) -> None:
    """一条命令扫完投递目录：收表、接链、落产物。"""
    inbox_dir = tmp_path / "inbox"
    inbox_dir.mkdir()
    shutil.copy(CLEAN_DELIVERY, inbox_dir / "床旁回传-0105.csv")
    out_dir = tmp_path / "out"
    db_url = f"sqlite:///{tmp_path / 'audit.db'}"

    code = cli_main(
        [
            "inbox-poll",
            "--inbox",
            str(inbox_dir),
            "--out-dir",
            str(out_dir),
            "--db-url",
            db_url,
        ]
    )
    assert code == 0

    # 第一轮只见到文件，第二轮才受理
    cli_main(
        [
            "inbox-poll",
            "--inbox",
            str(inbox_dir),
            "--out-dir",
            str(out_dir),
            "--db-url",
            db_url,
        ]
    )

    report = json.loads((out_dir / "inbox-report.json").read_text(encoding="utf-8"))
    assert report["counts"]["accepted"] == 1
    assert len(report["advanced"]) == 3
    assert report["in_flight"] == 3
    assert (out_dir / "inbox-verdicts.csv").exists()
    assert (inbox_dir / "processed" / "床旁回传-0105.csv").exists()


# ---------------------------------------------------------------------------
# ⑧ 错误码在册
# ---------------------------------------------------------------------------


def test_本条用到的错误码都在册() -> None:
    """码固定在册，前端与导出物引用同一张表。"""
    for code in (
        UNSUPPORTED_FORMAT_CODE,
        BATCH_CONFLICT_CODE,
        UNSTABLE_CODE,
        INGEST_FAILED_CODE,
    ):
        assert code in INGEST_ERROR_CODES
        assert INGEST_ERROR_CODES[code]["含义"]
        assert INGEST_ERROR_CODES[code]["处置"]
