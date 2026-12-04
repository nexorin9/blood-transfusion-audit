"""M8 替身责任通道与演练模式全链跑通。

演练的价值在于「评审组要看九环节到底怎么走」——所以本条守三件事：

* **全链跑通**：注入 10 袋次，九环节每一环都走到、都闭环，且每环都有
  责任方与时间戳；
* **走的是生产那条派发链路**：每一环都由派发器按路由表派给注册表里登记
  在册的替身通道（claim 锁 + 租约一并签下），不是代码里写死的替身节点；
* **演练不碰生产**：演练记录带演练标记、袋号带 ``DRILL-`` 前缀、单独落
  ``data/drill/``；即便写进了库，审核记录与统计也**默认把它排除**，要
  纳入得显式打开参数。

最后一条是本条最要紧的纪律：审核记录是要交出去的凭据，演练记录混进去，
底稿就废了。默认排除 + 显式纳入，把风险挡在默认路径上。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from blood_audit.audit.chain_store import AuditChainStore
from blood_audit.drill import DrillOptions, DrillRunner
from blood_audit.drill_scope import (
    DRILL_BAG_PREFIX,
    DRILL_SOURCE_KIND,
    filter_real_records,
    is_drill_record,
    partition_records,
    scope_summary,
)
from blood_audit.models import StageState
from blood_audit.stream import StreamStore

BASE_AT = __import__("datetime").datetime(2026, 1, 5, 8, 0)


def _run(tmp_path, **overrides):
    kwargs = {
        "bags": 10,
        "seed": 20260101,
        "out_dir": tmp_path / "drill",
        "base_at": BASE_AT,
    }
    kwargs.update(overrides)
    options = DrillOptions(**kwargs)
    return DrillRunner(options).run(), options


def _records(report):
    path = Path(report.records_path)
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


# ---------------------------------------------------------------------------
# 全链跑通
# ---------------------------------------------------------------------------


def test_drill_closes_ten_bags_through_the_nine_stages(tmp_path):
    """演练注入 10 袋次，九环节全链走通并全部闭环。"""
    report, _ = _run(tmp_path)

    assert report.injected == 10
    assert report.admitted == 10
    assert report.rejected == 0
    assert report.closed == 10

    records = _records(report)
    assert len(records) == 10
    for record in records:
        assert record["closed"] is True
        assert record["state"] == StageState.CLOSED.value
        assert [stage["seq"] for stage in record["stages"]] == list(range(1, 10))
        for stage in record["stages"]:
            assert stage["responsible"] is not None
            assert stage["started_at"] and stage["ended_at"]
        assert record["stopped_reason"] == ""
        # 床旁观察条目必须真的有——两份配置各写各的环节名时，替身节点会把
        # 观察回传错记成审核归档，演练照样「全绿」而观察项是空的
        assert record["observations"], "床旁观察条目不能是空的"
        assert all(
            obs["recorder"] for obs in record["observations"]
        ), "观察条目必须记着记录人"


def test_drill_runs_through_the_real_dispatch_chain(tmp_path):
    """每一环都由派发器派出：谁接的、走的哪一版路由表、租约多长，都留痕。

    这是「演练跑得通就说明生产跑得通」的前提——演练若绕开派发器自己找人，
    演练通过也证明不了生产链路。
    """
    report, _ = _run(tmp_path, bags=3)
    records = _records(report)

    for record in records:
        dispatches = record["dispatches"]
        # 九环各一次派发，第一环也在内（先派发再起链）
        assert [item["seq"] for item in dispatches] == list(range(1, 10))
        for item in dispatches:
            assert item["status"] == "dispatched"
            assert item["channel_id"], "派发结论必须指到具体通道"
            assert item["staff_id"], "派发结论必须指到具体责任人"
            assert item["dept"]
            assert item["config_version"], "必须写清按哪一版路由表派的"
            assert item["source_anchor"], "必须指回路由表里的具体那一条"
            assert item["lease_seconds"] > 0, "认领必须签租约"

        # 责任方与派发结论对得上：链上这一环的责任人就是派发到的那位
        for stage, dispatch in zip(record["stages"], dispatches):
            assert stage["responsible"]["staff_id"] == dispatch["staff_id"]
            assert stage["responsible"]["dept"] == dispatch["dept"]


def test_drill_claims_are_exclusive_per_chain(tmp_path):
    """一条链同一时刻只有一个责任人：认领锁在演练里同样成立。"""
    report, _ = _run(tmp_path, bags=3)
    records = _records(report)

    for record in records:
        staff_by_stage = {
            stage["seq"]: stage["responsible"]["staff_id"]
            for stage in record["stages"]
        }
        # 临床医师兼知情同意与适应证判断两环，但两环是先后接手的
        assert staff_by_stage[2] == staff_by_stage[3]
        # 每个袋次的首环责任人是临床医师
        assert staff_by_stage[1]


# ---------------------------------------------------------------------------
# 确定性
# ---------------------------------------------------------------------------


def test_same_seed_produces_an_identical_event_sequence(tmp_path):
    """同种子两次演练，事件序列逐条一致——演练要能重复演。"""
    first, _ = _run(tmp_path / "a")
    second, _ = _run(tmp_path / "b")

    assert first.run_id == second.run_id
    first_records = _records(first)
    second_records = _records(second)
    assert len(first_records) == len(second_records)

    for left, right in zip(first_records, second_records):
        assert left["bag_no"] == right["bag_no"]
        assert left["state"] == right["state"]
        assert [event["seq"] for event in left["events"]] == [
            event["seq"] for event in right["events"]
        ]
        assert [event["kind"] for event in left["events"]] == [
            event["kind"] for event in right["events"]
        ]
        assert [event["at"] for event in left["events"]] == [
            event["at"] for event in right["events"]
        ]
        assert [obs["observation_value"] for obs in left["observations"]] == [
            obs["observation_value"] for obs in right["observations"]
        ]
        assert left["dispatches"] == right["dispatches"]


def test_different_seed_changes_the_observation_values(tmp_path):
    """换种子观察项取值会变——种子不是摆设。"""
    first, _ = _run(tmp_path / "a", bags=10)
    second, _ = _run(tmp_path / "b", bags=10, seed=777)
    left = [
        obs["observation_value"]
        for record in _records(first)
        for obs in record["observations"]
    ]
    right = [
        obs["observation_value"]
        for record in _records(second)
        for obs in record["observations"]
    ]
    assert left and right
    assert left != right


# ---------------------------------------------------------------------------
# 演练不碰生产
# ---------------------------------------------------------------------------


def test_drill_records_are_marked_and_kept_apart(tmp_path):
    """演练记录带标记、带前缀、单独落盘，物理上与真实记录分开。"""
    report, _ = _run(tmp_path, bags=2)
    records = _records(report)

    for record in records:
        assert record["drill"] is True
        assert record["record_kind"] == "drill"
        assert record["source_kind"] == DRILL_SOURCE_KIND
        assert record["bag_no"].startswith(DRILL_BAG_PREFIX)
        assert record["request_no"].startswith(DRILL_BAG_PREFIX)

    drill_dir = Path(report.records_path).parent
    assert drill_dir.name == "drill"
    # 演练目录里不落任何数据库文件——演练默认连库都不碰
    assert list(drill_dir.glob("*.db")) == []


def test_drill_records_do_not_enter_the_real_audit_statistics(tmp_path):
    """演练写进库之后，审核记录与在途统计**默认排除**演练袋次。

    这是本条最要紧的一条：底稿是交出去的东西，演练记录混进去就废了。
    """
    db_url = f"sqlite:///{tmp_path / 'drill.db'}"
    report, options = _run(
        tmp_path, bags=3, store_url=db_url, write_to_store=True
    )
    assert report.closed == 3

    store = StreamStore(db_url)
    audit = AuditChainStore(engine=store.engine)
    try:
        drill_bags = {record["bag_no"] for record in _records(report)}

        # —— 链状态：默认看不到演练袋次 ——
        real_chains = store.load_chains()
        assert all(item.bag_no not in drill_bags for item in real_chains)
        assert store.chain_count() == 0

        # —— 显式纳入才看得见 ——
        with_drill = store.load_chains(include_drill=True, include_terminal=True)
        assert {item.bag_no for item in with_drill} == drill_bags
        assert all(
            item.source_kind == DRILL_SOURCE_KIND for item in with_drill
        )

        # —— 审核事件链：默认排除 ——
        assert audit.events() == []
        assert audit.count() == 0
        assert audit.events(include_drill=True), "显式纳入后应有演练审计记录"
        assert all(
            record.bag_no.startswith(DRILL_BAG_PREFIX)
            for record in audit.events(include_drill=True)
        )

        # —— 真实记录一旦混进来，不能被演练标记误伤 ——
        assert not is_drill_record({"bag_no": "BT-2026-0001"})
    finally:
        store.close()
        audit.close()


def test_drill_written_to_store_is_refused_without_a_drill_marker(tmp_path):
    """没带演练标记的链不许被演练路径写进库——宁可写不进去。"""
    from blood_audit.drill.runner import DrillScopeError

    db_url = f"sqlite:///{tmp_path / 'drill.db'}"
    options = DrillOptions(
        bags=1,
        seed=20260101,
        out_dir=tmp_path / "drill",
        base_at=BASE_AT,
        store_url=db_url,
        write_to_store=True,
    )
    runner = DrillRunner(options)
    runner._open_stores()
    try:
        from blood_audit.models import BagChain

        chain = BagChain(bag_no="BT-2026-9999")
        chain.source_kind = ""
        with pytest.raises(DrillScopeError) as excinfo:
            runner._persist(chain, at=BASE_AT)
        assert "演练标记" in str(excinfo.value)
    finally:
        runner._close_stores()


def test_console_hides_drill_bags_unless_asked(tmp_path):
    """受理台的在途清单默认不含演练袋次；要看演练现场时显式打开。

    早交班一屏全是演练袋次，等于把真袋次挤没了——这是演练最典型的「帮倒忙」。
    """
    from fastapi.testclient import TestClient

    from blood_audit.config import load_settings
    from blood_audit.serve import build_app

    db_url = f"sqlite:///{tmp_path / 'serve.db'}"
    report, _ = _run(tmp_path, bags=2, store_url=db_url, write_to_store=True)
    drill_bags = {record["bag_no"] for record in _records(report)}

    store = StreamStore(db_url)
    app = build_app(load_settings(), store=store)
    try:
        with TestClient(app) as client:
            default_view = client.get("/api/chains").json()
            assert all(
                item["bag_no"] not in drill_bags
                for item in default_view.get("chains", [])
            )

            drill_view = client.get(
                "/api/chains?include_drill=true&include_terminal=true"
            ).json()
            assert {
                item["bag_no"] for item in drill_view.get("chains", [])
            } == drill_bags
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 作用域口径
# ---------------------------------------------------------------------------


def test_scope_filter_excludes_drill_and_includes_it_on_demand():
    """作用域口径单测：袋号前缀 / drill 标记 / source_kind 三条都认。"""
    real = {"bag_no": "BT-2026-0001", "kind": "chain.started"}
    by_prefix = {"bag_no": "DRILL-2026-0001"}
    by_flag = {"bag_no": "BT-2026-0002", "drill": True}
    by_source = {"bag_no": "BT-2026-0003", "source_kind": "drill"}
    by_detail = {"bag_no": "BT-2026-0004", "detail": {"drill": True}}

    records = [real, by_prefix, by_flag, by_source, by_detail]
    assert filter_real_records(records) == [real]
    assert len(filter_real_records(records, include_drill=True)) == 5

    kept, drill = partition_records(records)
    assert kept == [real]
    assert len(drill) == 4

    summary = scope_summary(records)
    assert summary["total"] == 5
    assert summary["real"] == 1
    assert summary["drill"] == 4
    assert "DRILL-2026-0001" in summary["excluded_drill_bags"]
