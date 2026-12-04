"""竖切回归：床旁投递表 → 统一袋链 → 首条判定 → 可核对产物。

断言的是**可核对的产物**，不是"函数没报错"：袋号归一、原文锚点行号、生僻字
解码、脏值问题码、硬失败路径，两次运行结果一致。
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from blood_audit.cli import replay
from blood_audit.errors import DecodeError
from blood_audit.ingest import build_chains, decode_bytes, normalize_bag_no

FIXTURES = Path(__file__).parent / "fixtures"
DIRTY = FIXTURES / "bedside_delivery_dirty.csv"
UNDECODABLE = FIXTURES / "undecodable_delivery.csv"


def test_bag_no_normalization_merges_spellings():
    assert normalize_bag_no("BT-2026-0001") == "BT-2026-0001"
    assert normalize_bag_no("bt20260002") == "BT-2026-0002"
    assert normalize_bag_no("  BT 2026 0003 ") == "BT-2026-0003"
    # 缺年份的短号不猜年份，不与长号合并
    assert normalize_bag_no("0004") == "0004"


def test_decodes_gb18030_with_rare_characters():
    text, encoding = decode_bytes(DIRTY)
    assert encoding == "gb18030"
    assert "㑇护士" in text
    assert "㵘护师" in text


def test_merges_rows_into_chains_and_flags_dirty_values():
    chains, table = build_chains(DIRTY)
    by_no = {chain.bag_no: chain for chain in chains}

    assert len(chains) == 10
    assert table.missing_columns == ["适应证判断签字", "适应证判断时间"]

    # 同一袋号两种写法合并成一条链
    merged = by_no["BT-2026-0005"]
    assert merged.bag_no_raw == ["BT-2026-0005", "bt 2026 0005"]
    assert merged.source_rows == [12, 13, 14]

    # 脏值各归各类，不静默丢
    codes_0006 = {i.code for i in by_no["0006"].issues}
    assert "E_VALUE_EMPTY" in codes_0006
    assert "E_ROW_EXTRA_FIELDS" in codes_0006

    codes_0007 = {i.code for i in by_no["0007"].issues}
    assert "E_VALUE_FORMAT" in codes_0007
    assert by_no["0007"].fields_raw["issued_at"] == "2026/1/3 14:00"
    assert by_no["0007"].fields.get("issued_at") is None  # 不静默纠正


def test_first_verdict_points_back_to_source_row():
    chains, _ = build_chains(DIRTY)
    target = [c for c in chains if c.bag_no == "BT-2026-0003"][0]
    assert target.field_rows["consent_signed_at"] == 9

    out_dir = Path(__file__).parent.parent / "out"
    summary = replay(DIRTY, out_dir)

    with (out_dir / "verdicts.csv").open(encoding="utf-8-sig") as handle:
        rows = list(csv.DictReader(handle))

    # 目标袋次：同意签署晚于输血开始 → 环节顺序颠倒，锚点指回第 9 行
    target_rows = [row for row in rows if row["bag_no"] == "BT-2026-0003"]
    assert len(target_rows) == 1
    row = target_rows[0]
    assert row["verdict"] == "环节顺序颠倒"
    assert row["stage"] == "输血治疗知情同意"
    assert row["source_row"] == "9"
    assert "第 9 行" in row["basis_anchor"]
    assert "知情同意签署时间" in row["basis_anchor"]

    # 判定内核（第 9 条任务）现在查的是**九环节齐备性**，不再只查一条 R5：
    # 这张脏表里 7 袋的床旁观察缺「血压」那一项、1 袋配血结果空着却继续往
    # 下走，各自被报到；0007 的发血时间值脏（2026/1/3 14:00）判不了，转人工
    # （拒判），不硬判。每条判定都必须点得回原始行号。
    assert summary["bags"] == 10
    assert summary["verdicts"] == 9
    assert summary["refusals"] == 1
    for item in rows:
        assert item["source_row"].isdigit()
        assert "投递表第" in item["basis_anchor"]

    with (out_dir / "refusals.csv").open(encoding="utf-8-sig") as handle:
        refusals = list(csv.DictReader(handle))
    assert len(refusals) == 1
    assert refusals[0]["bag_no"] == "0007"
    assert refusals[0]["reason_class"] == "字段缺失"

    payload = json.loads((out_dir / "chain.json").read_text(encoding="utf-8"))
    assert payload["summary"]["bags"] == 10
    # 每条判定都带规则号：顺序颠倒那一条是 R5
    by_bag = {item["bag_no"]: item for item in payload["verdicts"]}
    assert by_bag["BT-2026-0003"]["rule_id"] == "R5"
    assert by_bag["BT-2026-0001"]["rule_id"] == "R1"


def test_replay_is_deterministic():
    out_dir = Path(__file__).parent.parent / "out"
    first = replay(DIRTY, out_dir)
    second = replay(DIRTY, out_dir)
    assert first == second


def test_undecodable_file_raises_with_field_path_and_value():
    with pytest.raises(DecodeError) as excinfo:
        decode_bytes(UNDECODABLE)
    error = excinfo.value
    assert error.code == "E_DECODE"
    assert error.field_path.startswith("file.bytes[")
    assert error.value  # 值回显不能为空
    assert error.target_type == "bedside_delivery_table"
