"""pytest 全局配置。

金标准集有 70+ 例，逐例跑一遍需要点时间；现场复核时只想回看**某一例**时用：

    pytest tests/test_gold_fixtures.py --gold-case-id GOLD-0029 -v
"""

from __future__ import annotations


def pytest_addoption(parser) -> None:
    parser.addoption(
        "--gold-case-id",
        action="store",
        default=None,
        help="只回放金标准集中的某一例（case_id，如 GOLD-0029）；不给则全跑",
    )
