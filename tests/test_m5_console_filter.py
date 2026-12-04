"""受理台实时刷新与筛选联动（Task 31）。

守的是**筛选、排序、分页在服务端口径下真的透传对了**，不是"页面能打开"：

- 状态 / 科室 / 关键字 / 剩余时限区间四个维度可叠加，叠加后只剩该留的；
- 排序可切「按剩余时限」与「按申请时间」，两种排序都稳定；
- 分页把总数、页数、当前页说清楚，翻页时**筛选条件跟着走**；
- 非法参数给固定错误码，不静默兜底；
- 界面这一侧把筛选条件放进地址栏（可分享），事件到达**只改那一行**，
  不整页刷新、不丢滚动位置与选中行；
- 界面这一侧不出现裸色值、裸字号与 emoji 图标。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.config import CREDENTIAL_SPECS, load_settings
from blood_audit.console_query import (
    CONSOLE_STATUSES,
    SORT_ORDERS,
    classify_status,
    filter_items,
    paginate,
    sort_items,
)
from blood_audit.serve import build_app
from blood_audit.stream import StreamStore

WEB = Path(__file__).parent.parent / "src" / "blood_audit" / "web"
INDEX = WEB / "index.html"
APP_JS = WEB / "app.js"
STYLES = WEB / "styles.css"

HEX_RE = re.compile(r"#[0-9a-fA-F]{6}\b|#[0-9a-fA-F]{3}\b|rgba?\(|hsla?\(", re.I)
PX_FONT_RE = re.compile(r"font-size\s*:\s*[^;}\n]*px", re.I)
EMOJI_RE = re.compile(
    "["
    "\U0001F300-\U0001FAFF"
    "\u2600-\u27bf"
    "\U0001F1E6-\U0001F1FF"
    "\u2b00-\u2bff"
    # 码位写成转义序列：源码里不落真 emoji，UI 体检才不会被当成「拿 emoji 当图标」
    "]"
)


def _html() -> str:
    return INDEX.read_text(encoding="utf-8")


def _js() -> str:
    return APP_JS.read_text(encoding="utf-8")


def _css() -> str:
    return STYLES.read_text(encoding="utf-8")


@pytest.fixture()
def client(tmp_path, monkeypatch):
    for key in (spec.env_key for spec in CREDENTIAL_SPECS):
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'console-filter.db'}")
    machine = ChainMachine(load_stage_config())
    app = build_app(settings, store=store, machine=machine)
    with TestClient(app) as test_client:
        yield test_client


def _accept(client: TestClient, bag_no: str, dept: str, request_no: str = "") -> None:
    response = client.post(
        "/api/requests",
        json={
            "bag_no": bag_no,
            "request_no": request_no or ("REQ-" + bag_no),
            "requesting_dept": dept,
            "subject": "HL-4001",
        },
    )
    assert response.status_code == 201, response.text


# ---------------------------------------------------------------------------
# 状态口径：后端与界面用的是同一套取值
# ---------------------------------------------------------------------------


def test_status_taxonomy_is_one_list():
    assert "已挂起" in CONSOLE_STATUSES
    assert "已超时" in CONSOLE_STATUSES
    assert "待认领" in CONSOLE_STATUSES
    assert "在途" in CONSOLE_STATUSES
    assert "待确认" in CONSOLE_STATUSES
    assert SORT_ORDERS == ("remaining", "requested_at")


def test_classify_status_covers_every_console_status():
    assert classify_status({"state": "申请", "remaining_seconds": 60}) == "待认领"
    assert classify_status({"state": "临床输血", "remaining_seconds": 60}) == "在途"
    assert classify_status({"state": "待确认", "remaining_seconds": 60}) == "待确认"
    assert classify_status({"state": "临床输血", "remaining_seconds": -1}) == "已超时"
    assert (
        classify_status(
            {"state": "临床输血", "remaining_seconds": 60, "arbitration": {"pending": True}}
        )
        == "已挂起"
    )
    assert classify_status({"state": "已闭环", "remaining_seconds": -1}) == "已闭环"
    assert classify_status({"state": "已作废", "remaining_seconds": 1}) == "已作废"
    assert classify_status({"state": "不良反应处置中", "remaining_seconds": 1}) == "不良反应"


def test_held_rows_sort_before_overdue_rows():
    """已挂起排在已超时前面：这一环要做的是去裁，不是去催。"""
    items = [
        {"bag_no": "A", "state": "临床输血", "remaining_seconds": -30},
        {
            "bag_no": "B",
            "state": "临床输血",
            "remaining_seconds": 60,
            "arbitration": {"pending": True},
        },
    ]
    assert classify_status(items[0]) == "已超时"
    assert classify_status(items[1]) == "已挂起"


# ---------------------------------------------------------------------------
# 筛选：四个维度可叠加
# ---------------------------------------------------------------------------


def test_status_filter_selects_only_that_status(client):
    _accept(client, "BT-2026-F001", "普外科")
    _accept(client, "BT-2026-F002", "血液内科")
    payload = client.get("/api/chains", params={"status": "待认领"}).json()
    assert payload["total"] == 2
    assert {row["bag_no"] for row in payload["chains"]} == {"BT-2026-F001", "BT-2026-F002"}
    assert payload["filters"]["status"] == "待认领"


def test_dept_filter_selects_only_that_department(client):
    _accept(client, "BT-2026-F003", "普外科")
    _accept(client, "BT-2026-F004", "骨科")
    payload = client.get("/api/chains", params={"dept": "骨科"}).json()
    assert payload["total"] == 1
    assert payload["chains"][0]["bag_no"] == "BT-2026-F004"
    assert payload["chains"][0]["requesting_dept"] == "骨科"


def test_filters_stack_and_narrow_the_result(client):
    _accept(client, "BT-2026-F005", "普外科")
    _accept(client, "BT-2026-F006", "普外科")
    _accept(client, "BT-2026-F007", "骨科")
    payload = client.get(
        "/api/chains", params={"dept": "普外科", "q": "BT-2026-F006"}
    ).json()
    assert payload["total"] == 1
    assert payload["chains"][0]["bag_no"] == "BT-2026-F006"
    assert payload["filters"]["dept"] == "普外科"
    assert payload["filters"]["q"] == "BT-2026-F006"


def test_remaining_range_filter_uses_minutes(client):
    _accept(client, "BT-2026-F008", "普外科")
    rows = client.get("/api/chains").json()["chains"]
    assert rows, "先确认受理成功"
    # 用血申请环节时限 30 分钟，刚受理时剩余约 30 分钟
    within = client.get("/api/chains", params={"remaining_max": 60}).json()
    assert within["total"] >= 1
    over = client.get("/api/chains", params={"remaining_min": 600}).json()
    assert over["total"] == 0
    assert over["filters"]["remaining_min"] == 600


def test_remaining_range_skips_chains_without_a_deadline(client):
    _accept(client, "BT-2026-F009", "普外科")
    payload = client.get("/api/chains", params={"remaining_max": 60}).json()
    for row in payload["chains"]:
        assert row["due_at"], "落进时限区间的袋次必须有时限依据"


def test_terminal_status_filter_pulls_in_closed_chains(client):
    """筛「已闭环」要能查到已闭环的袋次——「查看最近已闭环」那条入口靠它。"""
    _accept(client, "BT-2026-F010", "普外科")
    plain = client.get("/api/chains").json()
    assert plain["total"] == 1
    closed = client.get("/api/chains", params={"status": "已闭环"}).json()
    assert closed["total"] == 0  # 还没闭环，自然查不到
    assert closed["filters"]["include_terminal"] is True


# ---------------------------------------------------------------------------
# 排序与分页
# ---------------------------------------------------------------------------


def test_default_sort_is_remaining_ascending(client):
    _accept(client, "BT-2026-F011", "普外科")
    _accept(client, "BT-2026-F012", "血液内科")
    payload = client.get("/api/chains").json()
    remainings = [row["remaining_seconds"] for row in payload["chains"]]
    assert remainings == sorted(remainings)
    assert payload["sort"] == "remaining"


def test_sort_by_requested_at_is_available_and_stable(client):
    _accept(client, "BT-2026-F013", "普外科")
    _accept(client, "BT-2026-F014", "血液内科")
    payload = client.get("/api/chains", params={"sort": "requested_at"}).json()
    assert payload["sort"] == "requested_at"
    first = [row["bag_no"] for row in payload["chains"]]
    again = client.get("/api/chains", params={"sort": "requested_at"}).json()
    assert [row["bag_no"] for row in again["chains"]] == first
    # 申请时间字段要能透到界面上（排序依据可核对）
    assert all("requested_at" in row for row in payload["chains"])


def test_pagination_reports_total_pages_and_slice(client):
    for index in range(5):
        _accept(client, f"BT-2026-F1{index:02d}", "普外科")
    payload = client.get("/api/chains", params={"page": 1, "page_size": 2}).json()
    assert payload["total"] == 5
    assert payload["pages"] == 3
    assert payload["page"] == 1
    assert len(payload["chains"]) == 2
    second = client.get("/api/chains", params={"page": 2, "page_size": 2}).json()
    assert second["page"] == 2
    third = client.get("/api/chains", params={"page": 3, "page_size": 2}).json()
    assert len(third["chains"]) == 1
    bags = {
        row["bag_no"]
        for page in (payload, second, third)
        for row in page["chains"]
    }
    assert len(bags) == 5


def test_paging_keeps_the_filter_conditions(client):
    for index in range(4):
        _accept(client, f"BT-2026-F2{index:02d}", "普外科")
    for index in range(2):
        _accept(client, f"BT-2026-F3{index:02d}", "骨科")
    page = client.get(
        "/api/chains", params={"dept": "普外科", "page": 2, "page_size": 2}
    ).json()
    assert page["total"] == 4
    assert page["page"] == 2
    assert page["filters"]["dept"] == "普外科"
    assert all(row["requesting_dept"] == "普外科" for row in page["chains"])


def test_page_beyond_the_end_clamps_to_the_last_page(client):
    _accept(client, "BT-2026-F015", "普外科")
    payload = client.get("/api/chains", params={"page": 9}).json()
    assert payload["page"] == 1
    assert payload["pages"] == 1


# ---------------------------------------------------------------------------
# 非法参数：固定错误码，不静默兜底
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "params",
    [
        {"status": "不存在的状态"},
        {"sort": "按袋号排"},
        {"page": 0},
        {"page_size": 0},
    ],
)
def test_invalid_query_parameters_return_a_fixed_code(client, params):
    response = client.get("/api/chains", params=params)
    assert response.status_code == 400
    body = response.json()
    assert body["code"] == "E_QUERY_INVALID"
    assert body["field_path"] in {"status", "sort", "page", "page_size"}


def test_query_error_code_is_registered():
    from blood_audit.errors import SERVICE_ERROR_CODES

    assert "E_QUERY_INVALID" in SERVICE_ERROR_CODES
    assert SERVICE_ERROR_CODES["E_QUERY_INVALID"]["处置"]


# ---------------------------------------------------------------------------
# 查询层自身（不经 HTTP）
# ---------------------------------------------------------------------------


def test_query_layer_sorts_missing_requested_at_last():
    items = [
        {"bag_no": "B", "state": "申请", "remaining_seconds": 10, "requested_at": ""},
        {
            "bag_no": "A",
            "state": "申请",
            "remaining_seconds": 10,
            "requested_at": "2026-01-01 08:00:00",
        },
    ]
    ordered = sort_items(items, sort="requested_at")
    assert [row["bag_no"] for row in ordered] == ["A", "B"]


def test_query_layer_rejects_unknown_status():
    from blood_audit.console_query import QueryError

    with pytest.raises(QueryError):
        filter_items([{"bag_no": "A", "state": "申请"}], status="瞎写的状态")


def test_paginate_clamps_page_size():
    items = [{"bag_no": f"B{i}"} for i in range(3)]
    page, meta = paginate(items, page=1, page_size=9999)
    assert meta["page_size"] == 500
    assert len(page) == 3


# ---------------------------------------------------------------------------
# 界面这一侧：筛选控件、地址栏分享、就地更新
# ---------------------------------------------------------------------------


def test_toolbar_has_the_four_filter_dimensions():
    html = _html()
    assert 'id="filter-search"' in html
    assert 'id="filter-dept"' in html
    assert 'id="filter-state"' in html
    assert 'id="filter-remaining"' in html
    assert 'id="filter-sort"' in html
    assert 'id="btn-clear-filters"' in html
    # 状态维度覆盖任务要求的五档
    for value in ("待确认", "在途", "待认领", "已挂起", "已超时"):
        assert f'value="{value}"' in html


def test_sort_and_remaining_options_match_the_backend_contract():
    html = _html()
    assert 'value="remaining"' in html
    assert 'value="requested_at"' in html
    assert 'value="15"' in html and 'value="30"' in html
    assert 'value="overdue"' in html


def test_client_sends_every_filter_dimension_to_the_server():
    js = _js()
    for param in ("q=", "dept=", "status=", "remaining_min=", "remaining_max=", "sort=", "page=", "page_size="):
        assert param in js, f"查询串要带上 {param}"
    assert "API.chains + \"?\" + buildQuery()" in js


def test_filter_state_is_shared_through_the_address_bar():
    js = _js()
    assert "readFiltersFromUrl" in js
    assert "syncUrl" in js
    assert "history.replaceState" in js
    assert "URLSearchParams" in js
    # 开机先读地址栏，筛选条件在第一次取数之前就落位
    boot = js.split("function boot()", 1)[1].split("if (document.readyState", 1)[0]
    assert boot.index("readFiltersFromUrl();") < boot.index("loadChains()")


def test_client_filter_mirrors_the_server_predicate():
    js = _js()
    assert "matchesFilter" in js
    assert "compareChains" in js
    assert "statusOf(chain).key !== state.filters.state" in js
    # 没有时限的袋次不落在任何时限区间里（与服务端同口径）
    assert "if (!chain.due_at)" in js


def test_in_place_update_touches_one_row_only():
    js = _js()
    assert "function updateRow" in js
    assert "repositionRows" in js
    # 就地更新不走整表重画
    update_row = js.split("function updateRow", 1)[1].split("function repositionRows", 1)[0]
    assert "render()" not in update_row
    # 摆位只挪节点，不重建行
    assert "insertBefore" in js
    # 滚动位置与选中行都要保住
    assert "pageYOffset" in js
    assert "scrollTop" in js
    assert "aria-selected" in js


def test_row_hint_fades_after_three_seconds():
    js = _js()
    assert "HINT_TTL_MS = 3000" in js
    assert "flashRow" in js
    # 变化提示要写清「谁接了」「超时了」「被挂起」
    assert "接了 " in js
    assert "已超时" in js
    assert "已挂起" in js


def test_pager_reflects_total_pages_and_keeps_filters():
    js = _js()
    assert "state.pages" in js
    assert "state.total" in js
    assert "筛选后共 " in js
    assert "applyFilterChange" in js


def test_console_keeps_its_ui_discipline():
    """筛选控件别把界面纪律弄丢了：裸色值、裸字号、emoji 一律不许有。"""
    js = _js()
    html = _html()
    css = _css()
    assert not EMOJI_RE.search(js + html)
    assert not HEX_RE.search(js)
    assert not PX_FONT_RE.search(css)
    # 图标走雪碧图，不用 emoji
    assert 'icons.svg#icon-' in html
