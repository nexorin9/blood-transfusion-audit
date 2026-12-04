"""受理台主屏（Task 15）：真实数据接线、七列总览表、九环节详情与实时刷新。

守的是**界面与后端对得上**，不是"页面能打开"：

- 主屏真的接 ``/api/chains`` 与 ``/api/chains/{bag_no}``，不是拿假数据撑门面；
- 七列表格每一列都有后端字段对应，缺一列就说明界面上写死了一个字段名；
- 九环节时间线**按配置顺序**渲染：没走到的环节也要占位（否则看不出还差哪一环）；
- 每条判定都能点回原始记录的坐标（投递表行号 + 字段名 / FHIR 资源 id + 字段路径）；
- 事件到达只改对应那一行，**不整页刷新**；
- 组件层没有裸色值与 px 字号，也没有 emoji 图标；
- 界面拿到的数据里**没有**患者姓名与住院号。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.config import CREDENTIAL_SPECS, load_settings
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
    "]"
)


def _html() -> str:
    return INDEX.read_text(encoding="utf-8")


def _js() -> str:
    return APP_JS.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# 页面结构与数据接线
# ---------------------------------------------------------------------------


def test_console_page_loads_the_client_app():
    html = _html()
    assert '<script src="app.js"></script>' in html
    # 总览表、详情时间线、原文依据、告警四块都在
    assert 'id="chain-rows"' in html
    assert 'id="timeline"' in html
    assert 'id="anchors"' in html
    assert 'id="alerts"' in html


def test_client_binds_to_the_real_api_endpoints():
    js = _js()
    assert '"/api/chains"' in js
    assert '"/api/chains/"' in js
    assert '"/api/stages"' in js
    assert '"/events/stream"' in js
    # 取数失败要落到错态面板，不是静默空表
    assert "showError" in js and "setView(\"error\")" in js


def test_overview_table_columns_all_map_to_backend_fields():
    """七列每一列都要有后端字段对应——界面上写死的字段名就是隐患。"""
    js = _js()
    header = _html().split("<thead>", 1)[1].split("</thead>", 1)[0]
    assert header.count("<th ") == 7
    for column in ("袋号", "申请单号", "当前环节", "责任人", "剩余时限", "状态", "动作"):
        assert column in header
    for field in (
        "bag_no",
        "request_no",
        "stage",
        "responsible",
        "remaining_seconds",
        "state",
    ):
        assert field in js, f"界面上应当消费后端字段 {field}"


def test_detail_drawer_renders_nine_stages_in_config_order():
    """时间线按**配置顺序**渲染九环节，没走到的环节也要占位。"""
    js = _js()
    assert "state.stages" in js
    # 未走到的环节走 is-pending 分支（占位），不是把走过的几个拼一拼
    assert "is-pending" in js
    assert "timeline__stage" in js
    assert "buildTimelineItem" in js


def test_source_anchor_rows_point_back_to_the_original_record():
    """每条判定旁要给「原文依据」入口：投递表行号 + 字段名 / 资源 id + 字段路径。"""
    js = _js()
    assert "source_anchor" in js
    assert "source_row" in js
    assert "field_path" in js
    assert "anchors__toggle" in js


def test_live_events_update_the_row_in_place_without_reloading():
    js = _js()
    assert "EventSource" in js
    assert "updateRow" in js
    assert "replaceChild" in js  # 只换那一行
    # 整页刷新会把滚动位置与选中行弄丢，明确禁止
    assert "location.reload" not in js
    assert "document.location" not in js


def test_client_subscribes_to_every_event_kind():
    js = _js()
    for kind in (
        "request.accepted",
        "stage.advanced",
        "missed.ring",
        "sentinel.triggered",
        "sentinel.escalation",
        "writeback.result",
    ):
        assert kind in js, f"界面没有订阅事件 {kind}"


# ---------------------------------------------------------------------------
# 令牌纪律与图标
# ---------------------------------------------------------------------------


def test_client_has_no_bare_color_or_px_font_size():
    text = _js()
    for lineno, line in enumerate(text.splitlines(), 1):
        code = line.split("//")[0]
        assert not HEX_RE.search(code), f"app.js:{lineno} 出现裸色值：{line.strip()}"
    assert not PX_FONT_RE.search(text)


def test_no_emoji_used_as_icon():
    for path in (INDEX, APP_JS, STYLES):
        text = path.read_text(encoding="utf-8")
        assert not EMOJI_RE.search(text), f"{path.name} 出现 emoji 图标"


def test_icons_referenced_by_the_client_exist_in_the_sprite():
    sprite = (WEB / "icons.svg").read_text(encoding="utf-8")
    # 客户端用 icon("icon-xxx") 拼雪碧图引用，因此按图标名逐个核对
    referenced = set(re.findall(r'"(icon-[\w-]+)"', _js()))
    assert referenced, "客户端应当引用本地图标雪碧图"
    for name in referenced:
        assert f'id="{name}"' in sprite, f"雪碧图里没有 {name}"


# ---------------------------------------------------------------------------
# 与真实后端对接
# ---------------------------------------------------------------------------


@pytest.fixture()
def client(tmp_path, monkeypatch):
    for key in (spec.env_key for spec in CREDENTIAL_SPECS):
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'console.db'}")
    machine = ChainMachine(load_stage_config())
    app = build_app(settings, store=store, machine=machine)
    with TestClient(app) as test_client:
        yield test_client


def test_stage_config_endpoint_returns_the_nine_stages_in_order(client):
    payload = client.get("/api/stages").json()
    stages = payload["stages"]
    assert len(stages) == 9
    assert [spec["seq"] for spec in stages] == list(range(1, 10))
    assert [spec["stage"] for spec in stages][:3] == ["用血申请", "输血治疗知情同意", "适应证判断"]
    assert stages[-1]["stage"] == "临床用血审核"
    # 界面要靠它渲染时限与责任方
    assert stages[0]["deadline_minutes"] > 0
    assert stages[0]["role"]
    assert payload["version"]


def test_service_serves_the_design_token_file(client):
    """受理台挂在 /console/ 下，令牌必须从站点根取得到，否则页面会退化成默认样式。"""
    response = client.get("/tokens.css")
    assert response.status_code == 200
    assert "--color-primary" in response.text
    assert response.headers["content-type"].startswith("text/css")


def test_console_index_is_served_under_console_path(client):
    response = client.get("/console/")
    assert response.status_code == 200
    assert "在途袋次" in response.text
    assert 'src="app.js"' in response.text


def test_accepted_bag_is_visible_to_the_overview_table(client):
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0701",
            "request_no": "REQ-2026-0701",
            "requesting_dept": "普外科",
            "abo": "O",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "HL-4001",
        },
    )
    listing = client.get("/api/chains").json()
    row = listing["chains"][0]
    assert row["bag_no"] == "BT-2026-0701"
    assert row["request_no"] == "REQ-2026-0701"
    assert row["requesting_dept"] == "普外科"
    assert row["stage"] == "用血申请"
    assert row["responsible"]


def test_detail_carries_stage_anchors_and_never_patient_identifiers(client):
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0702",
            "request_no": "REQ-2026-0702",
            "requesting_dept": "血液内科",
            "admission_no": "0009988776",
            "subject": "HL-4001",
        },
    )
    detail = client.get("/api/chains/BT-2026-0702").json()
    assert detail["stages"], "详情要带上环节点，时间线才有内容"
    assert detail["stages"][0]["source_anchor"], "每个环节点要带原文锚点"
    body = client.get("/api/chains/BT-2026-0702").text
    # 住院号只在受理瞬间算哈希，界面上拿不到原值
    assert "0009988776" not in body
    assert "8776-" in body
