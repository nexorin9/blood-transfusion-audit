"""M7 EMR 写回客户端：字段规范、幂等键与请求可追溯。

写回 EMR 是本产品「改变真实业务状态」的落点，所以这一层的每一条口径都要
能被断言：

* **写回成功落目标资源 id**——「已回写」不是一句话，是对端那条记录的 id；
* **同键重复提交只产生一份记录**——床旁重复回传、常驻巡检重复触发都归到
  同一个幂等键上；
* **写回体不含姓名与住院号**——连 ``patient_ref`` 都不带；
* **写回范围**——只写业务记录与结论，不写诊断与治疗建议；
* **请求可追溯**——请求体哈希、响应码、目标资源 id、发起时间四项齐全。
"""

from __future__ import annotations

import json
from datetime import datetime

import pytest
from outbound_stub import StubServer, recorded_requests, reset_requests

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.outbound import Deliverer, HttpOutboundTransport
from blood_audit.writeback.emr import (
    ADVERSE_EVENT_SPEC,
    EMR_WRITEBACK_PATH,
    FORBIDDEN_PAYLOAD_KEYS,
    POST_MANAGEMENT_SPEC,
    RECORD_KIND_ADVERSE,
    RECORD_KIND_POST,
    WRITEBACK_ERROR_CODES,
    WRITEBACK_TYPE_ADVERSE,
    WRITEBACK_TYPE_POST,
    EmrWritebackClient,
    WritebackScopeError,
    WritebackSpecError,
    assert_writeback_scope,
    build_payload,
    idempotency_key_for,
    payload_hash,
    spec_for,
    spec_table,
)

NOW = datetime(2026, 3, 1, 14, 0)

BASE_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0701",
    "request_no": "BL-2026-0701",
    "requesting_dept": "普外科",
    "priority": "常规",
    "request_at": "2026-03-01 08:00",
    "consent_signed_at": "2026-03-01 08:20",
    "consent_signed_by": "S-0431",
    "indication_approved_at": "2026-03-01 08:40",
    "indication_approved_by": "S-0431",
    "crossmatch_result": "相合",
    "issued_at": "2026-03-01 09:10",
    "issued_by": "T-0001",
    "procedure_started_at": "2026-03-01 10:20",
    "procedure_ended_at": "2026-03-01 11:50",
    "post_management_at": "2026-03-01 13:05",
    "post_management_by": "N-0233",
}


def make_chain(*, with_stages: bool = True, **overrides):
    """造一条统一袋链（字段形态与三种取数形态归一后的结构一致）。

    ``with_stages=True``（默认）时把链一路推进到**输后管理**——写回是走到
    这一环才发生的，链上没有环节时间线的链根本不该被写回。
    """
    raw = dict(BASE_FIELDS)
    for key, value in overrides.items():
        if value is None:
            raw.pop(key, None)
        else:
            raw[key] = value
    chain = normalize_chain(raw, source_row=42, source_kind="bedside_delivery")
    if with_stages:
        machine = ChainMachine(load_stage_config())
        machine.start(chain, at=NOW, subject="S-0431")
        for seq in range(2, 9):
            machine.advance(chain, seq, at=NOW, subject="S-0431")
    return chain


@pytest.fixture(scope="module")
def stub():
    with StubServer() as server:
        yield server


@pytest.fixture()
def client(stub):
    """写回客户端：地址与令牌从环境变量读（这里用替身地址）。"""
    return EmrWritebackClient.from_env(
        Deliverer(HttpOutboundTransport()),
        env={
            "EMR_BASE_URL": stub.base_url,
            "EMR_API_TOKEN": "test-token",
        },
    )


# ---------------------------------------------------------------------------
# 写回成功：目标资源 id 落账
# ---------------------------------------------------------------------------


def test_successful_writeback_records_the_target_resource_id(client, stub) -> None:
    """写回成功 → 落对端那条记录的 id（不是一句「写成功了」）。"""
    reset_requests()
    chain = make_chain()

    result = client.write(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert result.ok is True
    assert result.written is True
    assert result.target_resource_id == "EMR-REC-0001"
    assert result.trace.status_code == 200
    assert len(recorded_requests()) == 1
    assert recorded_requests()[0]["path"] == EMR_WRITEBACK_PATH


def test_the_request_really_carries_the_idempotency_key_header(client) -> None:
    """幂等键进请求头——对端据此判重。"""
    reset_requests()
    chain = make_chain()

    request = client.build_request(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert request.headers["Idempotency-Key"] == f"{chain.bag_no}:post-management"
    assert request.headers["Authorization"] == "Bearer test-token"
    assert request.method == "POST"
    assert request.url.endswith(EMR_WRITEBACK_PATH)
    # 可追溯视图里凭据头是掩掉的（留痕不落令牌）
    assert request.to_dict()["headers"]["Authorization"] == "***"


# ---------------------------------------------------------------------------
# 幂等：同键重复提交只产生一份记录
# ---------------------------------------------------------------------------


def test_same_idempotency_key_produces_only_one_record(client) -> None:
    """同一袋同一类型重复提交 → 对端只多出**一份**记录。"""
    reset_requests()
    chain = make_chain()

    first = client.write(chain, WRITEBACK_TYPE_POST, at=NOW)
    second = client.write(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert first.written is True
    assert second.written is True
    assert second.deduplicated is True
    assert second.target_resource_id == first.target_resource_id
    # 只发出过一次请求：对端不会多出第二份记录
    assert len(recorded_requests()) == 1
    assert client.stats()["deduplicated"] == 1


def test_the_two_writeback_types_use_different_idempotency_keys() -> None:
    """输后管理与不良反应是**两条记录**，幂等键不能撞。"""
    chain = make_chain()
    post_key = idempotency_key_for(chain.bag_no, WRITEBACK_TYPE_POST)
    adverse_key = idempotency_key_for(chain.bag_no, WRITEBACK_TYPE_ADVERSE)

    assert post_key != adverse_key
    assert post_key == f"{chain.bag_no}:post-management"
    assert adverse_key == f"{chain.bag_no}:adverse-event"
    # 键要进 HTTP 请求头，只能是 ASCII
    assert post_key.isascii() and adverse_key.isascii()


def test_a_non_ascii_bag_number_still_yields_a_stable_ascii_key() -> None:
    """袋号带中文/空格 → 幂等键折成 ASCII，但**同一袋号永远同一个键**。

    袋号格式不统一是现场常态；中文袋号直接进请求头会把报文编码打断，
    报文根本发不出去。折成哈希后 16 位后仍稳定且唯一。
    """
    first = idempotency_key_for("血袋 2026-0701", WRITEBACK_TYPE_POST)
    again = idempotency_key_for("血袋 2026-0701", WRITEBACK_TYPE_POST)
    other = idempotency_key_for("血袋 2026-0702", WRITEBACK_TYPE_POST)

    assert first.isascii()
    assert first == again
    assert first != other
    assert first.endswith(":post-management")


def test_a_non_ascii_token_fails_visibly_instead_of_crashing() -> None:
    """令牌含非 ASCII → 折成**看得见的失败**，不当成未捕获异常崩掉。"""
    client = EmrWritebackClient(
        Deliverer(HttpOutboundTransport()),
        base_url="http://emr.internal",
        token="院内令牌占位",
    )
    chain = make_chain()

    result = client.write_or_report(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert result.written is False
    assert result.code == "E_WRITEBACK_CREDENTIAL_INVALID"
    assert "非 ASCII" in result.reason


def test_a_failed_writeback_can_be_retried(client, stub) -> None:
    """上一次失败**不拦**重试——失败要能重试（退避是队列的活）。"""
    reset_requests()
    failing = EmrWritebackClient.from_env(
        Deliverer(HttpOutboundTransport()),
        env={"EMR_BASE_URL": f"{stub.base_url}/server-error", "EMR_API_TOKEN": "t"},
    )
    chain = make_chain()

    first = failing.write(chain, WRITEBACK_TYPE_POST, at=NOW)
    assert first.written is False

    ok_client = EmrWritebackClient.from_env(
        Deliverer(HttpOutboundTransport()),
        env={"EMR_BASE_URL": stub.base_url, "EMR_API_TOKEN": "t"},
    )
    second = ok_client.write(chain, WRITEBACK_TYPE_POST, at=NOW)
    assert second.written is True
    assert second.deduplicated is False


def test_server_side_duplicate_counts_as_written(client, stub) -> None:
    """对端回 409（幂等键已存在）→ 按**已写回**处理，链才能闭环。"""
    reset_requests()
    dup = EmrWritebackClient.from_env(
        Deliverer(HttpOutboundTransport()),
        env={"EMR_BASE_URL": f"{stub.base_url}/duplicate", "EMR_API_TOKEN": "t"},
    )
    chain = make_chain()

    result = dup.write(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert result.ok is False
    assert result.written is True
    assert result.code == "E_OUTBOUND_DUPLICATE"


# ---------------------------------------------------------------------------
# 写回范围：只写业务记录与结论
# ---------------------------------------------------------------------------


def test_writeback_body_carries_no_patient_identifier(client) -> None:
    """写回体里没有患者姓名与住院号——连 patient_ref 都不带。"""
    reset_requests()
    chain = make_chain()
    chain.patient_ref = "4567-9f2ab1c4d8e"
    chain.fields["_patient_name"] = "张某某"
    chain.fields["_admission_no"] = "ZY202601000123"

    payload = client.build_payload(chain, WRITEBACK_TYPE_POST, at=NOW)
    text = json.dumps(payload, ensure_ascii=False)

    assert "patient_ref" not in payload
    assert "4567" not in text
    assert "9f2ab1c4d8e" not in text
    assert "张某某" not in text
    assert "ZY202601000123" not in text
    # 业务事实照样在
    assert payload["bag_no"] == chain.bag_no
    assert payload["request_no"] == "BL-2026-0701"


def test_observation_entries_drop_the_patient_ref(client) -> None:
    """输中观察条目不带脱敏标识——观察段自带的 patient_ref 也不带。"""
    from blood_audit.models import Observation

    chain = make_chain()
    chain.observations.append(
        Observation(
            item="体温",
            value="36.8",
            observed_at=NOW,
            recorder="N-0233",
            source_row=17,
            patient_ref="4567-9f2ab1c4d8e",
        )
    )

    payload = client.build_payload(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert payload["observations"][0]["observation_item"] == "体温"
    assert "patient_ref" not in payload["observations"][0]
    assert "9f2ab1c4d8e" not in json.dumps(payload, ensure_ascii=False)


def test_diagnosis_or_treatment_fields_are_refused() -> None:
    """写回范围：诊断/治疗建议这类键**一律拒发**。"""
    payload = {
        "bag_no": "BT-2026-0701",
        "diagnosis": "急性失血性贫血",
    }

    with pytest.raises(WritebackScopeError) as excinfo:
        assert_writeback_scope(payload, writeback_type=WRITEBACK_TYPE_POST)

    assert excinfo.value.code == "E_WRITEBACK_SCOPE_VIOLATION"
    assert "diagnosis" in excinfo.value.field_path
    assert "诊断" in FORBIDDEN_PAYLOAD_KEYS
    assert "治疗建议" in FORBIDDEN_PAYLOAD_KEYS


def test_a_patient_ref_value_in_the_body_is_refused() -> None:
    """患者标识的**原值**混进报文也要拦（不只拦键名）。"""
    payload = {"bag_no": "BT-2026-0701", "note": "4567-9f2ab1c4d8e"}

    with pytest.raises(WritebackScopeError) as excinfo:
        assert_writeback_scope(
            payload, writeback_type=WRITEBACK_TYPE_POST, patient_refs=["4567-9f2ab1c4d8e"]
        )

    assert excinfo.value.code == "E_WRITEBACK_SCOPE_VIOLATION"


def test_the_built_body_never_contains_a_forbidden_key() -> None:
    """生成出来的报文自己就干净（不是靠事后过滤）。"""
    chain = make_chain()
    for writeback_type in (WRITEBACK_TYPE_POST, WRITEBACK_TYPE_ADVERSE):
        payload = build_payload(chain, writeback_type, at=NOW)
        assert not (set(payload) & FORBIDDEN_PAYLOAD_KEYS)


# ---------------------------------------------------------------------------
# 字段规范：键位定死、缺字段即拒
# ---------------------------------------------------------------------------


def test_the_field_spec_fixes_the_keys_of_both_record_kinds() -> None:
    """两种写回类型的**键位是定的**：规范里的键，报文里一定有。"""
    chain = make_chain()
    for spec in (POST_MANAGEMENT_SPEC, ADVERSE_EVENT_SPEC):
        payload = build_payload(chain, spec.writeback_type, at=NOW)
        assert set(payload) == set(spec.field_names())
        assert payload["record_kind"] == spec.record_kind
        assert payload["writeback_type"] == spec.writeback_type
        assert payload["closed"] is False


def test_the_adverse_record_carries_the_adverse_block() -> None:
    """不良反应记录带处置块，且**取代**输后管理记录（两类不并列）。"""
    chain = make_chain()
    chain.fields["adverse_event_type"] = "发热"
    chain.fields["adverse_event_at"] = "2026-03-01 12:00"
    chain.fields["adverse_event_measures"] = "停止输血、对症处理"
    chain.fields["adverse_event_outcome"] = "好转"

    payload = build_payload(chain, WRITEBACK_TYPE_ADVERSE, at=NOW)

    assert payload["record_kind"] == RECORD_KIND_ADVERSE
    assert payload["adverse_event"]["event_type"] == "发热"
    assert payload["adverse_event"]["disposition_measure"] == "停止输血、对症处理"
    assert payload["adverse_event"]["outcome"] == "好转"
    # 输后管理记录里没有不良反应块——两类不是同一条
    assert "adverse_event" not in POST_MANAGEMENT_SPEC.field_names()


def test_a_missing_required_field_is_refused_with_its_field_path() -> None:
    """缺必填字段 → 报错点名**字段路径**，不是一句「导入失败」。"""
    chain = make_chain(request_no=None)

    with pytest.raises(WritebackSpecError) as excinfo:
        build_payload(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert excinfo.value.code == "E_WRITEBACK_FIELD_MISSING"
    assert excinfo.value.field_path == "request_no"
    assert "用血申请单号" in str(excinfo.value)
    assert excinfo.value.code in WRITEBACK_ERROR_CODES


def test_an_unknown_writeback_type_is_refused() -> None:
    """写回类型不认识 → 报错，不静默降级成输后管理。"""
    chain = make_chain()

    with pytest.raises(WritebackSpecError) as excinfo:
        build_payload(chain, "随便什么记录", at=NOW)

    assert excinfo.value.code == "E_WRITEBACK_TYPE_UNKNOWN"
    with pytest.raises(WritebackSpecError):
        idempotency_key_for(chain.bag_no, "随便什么记录")


def test_the_spec_table_is_exported_for_the_docs() -> None:
    """字段规范可导出（README 与审核底稿引用同一份）。"""
    table = spec_table()
    kinds = {item["record_kind"] for item in table}
    assert kinds == {RECORD_KIND_POST, RECORD_KIND_ADVERSE}
    for item in table:
        assert item["fields"], "字段规范不能是空的"
        assert all(field["label"] for field in item["fields"])
    assert spec_for(WRITEBACK_TYPE_POST) is POST_MANAGEMENT_SPEC


# ---------------------------------------------------------------------------
# 请求可追溯
# ---------------------------------------------------------------------------


def test_the_trace_keeps_hash_status_resource_id_and_start_time(client) -> None:
    """每次写回都留四项凭据：请求体哈希、响应码、目标资源 id、发起时间。"""
    reset_requests()
    chain = make_chain()

    result = client.write(chain, WRITEBACK_TYPE_POST, at=NOW)

    trace = result.trace
    assert trace.request_body_hash.startswith("sha256:")
    assert len(trace.request_body_hash) == len("sha256:") + 64
    assert trace.status_code == 200
    assert trace.target_resource_id == "EMR-REC-0001"
    assert trace.started_at <= trace.finished_at
    assert trace.idempotency_key == f"{chain.bag_no}:post-management"
    assert trace.request_id
    # 留痕可导出（对账与审核底稿读它）
    row = trace.to_dict()
    assert row["request_body_hash"] == trace.request_body_hash
    assert row["target_resource_id"] == "EMR-REC-0001"


def test_the_request_body_hash_is_stable_and_key_order_independent() -> None:
    """同一份报文永远同一个哈希；对端重排字段也不变。"""
    chain = make_chain()
    payload = build_payload(chain, WRITEBACK_TYPE_POST, at=NOW)
    shuffled = dict(reversed(list(payload.items())))

    assert payload_hash(payload) == payload_hash(shuffled)
    assert payload_hash(payload) == payload_hash(
        build_payload(chain, WRITEBACK_TYPE_POST, at=NOW)
    )


def test_the_trace_ledger_is_append_only(client) -> None:
    """留痕只增不改（对账靠它，复核靠它）。"""
    reset_requests()
    chain = make_chain()
    client.write(chain, WRITEBACK_TYPE_POST, at=NOW)
    before = client.traces()

    client.write(chain, WRITEBACK_TYPE_ADVERSE, at=NOW)
    after = client.traces()

    assert len(after) == len(before) + 1
    assert after[: len(before)] == before


# ---------------------------------------------------------------------------
# 凭据与接线
# ---------------------------------------------------------------------------


def test_credentials_come_from_the_environment() -> None:
    """凭据只从环境变量读：没配就不是「写成功了」，是看得见的失败。"""
    deliverer = Deliverer(HttpOutboundTransport())

    configured = EmrWritebackClient.from_env(
        deliverer,
        env={"EMR_BASE_URL": "http://emr.internal", "EMR_API_TOKEN": "tok-123"},
    )
    assert configured.configured is True
    assert configured.base_url == "http://emr.internal"
    assert configured.url() == f"http://emr.internal{EMR_WRITEBACK_PATH}"

    missing = EmrWritebackClient.from_env(deliverer, env={})
    assert missing.configured is False


def test_an_unconfigured_client_fails_visibly_instead_of_skipping() -> None:
    """写回地址没配 → 失败并说清为什么，链因此进不了已闭环。"""
    client = EmrWritebackClient(Deliverer(HttpOutboundTransport()))
    chain = make_chain()

    result = client.write(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert result.written is False
    assert result.code == "E_OUTBOUND_NOT_CONFIGURED"
    assert "未配置" in result.reason


def test_the_wiring_layer_shares_the_same_field_spec(stub) -> None:
    """接线层与写回客户端**同一份**报文——两边不会各写各的。"""
    from blood_audit.routing import Dispatcher, default_registry, load_route_table
    from blood_audit.wiring import ChainWiring

    registry = default_registry()
    wiring = ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        emr_base_url=stub.base_url,
        emr_token="test-token",
    )
    chain = make_chain()

    body = wiring.build_writeback_body(chain, WRITEBACK_TYPE_POST, at=NOW)
    direct = build_payload(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert body == direct
    assert set(body) == set(POST_MANAGEMENT_SPEC.field_names())


def test_a_broken_chain_fails_the_writeback_instead_of_raising(stub) -> None:
    """报文不合规 → 折成一次**看得见的失败**，链因此进不了已闭环。"""
    from blood_audit.routing import Dispatcher, default_registry, load_route_table
    from blood_audit.wiring import ChainWiring

    registry = default_registry()
    wiring = ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        emr_base_url=stub.base_url,
        emr_token="test-token",
    )
    chain = make_chain(request_no=None)

    result = wiring.writeback_client.write_or_report(chain, WRITEBACK_TYPE_POST, at=NOW)

    assert result.written is False
    assert result.code == "E_WRITEBACK_FIELD_MISSING"
    assert "request_no" in result.reason
