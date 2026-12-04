"""M2 取数适配层：三种形态 → 同一个袋链。

这一层的全部价值就一句话：**同一袋血，从正式接口来、从只读视图来、从床旁投递
表来，落下来的袋链必须逐字段相等**。字段名长得完全不一样（FHIR 是嵌套资源 +
扩展，视图是一行扁平的列，投递表是中文表头），值是一样的。

所以本文件断言两件事：

* **conformance**：同一份样例数据走三条路，``fields`` 与各环节视图逐字段相等，
  观察条目逐条相等（``tests/fixtures/adapters/`` 下三个样例是同一批袋次）；
* **失败路径**：每种形态的每条失败路径都返回**固定错误码**，且错误里带
  字段路径与值回显——现场拿到的是「该找谁、缺什么」，不是一句「导入失败」。

另有一条切换纪律：正式接口不可达时降级到床旁投递，链上标「降级中」，恢复后
自动回切（:mod:`blood_audit.ingest.mode_switch`）。
"""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest
from sqlalchemy import create_engine, text

from blood_audit.errors import INGEST_ERROR_CODES, IngestError
from blood_audit.ingest.base import ChannelState
from blood_audit.ingest.file_adapter import build_chains, read_delivery_table
from blood_audit.ingest.fhir_adapter import (
    FhirAdapter,
    FhirConfig,
    HttpResponse,
    build_chains_from_resources,
)
from blood_audit.ingest.mode_switch import IngestRouter
from blood_audit.ingest.normalize import FHIR_EXTENSION_BASE
from blood_audit.ingest.sql_adapter import (
    SqlAdapter,
    SqlConfig,
    assert_read_only_statement,
    load_mapping,
)

FIXTURES = Path(__file__).parent / "fixtures" / "adapters"
DELIVERY_CSV = FIXTURES / "sample_delivery.csv"
DELIVERY_XLSX = FIXTURES / "sample_delivery.xlsx"
BUNDLE = FIXTURES / "sample_bundle.json"
VIEWS_SQL = FIXTURES / "sample_views.sql"

BAG_NOS = ("BT-2026-0101", "BT-2026-0102", "BT-2026-0103")


# ---------------------------------------------------------------------------
# 测试替身（与生产走同一个协议）
# ---------------------------------------------------------------------------


class FakeTransport:
    """FHIR 出站替身：按状态码或异常回话，行为与真实 httpx 一致。"""

    def __init__(self, *, status: int = 200, payload=None, text: str = "", raises=None):
        self.status = status
        self.payload = payload
        self.text = text
        self.raises = raises
        self.calls: list[str] = []

    def get(self, url, *, params=None, headers=None, timeout=10.0):
        self.calls.append(url)
        if self.raises is not None:
            raise self.raises
        return HttpResponse(status_code=self.status, payload=self.payload, text=self.text)


class PermissionDeniedEngine:
    """只读账号被拒的替身引擎（模拟 DBAPI 的授权错误）。"""

    def connect(self):
        raise RuntimeError("Access denied for user 'blood_ro' (SQLSTATE 42501)")


def _bundle_payload() -> dict:
    return json.loads(BUNDLE.read_text(encoding="utf-8"))


def _fhir_chains() -> list:
    resources = [entry["resource"] for entry in _bundle_payload()["entry"]]
    return build_chains_from_resources(resources)


def _sql_engine(sql: str | None = None) -> object:
    engine = create_engine("sqlite://")
    script = sql if sql is not None else VIEWS_SQL.read_text(encoding="utf-8")
    with engine.connect() as connection:
        for statement in script.split(";"):
            if statement.strip():
                connection.execute(text(statement))
        connection.commit()
    return engine


def _sql_chains(engine: object | None = None) -> list:
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"),
        mapping=load_mapping(),
        engine=engine if engine is not None else _sql_engine(),
    )
    return adapter.fetch()


def _delivery_chains(path: Path = DELIVERY_CSV) -> list:
    chains, _ = build_chains(path)
    return chains


def _by_bag(chains: list) -> dict:
    return {chain.bag_no: chain for chain in chains}


# ---------------------------------------------------------------------------
# conformance：三种形态逐字段相等
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bag_no", BAG_NOS)
def test_three_ingest_shapes_produce_field_by_field_equal_chains(bag_no):
    """同一袋血，三条取数路径 → 逐字段相等的袋链。"""
    from_csv = _by_bag(_delivery_chains())[bag_no]
    from_xlsx = _by_bag(_delivery_chains(DELIVERY_XLSX))[bag_no]
    from_fhir = _by_bag(_fhir_chains())[bag_no]
    from_sql = _by_bag(_sql_chains())[bag_no]

    shapes = {
        "csv": from_csv,
        "xlsx": from_xlsx,
        "fhir": from_fhir,
        "sql": from_sql,
    }
    for name, chain in shapes.items():
        assert chain.bag_no == bag_no, f"{name} 的袋号不对"
        assert chain.fields == from_csv.fields, f"{name} 与床旁投递表的袋链字段不相等"
        for view in ("bag", "request", "consent", "indication", "dispense", "procedure", "adverse_event"):
            assert getattr(chain, view) == getattr(from_csv, view), f"{name} 的 {view} 视图不相等"

    def observation_tuples(chain):
        return [(o.item, o.value, o.observed_at, o.recorder) for o in chain.observations]

    for name, chain in shapes.items():
        assert observation_tuples(chain) == observation_tuples(from_csv), f"{name} 的观察条目不相等"


def test_csv_and_xlsx_delivery_read_the_same_bags():
    """床旁换文件格式不换口径：csv 与 xlsx 落下来一模一样。"""
    csv_chains = _delivery_chains(DELIVERY_CSV)
    xlsx_chains = _delivery_chains(DELIVERY_XLSX)
    assert [c.bag_no for c in csv_chains] == [c.bag_no for c in xlsx_chains]
    for left, right in zip(csv_chains, xlsx_chains):
        assert left.fields == right.fields
        assert [o.to_dict() for o in left.observations] == [
            o.to_dict() for o in right.observations
        ]


def test_delivery_table_reads_merged_headers_in_both_formats():
    """多表头（标题行 + 分组行 + 字段行）在 csv 与 xlsx 里认得一样。"""
    csv_table = read_delivery_table(DELIVERY_CSV)
    xlsx_table = read_delivery_table(DELIVERY_XLSX)
    assert csv_table.title == "床旁输血记录回传单" == xlsx_table.title
    assert csv_table.fields == xlsx_table.fields
    assert csv_table.header_lines == xlsx_table.header_lines == 3
    assert "血袋信息" in csv_table.groups and "血袋信息" in xlsx_table.groups


def test_mapping_config_matches_the_view_structure():
    """列名映射配置与院内视图结构对得上（配置漂移一眼可见）。"""
    mapping = load_mapping()
    engine = _sql_engine()
    with engine.connect() as connection:
        for view_name, spec in mapping.views.items():
            result = connection.execute(text(spec.select_sql()))
            actual = [str(column[0]) for column in result.cursor.description]
            assert actual == list(spec.columns.keys()), f"{view_name} 的列与映射配置对不上"


def test_chains_carry_no_patient_identifiers():
    """三条形态都不往袋链里放姓名与住院号（脱敏是结构性的，不是靠记得别填）。"""
    for chains in (_delivery_chains(), _fhir_chains(), _sql_chains()):
        for chain in chains:
            payload = chain.to_dict()
            assert "patient_name" not in payload
            assert "admission_no" not in payload
            assert "住院号" not in str(payload)


# ---------------------------------------------------------------------------
# ① 正式接口（FHIR）失败路径
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "status,code",
    [
        (401, "E_FHIR_UNAUTHORIZED"),
        (403, "E_FHIR_FORBIDDEN"),
        (404, "E_FHIR_NOT_FOUND"),
        (409, "E_FHIR_CONFLICT"),
        (500, "E_FHIR_SERVER_ERROR"),
    ],
)
def test_fhir_http_status_maps_to_fixed_error_code(status, code):
    adapter = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir", token="t"),
        transport=FakeTransport(status=status, payload={"resourceType": "OperationOutcome"}),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    error = excinfo.value
    assert error.code == code
    assert code in INGEST_ERROR_CODES  # 错误码必须在册
    assert error.target_type == "fhir_server"
    assert error.value == status  # 值回显


def test_fhir_timeout_maps_to_fixed_error_code():
    adapter = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir"),
        transport=FakeTransport(raises=httpx.TimeoutException("read timeout")),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    assert excinfo.value.code == "E_FHIR_TIMEOUT"


def test_fhir_unreachable_maps_to_fixed_error_code():
    adapter = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir"),
        transport=FakeTransport(raises=httpx.ConnectError("connection refused")),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    assert excinfo.value.code == "E_FHIR_UNREACHABLE"


def test_fhir_malformed_body_is_reported():
    adapter = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir"),
        transport=FakeTransport(status=200, payload="<html>网关错误页</html>"),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    assert excinfo.value.code == "E_FHIR_MALFORMED"


def test_fhir_adapter_reads_the_bundle_over_http():
    """走完整出站路径：GET → Bundle → 统一袋链。"""
    payload = _bundle_payload()
    transport = FakeTransport(status=200, payload=payload)
    adapter = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir", token="t"),
        transport=transport,
    )
    chains = adapter.fetch()
    assert [c.bag_no for c in chains] == list(BAG_NOS)
    assert transport.calls, "必须真的发出过请求"
    assert transport.calls[0].endswith("/ServiceRequest")


def test_fhir_probe_reports_channel_down_without_raising():
    adapter = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir"),
        transport=FakeTransport(status=503, payload={}),
    )
    assert adapter.probe() is False


def test_fhir_missing_blood_property_is_reported_not_dropped():
    """血袋缺 ABO / RhD 属性 → 记一条问题并挂起，不静默丢。"""
    resources = [entry["resource"] for entry in _bundle_payload()["entry"]]
    for resource in resources:
        if resource.get("resourceType") == "BiologicallyDerivedProduct":
            resource["property"] = []
    chains = build_chains_from_resources(resources)
    codes = {issue.code for chain in chains for issue in chain.issues}
    assert "E_FHIR_PROPERTY_MISSING" in codes


def test_fhir_unrecognized_product_code_is_reported():
    """产品编码认不出来 → 只提示不判定（相容性判断不在本产品范围内）。"""
    resources = [entry["resource"] for entry in _bundle_payload()["entry"]]
    for resource in resources:
        if resource.get("resourceType") == "BiologicallyDerivedProduct":
            resource["productCode"] = {"text": "随便写的编码"}
    chains = build_chains_from_resources(resources)
    codes = {issue.code for chain in chains for issue in chain.issues}
    assert "E_ISBT_UNRECOGNIZED" in codes


def test_fhir_resource_without_bag_is_kept_and_flagged():
    """归不上袋次的资源不丢：记 E_FHIR_UNBAGGED 挂起等人裁定。"""
    resources = [entry["resource"] for entry in _bundle_payload()["entry"]]
    resources.append(
        {
            "resourceType": "ServiceRequest",
            "id": "req-orphan",
            "identifier": [{"system": "http://blood-audit.local/request-no", "value": "BL-2026-9999"}],
        }
    )
    chains = build_chains_from_resources(resources)
    orphans = [c for c in chains if c.bag_no == ""]
    assert len(orphans) == 1
    assert {i.code for i in orphans[0].issues} == {"E_FHIR_UNBAGGED"}


def test_fhir_extension_base_is_configurable():
    """本院 profile 的扩展基地址可变（换一处即可）。"""
    assert FHIR_EXTENSION_BASE.endswith("/")


# ---------------------------------------------------------------------------
# ② 只读视图（SQL）失败路径
# ---------------------------------------------------------------------------


def test_sql_unreachable_maps_to_fixed_error_code():
    adapter = SqlAdapter(SqlConfig(dsn="sqlite:////nonexistent-dir-xyz/blood.db"))
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    assert excinfo.value.code == "E_SQL_UNREACHABLE"
    assert "BLOOD_DB_DSN" in excinfo.value.source


def test_sql_renamed_column_maps_to_fixed_error_code():
    """视图改了列名 → 报「哪一列对不上」，并指明该改映射配置。"""
    renamed = """
    CREATE VIEW blood_request (
        bag_no, request_no, request_dept, priority, reason_code, emergency,
        request_at, consent_signed_at, consent_signed_by,
        indication_approved_by, indication_approved_at
    ) AS SELECT
        'BT-2026-0101', 'BL-2026-0101', '血液内科', '常规', 'I-13', 0,
        '2026-01-05 07:50', NULL, NULL, NULL, NULL;
    """
    engine = _sql_engine(renamed)
    adapter = SqlAdapter(SqlConfig(dsn="sqlite://"), mapping=load_mapping(), engine=engine)
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    error = excinfo.value
    assert error.code == "E_SQL_COLUMN_UNKNOWN"
    assert "requesting_dept" in str(error.value)


def test_sql_missing_view_maps_to_fixed_error_code():
    engine = create_engine("sqlite://")
    adapter = SqlAdapter(SqlConfig(dsn="sqlite://"), mapping=load_mapping(), engine=engine)
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    assert excinfo.value.code == "E_SQL_VIEW_MISSING"


def test_sql_non_utf8_data_maps_to_fixed_error_code():
    """视图返回非 UTF-8 数据 → 报错，不在受理层静默转码。"""
    script = """
    CREATE TABLE t_bad (
        bag_no TEXT, request_no TEXT, requesting_dept TEXT, priority TEXT,
        reason_code TEXT, emergency INTEGER, request_at TEXT,
        consent_signed_at TEXT, consent_signed_by TEXT,
        indication_approved_by TEXT, indication_approved_at TEXT,
        voided_at TEXT, voided_by TEXT, void_reason TEXT, duplicate_request_no TEXT
    );
    INSERT INTO t_bad VALUES (
        'BT-2026-0101', 'BL-2026-0101', CAST(x'41FF42' AS TEXT), '常规', 'I-13', 0,
        '2026-01-05 07:50', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    );
    CREATE VIEW blood_request (
        bag_no, request_no, requesting_dept, priority, reason_code, emergency,
        request_at, consent_signed_at, consent_signed_by,
        indication_approved_by, indication_approved_at,
        voided_at, voided_by, void_reason, duplicate_request_no
    ) AS SELECT
        bag_no, request_no, requesting_dept, priority, reason_code, emergency,
        request_at, consent_signed_at, consent_signed_by,
        indication_approved_by, indication_approved_at,
        voided_at, voided_by, void_reason, duplicate_request_no FROM t_bad;
    """
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"), mapping=load_mapping(), engine=_sql_engine(script)
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    assert excinfo.value.code == "E_SQL_ENCODING"


def test_sql_permission_denied_maps_to_fixed_error_code():
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"),
        mapping=load_mapping(),
        engine=PermissionDeniedEngine(),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    assert excinfo.value.code == "E_SQL_PERMISSION_DENIED"


def test_sql_probe_reports_channel_down_without_raising():
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"),
        mapping=load_mapping(),
        engine=PermissionDeniedEngine(),
    )
    assert adapter.probe() is False


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE blood_request SET priority = '急救'",
        "DELETE FROM blood_request",
        "INSERT INTO blood_request (bag_no) VALUES ('x')",
        "DROP TABLE blood_request",
        "GRANT SELECT ON blood_request TO blood_ro",
    ],
)
def test_read_only_guard_rejects_write_statements(statement):
    """只读通道只发 SELECT：写语句在执行前就被挡下。"""
    with pytest.raises(IngestError) as excinfo:
        assert_read_only_statement(statement)
    assert excinfo.value.code == "E_SQL_NOT_READONLY"


def test_read_only_guard_allows_select_and_with():
    assert_read_only_statement("SELECT bag_no FROM blood_request")
    assert_read_only_statement("WITH t AS (SELECT 1) SELECT * FROM t")


def test_sql_only_emits_select_statements():
    """取数只发 SELECT：视图语句由映射配置生成，逐条可查。"""
    mapping = load_mapping()
    for spec in mapping.views.values():
        statement = spec.select_sql()
        assert statement.upper().startswith("SELECT ")
        assert_read_only_statement(statement)


# ---------------------------------------------------------------------------
# ③ 床旁文件投递失败路径
# ---------------------------------------------------------------------------


def test_file_missing_required_column_maps_to_fixed_error_code(tmp_path):
    path = tmp_path / "no_bag_no.csv"
    path.write_text(
        "床旁输血记录回传单\n"
        "血袋信息\n"
        "血型ABO,血型RhD,输血开始时间\n"
        "A,Positive,2026-01-03 09:10\n",
        encoding="utf-8",
    )
    with pytest.raises(IngestError) as excinfo:
        read_delivery_table(path)
    error = excinfo.value
    assert error.code == "E_FILE_COLUMN_MISSING"
    assert "袋号" in str(error.value)


def test_file_ambiguous_header_maps_to_fixed_error_code(tmp_path):
    path = tmp_path / "two_headers.csv"
    path.write_text(
        "袋号,血型ABO,血型RhD\n"
        "输血开始时间,输血结束时间,知情同意签署时间\n"
        "BT-2026-0001,A,Positive\n",
        encoding="utf-8",
    )
    with pytest.raises(IngestError) as excinfo:
        read_delivery_table(path)
    assert excinfo.value.code == "E_FILE_HEADER_AMBIGUOUS"


def test_file_unsupported_format_maps_to_fixed_error_code(tmp_path):
    path = tmp_path / "delivery.pdf"
    path.write_bytes(b"%PDF-1.4")
    with pytest.raises(IngestError) as excinfo:
        read_delivery_table(path)
    assert excinfo.value.code == "E_FILE_UNSUPPORTED_FORMAT"


def test_file_undecodable_bytes_keep_field_path_and_value():
    from blood_audit.errors import DecodeError

    bad = Path(__file__).parent / "fixtures" / "undecodable_delivery.csv"
    with pytest.raises(DecodeError) as excinfo:
        read_delivery_table(bad)
    error = excinfo.value
    assert error.code == "E_DECODE"
    assert error.field_path.startswith("file.bytes[")
    assert error.value  # 值回显不能为空


# ---------------------------------------------------------------------------
# 取数形态切换与降级
# ---------------------------------------------------------------------------


class _StubChannel:
    """取数通道替身：按脚本决定成功还是失败。"""

    def __init__(self, kind, chains=None, error=None, alive=True):
        self.kind = kind
        self._chains = chains or []
        self._error = error
        self._alive = alive
        self.calls = 0

    def fetch(self):
        self.calls += 1
        if self._error is not None:
            raise self._error
        return list(self._chains)

    def probe(self):
        return self._alive


def _make_chain(bag_no: str):
    from blood_audit.models import BagChain

    return BagChain(bag_no=bag_no, source_kind="file")


def test_router_degrades_to_file_and_marks_the_chain():
    """正式接口不可达 → 自动降级到床旁投递，链上标「降级中」。"""
    from blood_audit.models import BagChain

    primary = _StubChannel(
        "fhir",
        error=IngestError(
            "FHIR 服务器连不上",
            code="E_FHIR_UNREACHABLE",
            field_path="http.get",
            value="https://fhir.example.local",
        ),
    )
    fallback = _StubChannel("file", chains=[BagChain(bag_no="BT-2026-0101", source_kind="file")])
    router = IngestRouter([primary, fallback], primary="fhir", fallback="file")

    outcome = router.fetch()

    assert outcome.channel_kind == "file"
    assert outcome.degraded is True
    assert outcome.degraded_from == "fhir"
    chain = outcome.chains[0]
    assert chain.degraded is True
    assert chain.degraded_from == "fhir"
    codes = {issue.code for issue in chain.issues}
    assert "E_INGEST_DEGRADED" in codes
    assert "E_INGEST_DEGRADED" in INGEST_ERROR_CODES


def test_router_records_failure_count_and_last_success_time():
    primary = _StubChannel("fhir", chains=[_make_chain("BT-2026-0101")])
    fallback = _StubChannel("file", chains=[_make_chain("BT-2026-0102")])
    router = IngestRouter([primary, fallback], primary="fhir", fallback="file")

    router.fetch()
    state: ChannelState = router.states["fhir"]
    assert state.failure_count == 0
    assert state.success_count == 1
    assert state.last_success_at is not None
    assert state.available is True


def test_router_switches_back_after_recovery():
    """首选通道恢复后自动回切，不必人工干预。"""
    primary = _StubChannel(
        "fhir",
        error=IngestError(
            "FHIR 服务器连不上",
            code="E_FHIR_UNREACHABLE",
            field_path="http.get",
            value="https://fhir.example.local",
        ),
    )
    fallback = _StubChannel("file", chains=[_make_chain("BT-2026-0102")])
    router = IngestRouter(
        [primary, fallback], primary="fhir", fallback="file", failure_threshold=1
    )

    router.fetch()
    assert router.active_channel() == "file"
    assert router.states["fhir"].available is False

    primary._error = None
    primary._alive = True
    assert router.recover_if_possible() == "fhir"
    assert router.active_channel() == "fhir"
    assert router.states["fhir"].available is True

    outcome = router.fetch()
    assert outcome.channel_kind == "fhir"
    assert outcome.degraded is False


def test_router_marks_channel_unavailable_after_threshold():
    primary = _StubChannel(
        "fhir",
        error=IngestError(
            "FHIR 服务器超时",
            code="E_FHIR_TIMEOUT",
            field_path="http.get",
            value="https://fhir.example.local",
        ),
    )
    fallback = _StubChannel("file", chains=[_make_chain("BT-2026-0102")])
    router = IngestRouter(
        [primary, fallback], primary="fhir", fallback="file", failure_threshold=2
    )

    router.fetch()
    router.fetch()
    assert router.states["fhir"].available is False
    assert router.states["fhir"].failure_count == 2
    assert router.switch_log  # 切换动作留痕


class _FileChannel:
    """真实的床旁投递通道（走 file_adapter，替身只在这一层）。"""

    kind = "file"

    def __init__(self, path: Path):
        self.path = path

    def fetch(self):
        chains, _ = build_chains(self.path)
        return chains

    def probe(self):
        return self.path.exists()


def test_router_degrades_to_the_real_delivery_channel():
    """正式接口连不上 → 真床旁投递表接手，链上标「降级中」。"""
    fhir = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir"),
        transport=FakeTransport(raises=httpx.ConnectError("connection refused")),
    )
    router = IngestRouter(
        [fhir, _FileChannel(DELIVERY_CSV)], primary="fhir", fallback="file"
    )

    outcome = router.fetch()

    assert outcome.channel_kind == "file"
    assert outcome.degraded is True
    assert [c.bag_no for c in outcome.chains] == list(BAG_NOS)
    for chain in outcome.chains:
        assert chain.degraded is True
        assert "E_INGEST_DEGRADED" in {issue.code for issue in chain.issues}
    # 降级只影响来源，不影响判定口径：袋链字段与正常取数时逐字段相等
    normal = _by_bag(_delivery_chains())
    for chain in outcome.chains:
        assert chain.fields == normal[chain.bag_no].fields
