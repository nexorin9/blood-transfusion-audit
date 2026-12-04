-- ② 只读视图样例（与 sample_delivery.csv / sample_bundle.json 同一批袋次）
--
-- 这是**同构视图**：视图名与列名照抄输血科台账库的只读视图口径，列顺序与
-- src/blood_audit/ingest/sql_mapping.yaml 一致（测试会断言两者一致）。
-- 数据是脱敏样例，不是真实患者数据。
--
-- 真实院内库是 Oracle / MySQL；本样例用 SQLite 同构视图做兼容性验证，
-- **替身只出现在测试数据层**，产品代码走的是真实 DSN（环境变量）。

CREATE TABLE t_blood_request (
    bag_no TEXT,
    request_no TEXT,
    requesting_dept TEXT,
    priority TEXT,
    reason_code TEXT,
    emergency INTEGER,
    request_at TEXT,
    consent_signed_at TEXT,
    consent_signed_by TEXT,
    indication_approved_by TEXT,
    indication_approved_at TEXT,
    voided_at TEXT,
    voided_by TEXT,
    void_reason TEXT,
    duplicate_request_no TEXT
);

INSERT INTO t_blood_request VALUES
    ('BT-2026-0101', 'BL-2026-0101', '血液内科', '常规', 'I-13', 0,
     '2026-01-05 07:50', '2026-01-05 08:00', 'S-0431', 'S-0431', '2026-01-05 08:40',
     NULL, NULL, NULL, NULL),
    ('BT-2026-0102', 'BL-2026-0102', '普外科', '常规', 'I-13', 0,
     '2026-01-06 08:00', NULL, NULL, 'S-0432', '2026-01-06 08:30',
     NULL, NULL, NULL, NULL),
    ('BT-2026-0103', 'BL-2026-0103', '骨科', '常规', 'I-13', 1,
     '2026-01-07 07:30', '2026-01-07 07:50', 'S-0433', 'S-0433', '2026-01-07 08:10',
     NULL, NULL, NULL, NULL);

CREATE VIEW blood_request (
    bag_no, request_no, requesting_dept, priority, reason_code, emergency,
    request_at, consent_signed_at, consent_signed_by,
    indication_approved_by, indication_approved_at,
    voided_at, voided_by, void_reason, duplicate_request_no
) AS SELECT
    bag_no, request_no, requesting_dept, priority, reason_code, emergency,
    request_at, consent_signed_at, consent_signed_by,
    indication_approved_by, indication_approved_at,
    voided_at, voided_by, void_reason, duplicate_request_no
FROM t_blood_request;

CREATE TABLE t_blood_issue (
    bag_no TEXT,
    product_code TEXT,
    abo TEXT,
    rhd TEXT,
    volume_ml INTEGER,
    crossmatch_result TEXT,
    issued_at TEXT,
    issued_by TEXT,
    sibling_bag_no TEXT
);

INSERT INTO t_blood_issue VALUES
    ('BT-2026-0101', 'E-1234-5678-9012', 'A', 'Positive', 400, '相合',
     '2026-01-05 09:10', 'S-0102', NULL),
    ('BT-2026-0102', 'E-1234-5678-9013', 'B', 'Negative', 350, '相合',
     '2026-01-06 09:00', 'S-0102', NULL),
    ('BT-2026-0103', 'E-1234-5678-9014', 'A', 'Positive', 300, '相合',
     '2026-01-07 08:30', 'S-0102', NULL);

CREATE VIEW blood_issue (
    bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
    issued_at, issued_by, sibling_bag_no
) AS SELECT
    bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
    issued_at, issued_by, sibling_bag_no
FROM t_blood_issue;

CREATE TABLE t_transfusion_record (
    bag_no TEXT,
    procedure_started_at TEXT,
    procedure_ended_at TEXT,
    procedure_performed_by TEXT,
    blood_received_at TEXT,
    post_management_at TEXT,
    post_management_by TEXT,
    adverse_event_at TEXT,
    adverse_event_by TEXT,
    adverse_event_reaction TEXT,
    adverse_event_type TEXT,
    adverse_event_measures TEXT,
    adverse_event_outcome TEXT,
    observation_item TEXT,
    observation_value TEXT,
    observation_at TEXT,
    observation_recorder TEXT
);

INSERT INTO t_transfusion_record VALUES
    ('BT-2026-0101', '2026-01-05 10:20', '2026-01-05 11:50', 'N-0233',
     '2026-01-05 09:10',
     '2026-01-05 13:05', 'N-0233',
     NULL, NULL, NULL, NULL, NULL, NULL,
     '输注速度', '60', '2026-01-05 11:00', 'N-0233'),
    ('BT-2026-0101', '2026-01-05 10:20', '2026-01-05 11:50', 'N-0233',
     '2026-01-05 09:10',
     '2026-01-05 13:05', 'N-0233',
     NULL, NULL, NULL, NULL, NULL, NULL,
     '患者反应', '无', '2026-01-05 11:10', 'N-0233'),
    ('BT-2026-0102', '2026-01-06 10:00', '2026-01-06 11:30', 'N-0234',
     '2026-01-06 09:00',
     '2026-01-06 12:40', 'N-0234',
     NULL, NULL, NULL, NULL, NULL, NULL,
     '输注速度', '50', '2026-01-06 10:40', 'N-0234'),
    ('BT-2026-0103', '2026-01-07 09:40', '2026-01-07 11:00', 'N-0235',
     '2026-01-07 08:30',
     '2026-01-07 11:40', 'N-0235',
     '2026-01-07 10:20', 'N-0235', '发热', NULL, '停止输血并对症处理', '好转',
     NULL, NULL, NULL, NULL);

CREATE VIEW transfusion_record (
    bag_no, procedure_started_at, procedure_ended_at, procedure_performed_by,
    blood_received_at,
    post_management_at, post_management_by,
    adverse_event_at, adverse_event_by, adverse_event_reaction, adverse_event_type,
    adverse_event_measures, adverse_event_outcome,
    observation_item, observation_value, observation_at, observation_recorder
) AS SELECT
    bag_no, procedure_started_at, procedure_ended_at, procedure_performed_by,
    blood_received_at,
    post_management_at, post_management_by,
    adverse_event_at, adverse_event_by, adverse_event_reaction, adverse_event_type,
    adverse_event_measures, adverse_event_outcome,
    observation_item, observation_value, observation_at, observation_recorder
FROM t_transfusion_record;
