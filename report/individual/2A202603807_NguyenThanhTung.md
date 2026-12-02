# Báo cáo cá nhân — Lab 18: Data Pipelines (CDC, Outbox và Crash/Replay)

## 1. Thông tin

- **Họ và tên:** Nguyễn Thanh Tùng
- **MSSV:** 2A202603807
- **Lớp:** K5 — L3/L4 — Track 2 (Day 18)
- **Repo bài nộp:** `https://github.com/thanhtung578804/K5-L3L4-Track2-DAY18-NguyenThanhTung-2A202603807-Data-Pipelines`
- **Commit được nộp:** *(cập nhật hash commit cuối sau khi commit M5, log và báo cáo; các mốc đã commit trước đó: `2a98acd` cho M1–M3, `77d8fbd` cho M4)*
- **Python, hệ điều hành và phiên bản dependency thực tế:**
  - Hệ điều hành: `Microsoft Windows NT 10.0.26200.0` (Windows 11)
  - Python: `Python 3.15.2` (trong `.venv`)
  - Dependency: `pytest 8.4.2`, `pluggy 1.7.0` (cài từ `lab/config/requirements.txt`)

---

## 2. Tóm tắt cách làm

Trong Lab 18, tôi hoàn thiện 7 hàm TODO trong [lab/src/template.py](../../lab/src/template.py) trên bộ dữ liệu tổng hợp LogiX-VN (`lab/raw-data/`), giữ nguyên toàn bộ các file khóa trong `lab/config/FROZEN.sha256` (`FROZEN OK: 17/17`).

- **Luồng tổng thể CDC → Outbox → Sink:**
  1. **M1 (Delete Visibility):** Đối chiếu giữa `extract_nightly_batch()` (đọc trạng thái cuối hiện tại) và `read_cdc_events()` (đọc WAL qua replication slot kèm tombstone `value=None`).
  2. **M2 (Transactional Outbox):** Ghi đồng thời `cod_shipments` và `outbox_events` trong cùng một ACID transaction (`with db.transaction():`) để triệt tiêu Dual Write, sau đó định tuyến sự kiện qua Outbox Event Router theo `aggregatetype` và đặt Kafka key bằng `aggregateid`.
  3. **M3 (Crash-and-Replay Proof):** Cài đặt consumer at-least-once (ghi sink trước, chỉ commit offset `highest_offset + 1` khi toàn batch thành công) và chạy **4 lượt đối chứng** độc lập (Golden Merge không crash, Merge có crash/replay, Append baseline không crash, Append có crash/replay) để chứng minh tính idempotent của Merge Sink và tách bạch sai số do kiểu sink khỏi sai số tăng thêm do replay.
  4. **M4 (Replication Slot Hygiene):** Mô phỏng connector tạm dừng trong khi bảng không thuộc publication vẫn sinh tải ghi làm phình WAL, kiểm tra cảnh báo vượt ngưỡng và phục hồi bằng Heartbeat cũng như Drop Slot + Reclaim WAL.
  5. **M5 (Schema Evolution BACKWARD):** Cài đặt bộ kiểm duyệt tương thích `BACKWARD` trong `LocalSchemaRegistry`: chấp nhận thêm cột có `default`, từ chối thêm cột `required` không có `default` hoặc thay đổi kiểu dữ liệu.
- **Giới hạn mô phỏng:** Engine trong `lab/src/pipeline_engine.py` sử dụng SQLite `:memory:` để mô phỏng WAL, replication slot, Kafka broker phân vùng bằng MD5 và Schema Registry cục bộ. Mô phỏng này không có network I/O, cơ chế đồng thuận KRaft phân tán, rebalance consumer group thật hay đầy đủ quy tắc Avro/Protobuf của Schema Registry production.

---

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [../../lab/src/template.py](../../lab/src/template.py)
- **Kiểm tra file khóa:** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- **Log chạy test thật:**
  - Core autograder (`10 passed in 0.06s`): [../../lab/results/pytest-core.txt](../../lab/results/pytest-core.txt)
  - Edge cases & FROZEN (`18 passed in 3.75s`): [../../lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt)

### M1 — Delete Visibility
- **Hàm:** `run_delete_visibility_drill` ([template.py](../../lab/src/template.py)) · **Commit:** `2a98acd`
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v` → **2/2 PASSED** (log tổng hợp: [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát & giải thích:**
  - Nạp 10 vận đơn từ `logix_shipments_seed.json` sau khi tạo slot `"logix_m1_slot"` tại `start_lsn=0`, cập nhật `LX-HOP-001` qua `IN_TRANSIT` → `DELIVERY_FAILED` → `COD_COLLECTED`, và xóa cứng `LX-DEL-001`.
  - **Nightly Batch:** chỉ trả về `9` vận đơn (`batch_saw_delete = False`), hoàn toàn không thấy `LX-DEL-001` đã bị xóa và không thấy trạng thái trung gian `DELIVERY_FAILED` (`batch_saw_intermediate_failed = False`, chỉ thấy trạng thái cuối `COD_COLLECTED`).
  - **Log-based CDC:** ghi nhận đủ `1` sự kiện xóa (`op == "d"`, `after == None`, `before["shipment_id"] == "LX-DEL-001"`), `1` bản ghi tombstone (`value is None`, được kiểm tra `isinstance(e["value"], dict)` trước khi truy cập payload) và đủ 4 trạng thái theo đúng thứ tự LSN: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.

### M2 — Transactional Outbox
- **Hàm:** `write_order_and_outbox_atomic`, `route_outbox_event` ([template.py](../../lab/src/template.py)) · **Commit:** `2a98acd`
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v` → **3/3 PASSED** (log tổng hợp: [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát & giải thích:**
  - Khi ghi thành công (`fail_after_order=False`), cả `cod_shipments` và `outbox_events` đều có 1 bản ghi khớp `aggregateid = shipment_id`.
  - Khi tiêm lỗi giữa hai lần ghi (`fail_after_order=True`), `RuntimeError` kích hoạt rollback toàn bộ `with db.transaction():`, khiến cả hai bảng đều rỗng (`0` dòng) — không phát sinh dữ liệu mồ côi do Dual Write.
  - `route_outbox_event` định tuyến sang topic `logix.outbox.event.Shipment`, gắn `key = aggregateid` (nên cả 3 sự kiện của `LX-KEY-99` rơi vào cùng 1 partition, bảo toàn thứ tự FIFO), parse JSON payload thành dict và gắn đủ headers `event_id`, `event_type`.

### M3 — Crash-and-Replay Proof
- **Hàm:** `consume_batch_with_sink`, `run_crash_and_replay_proof` ([template.py](../../lab/src/template.py)) · **Commit:** `2a98acd`
- **Lệnh kiểm tra:**
  - `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v` → **2/2 PASSED** ([pytest-core.txt](../../lab/results/pytest-core.txt))
  - `python lab/tools/test_lab.py lab/tests/test_edge_cases.py -v` → **5/5 PASSED** ([pytest-edge.txt](../../lab/results/pytest-edge.txt))
- **Bảng đối chứng 4 lượt chạy thực tế trên `logix_cod_events.jsonl` (`crash_after_n=4`):**

| Lượt đối chứng | Số dòng | Tổng COD (VND) | Mã băm SHA-256 |
|---|---:|---:|---|
| 1. Golden Run (Merge, không crash) | 5 | 2,650,000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Sink (Crash sau 4 msg & Replay) | 5 | 2,650,000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline (Append, không crash) | 12 | 7,850,000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Sink (Crash sau 4 msg & Replay) | 16 | 10,900,000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Giải thích và phân tách sai số:**
  - **Merge Sink:** Khi crash ở thông điệp thứ 4 trước khi commit offset, lần replay đọc lại từ offset 0. Nhờ cơ chế upsert theo `shipment_id` kèm monotonic LSN guard và delete watermark (và bỏ qua an toàn tombstone `value=None`), bảng đích khớp 100% Golden Run: `5` dòng, `2,650,000` VND, trùng khớp `SHA-256` (`merge_matches_golden = True`).
  - **Tách sai số của Append Sink:** Ngay cả khi **không crash** (lượt 3 — Append Baseline), Append Sink đã có `12` dòng và tổng `7,850,000` VND (chênh `7` dòng và `5,200,000` VND so với Golden) vì lưu toàn bộ các bản ghi update, bản ghi duplicate retry `lsn=109` và không thể xóa `LX-2003`. Khi xảy ra **crash & replay sau 4 thông điệp** (lượt 4), số dòng tăng từ `12` lên `16` (`replay_extra_rows = 4`) và tổng COD tăng thêm `3,050,000` VND lên `10,900,000` VND (`append_corrupted = True`). Việc chạy đủ 4 lượt giúp tách bạch sai số do bản chất sink append khỏi sai số nhân đôi phát sinh thêm do replay.

### M4 — Replication Slot Hygiene
- **Hàm:** `run_slot_hygiene_drill` ([template.py](../../lab/src/template.py)) · **Commit:** `77d8fbd`
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v` → **1/1 PASSED** (log tổng hợp: [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát & giải thích:**
  - Sau khi `pause_connector("logix_cod_slot")` và ghi 12 sự kiện nhiễu (`4096` byte/event) vào bảng `audit_noise` (không thuộc publication), `lag_while_paused_bytes` đạt `50,918` byte (> ngưỡng `32,768` byte → `alert_triggered = True`).
  - **Phục hồi A (Heartbeat):** gọi `resume_connector` rồi `emit_heartbeat` cập nhật `confirmed_flush_lsn` vượt qua các bản ghi nhiễu, đưa `lag_after_heartbeat_bytes` về `0`.
  - **Phục hồi B (Drop Slot):** khi ngừng dùng connector dài hạn, `drop_replication_slot` + `reclaim_wal` giải phóng toàn bộ WAL bị giữ (`retained_wal_after_drop_bytes = 0`).

### M5 — Schema Evolution BACKWARD
- **Hàm:** `check_schema_evolution_backward` ([template.py](../../lab/src/template.py))
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v` → **2/2 PASSED** (log tổng hợp: [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát & giải thích:**
  - `v1_baseline`: đăng ký thành công (`compatible = True`, `registered_version = 1`).
  - `v2_additive_with_default`: thêm cột `cod_fee_vnd` (`required=False`, `default=0`) → tương thích `BACKWARD`, đăng ký thành công (`compatible = True`, `registered_version = 2`, `breaking_fields = []`).
  - `v3_breaking_required_no_default`: thêm cột `customs_clearance_code` (`required=True`, không có `default`) → bị từ chối (`compatible = False`, `registered_version = None`, `breaking_fields = ["customs_clearance_code"]`, lý do: `"New required field 'customs_clearance_code' has no default value (breaks BACKWARD compatibility)"`).
  - `v4_breaking_type_change`: đổi kiểu `cod_amount_vnd` từ `int` sang `string` → bị từ chối (`compatible = False`, `registered_version = None`, `breaking_fields = ["cod_amount_vnd"]`, lý do: `"Field 'cod_amount_vnd' changed type from 'int' to 'string' (breaks BACKWARD compatibility)"`).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)
Đã đọc và đối chiếu 3 file trong `docs/references/docker/` với engine cục bộ (không chạy cụm Docker thật):
- **`docker-compose.yml`:** Dùng Postgres 18 với `wal_level=logical` và `max_slot_wal_keep_size=2GB` (giới hạn dung lượng WAL bị giữ bởi slot tương ứng bài học M4) và Kafka 4.3.0 chạy **KRaft-only** (không còn ZooKeeper).
- **`debezium-postgres-connector.json`:** Cấu hình `plugin.name: pgoutput`, `publication.name: logix_pub`, `slot.name: logix_cod_slot`, `tombstones.on.delete: true` (tương ứng M1), `heartbeat.action.query` cập nhật bảng `public.debezium_heartbeat` (tương ứng `emit_heartbeat` ở M4), và SMT `io.debezium.transforms.outbox.EventRouter` định tuyến theo `aggregatetype` + key `aggregateid` (tương ứng `route_outbox_event` ở M2).
- **`dbt_fct_cod_settlement.sql`:** Dùng `incremental_strategy='merge'` với `unique_key='shipment_id'` kết hợp `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)` để khử trùng lặp và đảm bảo idempotent giống `CodSinkTable(mode="merge")`. Lọc `where op is not null` trước `row_number()` để loại bỏ Kafka tombstone (`value IS NULL`), và dùng `on_schema_change='append_new_columns'` để tự động tiếp nhận cột bổ sung tương thích `BACKWARD` (như `v2`) mà không phải rebuild bảng.

---

## 4. Quyết định kỹ thuật

- **Quyết định chọn cơ chế ghi sink trước — commit offset sau (`at-least-once`) kết hợp Merge Sink có LSN guard:**
  - **Đầu vào:** Luồng sự kiện CDC từ Kafka có thể chứa tombstone (`value=None`), sự kiện retry trùng LSN (`LX-2002`, `lsn=109`) và sự kiện xóa cứng (`LX-2003`, `op="d"`).
  - **Đầu ra:** Bảng đích `cod_settlement` luôn hội tụ đúng về trạng thái chuẩn (`5` dòng, `2,650,000` VND, khớp `SHA-256`) bất kể crash xảy ra ở thông điệp thứ 2, 4 hay 8.
  - **Đánh đổi:** Commit offset trước khi ghi sink (`at-most-once`) tránh được việc xử lý lại nhưng sẽ **mất dữ liệu vĩnh viễn** khi crash giữa batch. Ngược lại, `at-least-once` chấp nhận xử lý lặp lại khi crash và đẩy trách nhiệm khử trùng lặp sang sink (tốn thêm chi phí `UPSERT` theo khóa chính + lưu delete watermark/LSN thay vì `INSERT` thuần).
  - **Phân biệt production vs. mô phỏng:** Trong engine Lab 18, `poll_ordered_by_lsn` gom toàn bộ thông điệp chưa commit trên các partition và sắp theo LSN trong bộ nhớ, đồng thời `CodSinkTable` dùng SQLite in-memory. Ở production (Kafka + Spark/Flink/dbt/Warehouse), thứ tự chỉ được bảo đảm **trong từng partition** (nên key = `aggregateid` ở M2 là bắt buộc), và việc chống ghi đè bằng LSN cũ hoặc chống hồi sinh bản ghi đã xóa phải được thiết kế tường minh ở tầng warehouse (như soft-delete `is_deleted` trong model dbt tham khảo).

---

## 5. Khó khăn và cách xử lý

1. **Bẫy bản ghi Tombstone (`value = None`):**
   - *Vấn đề:* Trong M1 và M3, sự kiện xóa cứng đi kèm một bản ghi tombstone có `value=None`. Nếu truy cập thẳng `e["value"]["op"]` hoặc `msg.value["op"]` sẽ gây `TypeError`.
   - *Cách xử lý & kiểm tra:* Luôn kiểm tra `isinstance(e["value"], dict)` (M1) và `if msg.value is None:` (M3) trước khi đọc payload, vẫn tăng biến đếm `processed` và cập nhật `max_offset_by_partition` để tombstone được commit offset đúng. Đã xác nhận qua `test_tombstone_only_batch_does_not_crash_consumer` (PASSED).
2. **Tách bạch sai số do Append với sai số do Replay ở M3:**
   - *Vấn đề:* Ban đầu dễ nhầm toàn bộ chênh lệch giữa Append (16 dòng) và Golden Merge (5 dòng) đều do replay.
   - *Cách xử lý & kiểm tra:* Bổ sung lượt đối chứng thứ 3 (Append không crash → `12` dòng, `7,850,000` VND) để chứng minh replay đóng góp chính xác `replay_extra_rows = 4` dòng (`16 - 12`). Đã xác nhận qua `test_append_control_isolates_replayed_rows` (PASSED).

---

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá theo `docs/RUBRIC.md`

| Tiêu chí | Điểm tối đa | Tự đánh giá | Bằng chứng |
|---|---:|---:|---|
| CP1 / M1 — Delete Visibility | 15 | 15/15 | 2/2 test M1 PASSED, log `pytest-core.txt` |
| CP2 / M2 — Transactional Outbox | 20 | 20/20 | 3/3 test M2 PASSED, log `pytest-core.txt` |
| CP3 / M3 — Crash-and-Replay Proof | 35 | 35/35 | 2/2 test M3 + 5/5 edge cases PASSED, đủ 4 lượt đối chứng |
| CP4 / M4 — Replication Slot Hygiene | 15 | 15/15 | 1/1 test M4 PASSED, log `pytest-core.txt` |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | 15/15 | 2/2 test M5 PASSED, log `pytest-core.txt` |
| **Tổng điểm chính** | **100** | **100/100** | `FROZEN OK: 17/17`, `10 passed` core, `18 passed` edge+frozen |

### Sử dụng AI và tự kiểm chứng
- **Công cụ AI đã sử dụng:** Antigravity (trợ lý lập trình AI trong IDE).
- **Mục đích sử dụng:** Phân tích cấu trúc yêu cầu đề bài, lộ trình thực hiện CP0–CP5, hỗ trợ gợi ý và hoàn thiện mã nguồn 7 hàm TODO trong `lab/src/template.py`, đối chiếu cấu hình tham khảo Docker/dbt.
- **Cách tự kiểm chứng:** Tự thiết lập môi trường `.venv` (CP0), tự chạy kiểm tra toàn vẹn `python lab/tools/check_frozen.py` (`FROZEN OK: 17/17`), chạy smoke test `python lab/src/template.py`, chạy toàn bộ `pytest` autograder (`10/10`) và edge cases + frozen (`18/18`), kiểm tra trực tiếp số liệu thực tế (4 lượt đối chứng M3, mã SHA-256, lag byte M4, các trường bị từ chối ở M5) và rà soát lại nội dung báo cáo trước khi commit/push để đảm bảo hiểu và giải thích được toàn bộ kết quả khi vấn đáp.

---

## 7. Tài liệu tham khảo

- Tài liệu đề bài và hướng dẫn trong repo gốc Lab 18 

