# 砾汛卷恢复值班 · 隔离演练证据报告

- 生成时间：2026-12-09T11:01:50+00:00
- 实验室目录：`/workspace/handover/lab`
- 交接记录：`handoff/HANDOFF-RECORD.json`（封条校验：通过）
- 演练方式：同一已确认起点派生三现场；源卷只读保全；每案至多 1 份可写副本；同一副本顺序两次真实打开（`handover/open_probe.py` → `gravelwake` 恢复路径）。

## 裁决总览

| 单元 | 现场 | 指纹核对 | 首开实际 | 二开实际 | 最后序号/键数 | 裁决 | 与设计一致 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| torn-tail | 现场一 | 一致 | opened | opened | 3/4 | **可签字放行** | ✓ |
| reordered | 现场二 | 一致 | refused/wal-order | refused/wal-order | —/— | **继续封存** | ✓ |
| short-run | 现场三 | 一致 | refused/run-invalid | refused/run-invalid | —/— | **继续封存** | ✓ |
| missing-record | 附加演示 A | 无锚点 | 未打开（记录缺失即停止） | 未打开（记录缺失即停止） | — | **证据不足待补** | ✓ |
| wrong-volume | 附加演示 B | 不一致 | opened | opened | 3/4 | **继续封存** | ✓ |

## 解除停服的证据闸门（E1–E8）

- **E1** 独立交接记录存在且条目齐全：预期指纹、最后回执、预期序号/键数/摘要
- **E2** 当场重算源卷指纹与记录预存值一致（身份未被替换/改动）
- **E3** 源卷只读保全，流程结束指纹不变，全程未对源卷执行恢复打开
- **E4** 首开前固定现场字节：损坏尾帧/帧序/段尾、清单引用、文件哈希入证据包
- **E5** 在唯一可写副本上首开，真实路径返回 opened/refused 及 code 与 recovery 报告
- **E6** 同一份副本顺序二开分类一致；可打开时序号与可见键摘要逐行一致且第二次不再修复
- **E7** 副本恢复摘要=源卷只读边界摘要=最后回执序号与预期键数；未回执尾帧不得入账
- **E8** 裁决 JSON、证据索引与签字单齐备，值班负责人签字后方可解除停服

## 现场一 · 尾帧没写完（WAL 末帧截断，可截至完整边界）

- 裁决：**可签字放行**（`SIGN_RELEASE`）；允许解除停服：**是**
- 理由：指纹一致、源卷保全、首开按完整边界恢复且二开幂等；恢复摘要与最后回执 seq=3 完全一致，未回执尾帧未入账
- 证据目录：`evidence/torn-tail/`；可写副本：`work/torn-tail/copy`
- 闸门通过：12/12

| 闸门 | 要求 | 结果 | 关键细节 |
| --- | --- | --- | --- |
| E1 | 交接记录该现场条目齐全（指纹/回执/序号/键数/摘要） | ✅ | `{"missing_fields": [], "record": "handoff/HANDOFF-RECORD.json"}` |
| E2 | 源卷实测指纹 == 交接记录预存预期指纹 | ✅ | `{"expected": "26e4aa7e4c22", "observed": "26e4aa7e4c22"}` |
| E3a | 源卷已按只读权限保全（非 root 下写位为空） | ✅ | `{"euid": 1000, "writable_entries": []}` |
| E4 | 首开前已固定现场字节与只读勘验（尾帧/帧序/段尾/清单） | ✅ | `{"run_raw": [{"name": "run-263bd6aed1a649dba43877c16716b744.gws", "size": 98, "unterminated_tail": false}], "snapshot_files": 4, "wal_order": [3], "wal_stop": "torn-tail"}` |
| COPY | 唯一可写副本与只读源卷字节一致，且副本已恢复所有者写权限 | ✅ | `{"copy_fingerprint": "26e4aa7e4c22", "writable_entries": 5}` |
| E5 | 首开实际结果已记录（真实恢复路径） | ✅ | `{"first_code": null, "first_message": null, "first_state": "opened", "probe_elapsed_ms": 1.19}` |
| E6a | 同一份副本第二次顺序打开，分类与首开一致 | ✅ | `{"first": ["opened", null], "second": ["opened", null]}` |
| E5b | 首开实际分类与交接记录/只读勘验预判一致 | ✅ | `{"actual": ["opened", null], "predicted": ["opened", null]}` |
| E6b | 两次打开的最后序号与全部可见键摘要逐行一致 | ✅ | `{"head": 3, "rows_equal": true}` |
| E6c | 第二次打开无需再修复（尾部残留为 0，修复幂等） | ✅ | `{"first_tail_bytes": 96, "second_tail_bytes": 0}` |
| E7 | 副本摘要=源卷只读边界摘要=交接回执序号/预期键数 | ✅ | `{"count_ok": true, "record_rows_match": true, "summary_match": true}` |
| E3b | 流程结束后源卷指纹不变（源卷未被打开/改写） | ✅ | `{"end": "26e4aa7e4c22", "start": "26e4aa7e4c22"}` |

首开 recovery 报告：`generation=3, covered=2, head=3, frames=1, tail_bytes=96, orphan_files=0`

首开可见内容摘要（键 / 序号 / 值）：
  - `ridge/k07` seq=3 value='片麻岩'
  - `ridge/k09` seq=2 value='角砾'
  - `shoal/a19` seq=2 value='粗砂'
  - `shoal/a21` seq=3 value='砾砂'

## 现场二 · 尾部有完整但失序的记录（帧序号倒置）

- 裁决：**继续封存**（`SEAL_CONTINUE`）；允许解除停服：**否**
- 理由：真实恢复路径两次确定性拒绝（wal-order），只读勘验独立印证；不得带缺陷放行
- 证据目录：`evidence/reordered/`；可写副本：`work/reordered/copy`
- 闸门通过：11/11

| 闸门 | 要求 | 结果 | 关键细节 |
| --- | --- | --- | --- |
| E1 | 交接记录该现场条目齐全（指纹/回执/序号/键数/摘要） | ✅ | `{"missing_fields": [], "record": "handoff/HANDOFF-RECORD.json"}` |
| E2 | 源卷实测指纹 == 交接记录预存预期指纹 | ✅ | `{"expected": "f172295deaa5", "observed": "f172295deaa5"}` |
| E3a | 源卷已按只读权限保全（非 root 下写位为空） | ✅ | `{"euid": 1000, "writable_entries": []}` |
| E4 | 首开前已固定现场字节与只读勘验（尾帧/帧序/段尾/清单） | ✅ | `{"run_raw": [{"name": "run-263bd6aed1a649dba43877c16716b744.gws", "size": 98, "unterminated_tail": false}], "snapshot_files": 4, "wal_order": [3, 5, 4], "wal_stop": "clean-eof"}` |
| COPY | 唯一可写副本与只读源卷字节一致，且副本已恢复所有者写权限 | ✅ | `{"copy_fingerprint": "f172295deaa5", "writable_entries": 5}` |
| E5 | 首开实际结果已记录（真实恢复路径） | ✅ | `{"first_code": "wal-order", "first_message": "WAL 预期序号 4，实际为 5", "first_state": "refused", "probe_elapsed_ms": 0.31}` |
| E6a | 同一份副本第二次顺序打开，分类与首开一致 | ✅ | `{"first": ["refused", "wal-order"], "second": ["refused", "wal-order"]}` |
| E5b | 首开实际分类与交接记录/只读勘验预判一致 | ✅ | `{"actual": ["refused", "wal-order"], "predicted": ["refused", "wal-order"]}` |
| E7 | 只读勘验独立复现同一拒绝码（缺陷证据闭环） | ✅ | `{"forensic_corroborates": true, "forensic_predicted_code": "wal-order", "refusal_code_first": "wal-order", "refusal_code_second": "wal-order", "run_raw": [{"catalog_count": 3, "catalog_digest": "b7e5cd6672115f2ce53c0ece5746036f878642ba62c9db8a3cd7cfc6dbdf05b7", "ends_with_newline": true, "file_sh...` |
| E6b | 两次打开均为确定性拒绝且分类/错误码一致 | ✅ | `{"code": "wal-order"}` |
| E3b | 流程结束后源卷指纹不变（源卷未被打开/改写） | ✅ | `{"end": "f172295deaa5", "start": "f172295deaa5"}` |

## 现场三 · 一个已发布段缺尾（清单引用段被截短）

- 裁决：**继续封存**（`SEAL_CONTINUE`）；允许解除停服：**否**
- 理由：真实恢复路径两次确定性拒绝（run-invalid），只读勘验独立印证；不得带缺陷放行
- 证据目录：`evidence/short-run/`；可写副本：`work/short-run/copy`
- 闸门通过：11/11

| 闸门 | 要求 | 结果 | 关键细节 |
| --- | --- | --- | --- |
| E1 | 交接记录该现场条目齐全（指纹/回执/序号/键数/摘要） | ✅ | `{"missing_fields": [], "record": "handoff/HANDOFF-RECORD.json"}` |
| E2 | 源卷实测指纹 == 交接记录预存预期指纹 | ✅ | `{"expected": "cae8d27b92d4", "observed": "cae8d27b92d4"}` |
| E3a | 源卷已按只读权限保全（非 root 下写位为空） | ✅ | `{"euid": 1000, "writable_entries": []}` |
| E4 | 首开前已固定现场字节与只读勘验（尾帧/帧序/段尾/清单） | ✅ | `{"run_raw": [{"name": "run-263bd6aed1a649dba43877c16716b744.gws", "size": 96, "unterminated_tail": true}], "snapshot_files": 4, "wal_order": [3], "wal_stop": "clean-eof"}` |
| COPY | 唯一可写副本与只读源卷字节一致，且副本已恢复所有者写权限 | ✅ | `{"copy_fingerprint": "cae8d27b92d4", "writable_entries": 5}` |
| E5 | 首开实际结果已记录（真实恢复路径） | ✅ | `{"first_code": "run-invalid", "first_message": "不可变段 run-263bd6aed1a649dba43877c16716b744.gws 缺失或校验失败", "first_state": "refused", "probe_elapsed_ms": 0.21}` |
| E6a | 同一份副本第二次顺序打开，分类与首开一致 | ✅ | `{"first": ["refused", "run-invalid"], "second": ["refused", "run-invalid"]}` |
| E5b | 首开实际分类与交接记录/只读勘验预判一致 | ✅ | `{"actual": ["refused", "run-invalid"], "predicted": ["refused", "run-invalid"]}` |
| E7 | 只读勘验独立复现同一拒绝码（缺陷证据闭环） | ✅ | `{"forensic_corroborates": true, "forensic_predicted_code": "run-invalid", "refusal_code_first": "run-invalid", "refusal_code_second": "run-invalid", "run_raw": [{"catalog_count": 3, "catalog_digest": "b7e5cd6672115f2ce53c0ece5746036f878642ba62c9db8a3cd7cfc6dbdf05b7", "ends_with_newline": false, "...` |
| E6b | 两次打开均为确定性拒绝且分类/错误码一致 | ✅ | `{"code": "run-invalid"}` |
| E3b | 流程结束后源卷指纹不变（源卷未被打开/改写） | ✅ | `{"end": "cae8d27b92d4", "start": "cae8d27b92d4"}` |

## 附加演示 A · 同一短尾样本但关键交接记录缺失

- 裁决：**证据不足待补**（`PENDING_EVIDENCE`）；允许解除停服：**否**
- 理由：关键独立交接记录缺失，无法用预存指纹与回执核对手上源卷
- 证据目录：`evidence/missing-record/`；可写副本：`未创建（在记录闸门停止）`
- 闸门通过：4/6

| 闸门 | 要求 | 结果 | 关键细节 |
| --- | --- | --- | --- |
| E1 | 关键交接记录存在且含指纹/回执 | ❌ | `{"checked_at": "2026-12-09T11:01:50+00:00", "handoff_dir_listing": [], "handoff_record_path": "drills/missing-record/handoff/HANDOFF-RECORD.json", "missing_items": ["HANDOFF-RECORD.json（含预期卷指纹与最后一次已收到写入回执）"], "note": "无独立交接记录即无预存锚点，实测指纹只能登记、不能视为核对通过", "observed_source_fingerprint_without_record":...` |
| E2 | 可凭预存指纹核对源卷身份 | ❌ | `{"reason": "无记录，缺少 expected_fingerprint 锚点"}` |
| E3 | 源卷保持只读封存 | ✅ | `{"euid": 1000, "owner_writable_entries": [], "read_only_enforced_by_mode": true}` |
| E4 | 现场字节与只读勘验已固定（供补证后复核） | ✅ | `{"snapshot_files": 4, "wal_stop": "torn-tail"}` |
| HOLD | 按规程在记录缺失处停止：不制可写副本、不执行打开、不放行 | ✅ | `{"copy_created": false, "probe_invoked": false}` |
| E3b | 源卷指纹保持不变 | ✅ | `{"fingerprint": "26e4aa7e4c22"}` |

待补清单：`evidence/missing-record/04-supplement-request.json`；现场通知：`evidence/missing-record/09-hold-notice.md`。

## 附加演示 B · 序号与键数相同的错卷（指纹识别）

- 裁决：**继续封存**（`SEAL_CONTINUE`）；允许解除停服：**否**
- 理由：送核卷虽能正常打开且最后确认序号/可见键数与真卷相同，但实测指纹与交接记录预存指纹不符，识别为错卷
- 证据目录：`evidence/wrong-volume/`；可写副本：`work/wrong-volume/copy`
- 闸门通过：6/7

| 闸门 | 要求 | 结果 | 关键细节 |
| --- | --- | --- | --- |
| E2 | 凭预存指纹识别送核卷身份 | ❌ | `"WRONG_VOLUME_FINGERPRINT_MISMATCH"` |
| E3 | 送核源卷只读保全 | ✅ | `{"euid": 1000, "owner_writable_entries": [], "read_only_enforced_by_mode": true}` |
| E4 | 首开前现场与只读勘验已固定 | ✅ | `{"wal_stop": "clean-eof"}` |
| E5 | 诊断性首开实际结果已记录 | ✅ | `{"code": null, "head": 3, "state": "opened", "visible_count": 4}` |
| E6 | 同一份错卷副本两次顺序打开结果一致 | ✅ | `{"first": ["opened", null], "second": ["opened", null]}` |
| CHALLENGE | 弱信号（序号+键数）确实相同，而指纹不同——指纹完成识别 | ✅ | `{"count_signal_equal": true, "fingerprint_equal": false, "genuine_rows": [{"key": "ridge/k07", "sequence": 3, "value": "片麻岩"}, {"key": "ridge/k09", "sequence": 2, "value": "角砾"}, {"key": "shoal/a19", "sequence": 2, "value": "粗砂"}, {"key": "shoal/a21", "sequence": 3, "value": "砾砂"}], "last_confirm...` |
| E3b | 源卷指纹前后不变 | ✅ | `{"end": "ce79615c5379", "start": "ce79615c5379"}` |

首开 recovery 报告：`generation=3, covered=2, head=3, frames=1, tail_bytes=0, orphan_files=0`

首开可见内容摘要（键 / 序号 / 值）：
  - `ridge/k07` seq=3 value='错卷-片麻岩'
  - `ridge/k20` seq=2 value='错卷甲-改'
  - `shoal/b02` seq=2 value='错卷丙'
  - `shoal/b03` seq=3 value='错卷丁'

弱信号对照：序号 3==3 （True）；键数 4===4（True）；指纹相等=False。

## 复核方法

```sh
# 重跑整套演练（会重建 handover/lab）
python3 handover/drill.py all
# 或分角色执行：交班人准备 / 接班人核对
python3 handover/drill.py prepare
python3 handover/drill.py run
# 独立核对任一源卷的逐文件哈希
find handover/lab/scenes/torn-tail/source -type f -exec sha256sum {} + | sort
python3 handover/drill.py fingerprint handover/lab/scenes/torn-tail/source
```

本报告所有结论均来自上述证据 JSON；裁决逻辑见 `handover/drill.py` 的 `decide_*`。
