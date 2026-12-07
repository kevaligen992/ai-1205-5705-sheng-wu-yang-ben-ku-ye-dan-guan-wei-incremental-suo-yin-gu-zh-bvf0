# 架构与核心设计 · Biobank Cryo Index (`biobank_cryo_index`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：面向生物样本库 Vapor-phase LN2（-190C）、-80C 机械冷柜与 -20C 冻存区，实现 9x9/10x10 冻存盒余位增量冲突裁决、BSL-1/2/3 隔离双模倒排+数值范围索引、失温（-150C 越限）级联墓碑屏蔽、SQLite WAL 乐观锁世代快照发版/回滚，以及稳定 LogSumExp 概率校准与 RRF/IPS 多路融合检索。
- **业务场景**：生物样本库自动化调度系统与温控守护进程在样本入库选位、跨区余位检索及液氮罐失温告警时完成毫秒级可回滚状态切换与全链路审计。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `冻存盒增量流与冲突裁决` | 校验 9x9/10x10 槽位守恒与半开温区窗并确定性裁决同盒规则冲突 | `src/biobank_cryo_index/cryo_rack_ingest/rack_stream.py` `src/biobank_cryo_index/cryo_rack_ingest/contracts.py` `src/biobank_cryo_index/cryo_rack_ingest/service.py` | `tests/test_cryo_rack_ingest.py` |
| `生物安全双模倒排数值索引` | 按 BSL-1/2/3 严格隔离构建倒排倒排表与 bisect 温区数值段索引 | `src/biobank_cryo_index/biosafety_dual_index/dual_segment.py` `src/biobank_cryo_index/biosafety_dual_index/contracts.py` `src/biobank_cryo_index/biosafety_dual_index/service.py` | `tests/test_biosafety_dual_index.py` |
| `液氮罐失温墓碑与维护窗` | 失温越限级联屏蔽罐/架/盒并处理半开维护窗重叠冲突 | `src/biobank_cryo_index/dewar_tombstone_map/dewar_tombstone.py` `src/biobank_cryo_index/dewar_tombstone_map/contracts.py` `src/biobank_cryo_index/dewar_tombstone_map/service.py` | `tests/test_dewar_tombstone_map.py` |
| `液氮槽世代快照乐观锁提交` | 基于 SQLite WAL 乐观版本号原子发版快照并跨模块失效缓存 | `src/biobank_cryo_index/cryo_gen_committer/snapshot_committer.py` `src/biobank_cryo_index/cryo_gen_committer/contracts.py` `src/biobank_cryo_index/cryo_gen_committer/service.py` | `tests/test_cryo_gen_committer.py` |
| `样本位混合召回与概率校准` | 融合 BM25 与热稳定特征向量，执行 RRF/IPS 融合、LogSumExp 校准与安全指标评估 | `src/biobank_cryo_index/aliquot_slot_matcher/slot_retriever.py` `src/biobank_cryo_index/aliquot_slot_matcher/contracts.py` `src/biobank_cryo_index/aliquot_slot_matcher/service.py` | `tests/test_aliquot_slot_matcher.py` |
| `失温告警撤位回滚器` | 评估失温越限影响并乐观锁定回切至洁净父世代同时保留异常罐墓碑；撤位回执清单/生效世代与选位索引对账、旧世代号视图纪元、回执幂等重试与已撤位世代回退拦截 | `src/biobank_cryo_index/thermal_abort_reverter/abort_rollback.py` `src/biobank_cryo_index/thermal_abort_reverter/receipt_store.py` `src/biobank_cryo_index/thermal_abort_reverter/reconciliation.py` `src/biobank_cryo_index/thermal_abort_reverter/contracts.py` `src/biobank_cryo_index/thermal_abort_reverter/service.py` | `tests/test_thermal_abort_reverter.py` `tests/test_thermal_abort_reconciliation.py` |
| `不可变世代账本与守恒核验` | 追加 SHA-256 哈希链审计条目、幂等去重并核验全库槽位守恒 | `src/biobank_cryo_index/biobank_index_ledger/cryo_ledger.py` `src/biobank_cryo_index/biobank_index_ledger/contracts.py` `src/biobank_cryo_index/biobank_index_ledger/service.py` | `tests/test_biobank_index_ledger.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 同一冻存盒同时命中多条增量规则：按 `(-rule_priority, -op_precedence, -seq_no, event_id)` 确定性裁决并输出 `ConflictRecord` | `src/biobank_cryo_index/cryo_rack_ingest/rack_stream.py:38` | `tests/test_cryo_rack_ingest.py::TestCryoRackIngest::test_rule_conflict_order_invariance` |
| INV-02 | 温区边界与相邻维护窗 `[08:00,10:00)`/`[10:00,12:00)` 边界归属：统一使用半开区间 `[start, end)` 与 `[min_c, max_c)` 判定 | `src/biobank_cryo_index/cryo_rack_ingest/rack_stream.py:33` | `tests/test_cryo_rack_ingest.py::TestCryoRackIngest::test_half_open_maintenance_window_boundary` |
| INV-03 | 同目标冷架维护政策窗时间段重叠：检测 `max(start) < min(end)` 冲突并按 `version_id` 降序裁决且产出 `WindowOverlapConflict` | `src/biobank_cryo_index/dewar_tombstone_map/dewar_tombstone.py:24` | `tests/test_dewar_tombstone_map.py::TestDewarTombstoneMap::test_overlapping_windows_detected_and_resolved_by_version` |
| INV-04 | 并发提交或滞后回滚持旧世代号覆盖新世代：SQLite WAL `BEGIN IMMEDIATE` 校验 `expected_generation == active_generation_id`，不符即拒绝 | `src/biobank_cryo_index/cryo_gen_committer/snapshot_committer.py:162` | `tests/test_cryo_gen_committer.py::TestCryoGenCommitter::test_stale_generation_commit_is_rejected` |
| INV-05 | 极端热失配或紧急度 Logits 达 `±800`：先减去局部最大值 `max(x)` 再执行 LogSumExp 与温度缩放 Softmax，与 `Decimal` 参考误差 `<1e-6` | `src/biobank_cryo_index/aliquot_slot_matcher/slot_retriever.py:20` | `tests/test_aliquot_slot_matcher.py::TestAliquotSlotMatcher::test_logsumexp_extreme_logits_matches_decimal_oracle` |
| INV-06 | 失温全屏蔽导致 BSL-3 查询无任何相关冻存盒：显式识别 `EMPTY_RELEVANT_SET`，返回 `0.0` 并独立统计 `empty_relevant_count` | `src/biobank_cryo_index/aliquot_slot_matcher/slot_retriever.py:128` | `tests/test_aliquot_slot_matcher.py::TestAliquotSlotMatcher::test_zero_relevant_slot_eval_safe_without_zero_division` |
| INV-07 | BM25 分数与余弦相似度尺度差异大且存在首屏曝光偏置：采用 RRF 秩融合/Z-Score 校准与 IPS 逆倾向加权纠偏，单路常数倍缩放不改排序 | `src/biobank_cryo_index/aliquot_slot_matcher/slot_retriever.py:86` | `tests/test_aliquot_slot_matcher.py::TestAliquotSlotMatcher::test_rrf_fusion_invariant_to_lane_scale_multiplier` |
| INV-08 | 发版、回滚或 BM25 参数变更后旧查询缓存未失效：以 `(generation_id, config_hash, upstream_digest)` 绑定并级联失效双模索引、墓碑与匹配器缓存 | `src/biobank_cryo_index/biosafety_dual_index/dual_segment.py:160` | `tests/test_biosafety_dual_index.py::TestBiosafetyDualIndex::test_generation_and_config_hash_cache_invalidation` |
| INV-09 | 撤位回执的撤位清单与生效旧世代必须与选位索引对账：清单按回退后旧快照级联编译，回执内嵌 `reconciliation`（指针对齐 + 墓碑覆盖 + 真实检索零泄漏），检索结果回传 `abort_receipt_id/view_epoch` 且匹配器缓存键绑定掩码指纹 | `src/biobank_cryo_index/thermal_abort_reverter/reconciliation.py` `src/biobank_cryo_index/aliquot_slot_matcher/slot_retriever.py:249` | `tests/test_thermal_abort_reconciliation.py::TestReceiptReconciliation::test_receipt_list_and_effective_generation_reconcile_with_index` |
| INV-10 | 回退沿用旧世代号导致同号两份选位结果：每次撤位分配按生效世代递增的 `view_epoch`，回执与 `TombstoneMask`/`MatchOutcome` 共同标注 `(receipt_id, view_epoch)`；健康盒保留、故障罐级联隔离由系统在旧视图上统一裁决 | `src/biobank_cryo_index/thermal_abort_reverter/abort_rollback.py` `src/biobank_cryo_index/dewar_tombstone_map/dewar_tombstone.py:79` | `tests/test_thermal_abort_reconciliation.py::TestReceiptReconciliation::test_reused_generation_number_gets_distinct_view_epochs` |
| INV-11 | 故障罐隔离必须跨服务中断恢复与健康罐新版持久生效：撤位回执与 `cryo_isolation_rules` 落 SQLite，墓碑服务经 `isolation_provider` 合并规则，管线启动 `recover_active_view` 重建索引与掩码 | `src/biobank_cryo_index/thermal_abort_reverter/receipt_store.py` `src/biobank_cryo_index/pipeline.py:88` | `tests/test_thermal_abort_reconciliation.py::TestDurableIsolationAcrossRecovery::test_fault_dewar_stays_excluded_after_healthy_commit_and_restart` |
| INV-12 | 回执丢失重试必须返回原回执且不重复记账；回退到已撤位世代必须拒绝切换并保留原选位结果：幂等键命中已完成回执即原样回放（`idempotent_replay`），`REVERTED`/撤位来源目标返回 `TARGET_GENERATION_REVERTED` 且不触碰指针与索引 | `src/biobank_cryo_index/thermal_abort_reverter/abort_rollback.py:150` | `tests/test_thermal_abort_reconciliation.py::TestReceiptReconciliation::test_retry_returns_original_receipt_without_duplicate_ledger` `tests/test_thermal_abort_reconciliation.py::TestRevertHttpContract::test_http_receipt_retry_reconcile_and_aborted_target_guard` |
