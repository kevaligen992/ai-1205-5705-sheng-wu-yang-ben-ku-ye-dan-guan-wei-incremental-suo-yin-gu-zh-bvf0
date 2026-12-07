# 规格契约文档 · Biobank Cryo Index

## 1. 模块数据契约与依赖拓扑

本项目采用有向无环图（DAG）模块依赖拓扑，兄弟模块之间仅通过 `contracts.py` 与 `service.py` 公开接口衔接：

- `cryo_rack_ingest`（无内部模块依赖）：输入 `RackDeltaEvent` 与半开 `MaintenanceInterval`，输出 `IngestBatchReport`（含 `ArbitratedRackState`、`ConflictRecord`、`RejectedDelta`）。
- `biobank_index_ledger`（无内部模块依赖）：输入 `LedgerAppendRequest`，输出哈希链 `LedgerEntry` 与 `LedgerAuditReport`。
- `biosafety_dual_index`（依赖 `cryo_rack_ingest.contracts`）：构建世代绑定 `DualIndexSegment`，输出 `DualQueryOutcome` 与 `IndexCacheStats`。
- `dewar_tombstone_map`（依赖 `cryo_rack_ingest.contracts`）：评估 `ThermalExcursionEvent` 与 `DewarMaintenanceWindow`，输出 `TombstoneMask` 与 `WindowOverlapConflict`。
- `aliquot_slot_matcher`（依赖 `biosafety_dual_index`、`dewar_tombstone_map` 门面）：输入 `AliquotMatchQuery`，输出 `MatchOutcome` 与 `RetrievalEvalMetrics`。
- `cryo_gen_committer`（依赖 `cryo_rack_ingest`、`biosafety_dual_index`、`dewar_tombstone_map`、`aliquot_slot_matcher`、`biobank_index_ledger` 门面）：原子持久化 `GenerationSnapshot` 并传播世代切换。
- `thermal_abort_reverter`（依赖 `cryo_rack_ingest`、`dewar_tombstone_map`、`cryo_gen_committer` 门面）：评估失温越限并执行回滚，输出 `RollbackOrder`。

## 2. 存储区与生物安全约束契约

| 温区 ID | 标称温度 | 半开合法区间 `[min_c, max_c)` | 失温越限阈值 |
|---|---:|---:|---:|
| `LN2_VAPOR` | -190.0 C | `[-196.0, -150.0)` | `>= -150.0 C` |
| `MECH_80` | -80.0 C | `[-90.0, -65.0)` | `>= -65.0 C` |
| `FREEZER_20` | -20.0 C | `[-28.0, -12.0)` | `>= -12.0 C` |

- 冻存盒容量契约：`9x9` 固定 81 槽位，`10x10` 固定 100 槽位；强制校验 `free_slots + occupied_slots + reserved_slots + quarantined_slots == capacity`。
- 生物安全等级隔离：`biosafety_level` 取值 `{1, 2, 3}`，启用 `strict_bsl_isolation` 时严禁跨级混放（BSL-3 样本仅可落入 BSL-3 专用冻存盒）。

## 3. 核心数学公式与数值容限

1. **稳定 LogSumExp 与温度缩放 Softmax**：
   $$\text{LSE}(x) = m + \ln \sum_i \exp(x_i - m), \quad m = \max_i x_i$$
   $$p_i = \exp\!\left(\frac{x_i}{T} - \text{LSE}\!\left(\frac{x}{T}\right)\right)$$
   容限：在 `[-800, +800]` 极端 logits 下无 `NaN`/`Inf`，相对 `Decimal` 高精度参考绝对误差 `< 1e-6`。
2. **RRF 与 IPS 纠偏融合**：
   $$S_{\text{RRF}}(d) = w_{\text{ips}}(d) \cdot \left(\frac{w_s}{k + r_s(d)} + \frac{w_d}{k + r_d(d)}\right), \quad w_{\text{ips}}(d) = \min\!\left(4.0, \, \text{pos}(d)^{\alpha}\right)$$
   其中 $r_s(d)$ 与 $r_d(d)$ 分别为稀疏 BM25 车道与稠密热特征余弦相似度车道的严格排名。
3. **空相关集安全评估**：
   当查询的相关黄金集 $|R| = 0$ 时，`NDCG@k = 0.0`、`Recall@k = 0.0`、`MRR = 0.0`，并标记 `empty_relevant_status = "EMPTY_RELEVANT_SET"`。

## 4. 退化与冲突原因码表

| 状态/原因码 | 触发模块 | 含义 |
|---|---|---|
| `SLOT_CONSERVATION_MISMATCH` | `cryo_rack_ingest` | 四类槽位之和不等于 81 或 100 |
| `NEGATIVE_SLOT_COUNT` | `cryo_rack_ingest` | 任意槽位计数为负数 |
| `THERMAL_EXCURSION_BREACH` | `cryo_rack_ingest` | 温度越过所属温区半开上限 |
| `WINDOW_OVERLAP_CONFLICT` | `dewar_tombstone_map` | 同目标冷架维护窗区间交集非空 |
| `STALE_GENERATION_CONFLICT` | `cryo_gen_committer` | 提交携带的 `expected_generation` 落后于当前世代 |
| `STALE_GENERATION_CACHE` | `biosafety_dual_index` | 查询携带过期世代号或过期 `config_hash` |
| `STALE_ROLLBACK_REJECTED` | `thermal_abort_reverter` | 回滚期望世代与当前活跃世代不一致 |
| `NO_CLEAN_ANCESTOR_GENERATION` | `thermal_abort_reverter` | 回滚目标世代缺失或等于当前活跃世代 |
| `TARGET_GENERATION_REVERTED` | `thermal_abort_reverter` | 回退目标世代已被失温撤位（生命周期为 `REVERTED` 或曾作为撤位来源），拒绝切换并保留当前选位结果 |
| `ROLLBACK_COMPLETED` | `thermal_abort_reverter` | 撤位回滚完成，回执含撤位清单、生效旧世代号与对账报告 |

## 5. 失温撤位回执与对账契约（thermal abort receipt）

撤位入口 `ThermalAbortReverterService.revert_on_abort`（HTTP `POST /api/v1/biobank/revert`、CLI `revert`）满足以下不变量：

1. **清单与生效世代可对账**：回执 `RollbackOrder` 的 `removal_box_ids`（兼容字段 `evacuated_box_ids`）按**回退后生效的旧世代快照**级联编译（罐越限→该罐在旧版中的全部盒；架越限→该架全部盒），`effective_generation_id` 沿用被回退的旧世代号（与 `to_generation_id` 相等）。回执内嵌 `reconciliation` 报告，并可经 `ThermalAbortReverterService.reconcile_order` / `POST /api/v1/biobank/reconcile` 复核：指针世代对齐、清单全部被 `TombstoneMask` 覆盖、真实选位检索结果中无泄漏盒。
2. **旧世代号的两份选位结果**：回退复用旧号，同一 `generation_id` 可对应“原发布视图”与“撤位隔离视图”两份选位结果。每次成功撤位分配按生效世代单调递增的 `view_epoch`，回执以 `(receipt_id, effective_generation_id, view_epoch)` 标识视图；`MatchOutcome` 回传 `abort_receipt_id`/`abort_view_epoch`，匹配器缓存键绑定墓碑掩码指纹，杜绝同号旧视图串结果。
3. **健康盒/故障盒并存的隔离裁决**：系统在旧版状态上统一编译级联掩码——故障罐/架下的盒进入撤位清单并被过滤，同版健康罐盒（如 `DEWAR-LN2-01`）保持可检索；裁决模式记录于回执 `metadata.isolation_decision=CASCADE_DEWAR_RACK_TO_EFFECTIVE_VIEW` 与 `retained_healthy_box_ids`。
4. **隔离持久化**：成功回执与 `cryo_isolation_rules`  durable 规则写入共享 SQLite；`DewarTombstoneService` 通过 `isolation_provider` 在每次发版/回滚传播时合并活动规则。服务中断恢复时 `BiobankCryoPipeline.recover_active_view` 以当前活跃快照重建双模索引与掩码；健康罐后续发新版（即使请求不重带越限事件）后，故障罐仍不进入选位。
5. **回执丢失重试幂等**：`RollbackRequest.idempotency_key`（HTTP 体 `idempotency_key`/`request_id`；缺省时由整请求规范指纹派生）唯一标识撤位操作。重试命中已完成回执时原样返回（`idempotent_replay=true`，`replay_count` 递增），不移动指针、不追加账本；账本自身的 `idempotency_key` 去重构成第二道防线。
6. **拒绝回退到已撤位世代**：目标世代状态为 `REVERTED` 或存在以其为 `from_generation_id` 的完成回执时，返回 `TARGET_GENERATION_REVERTED`（HTTP 409），不执行指针切换、不传播、不记账，当前选位索引与结果保持不变。

辅助接口：`GET /api/v1/biobank/abort-receipts`（回执与活动隔离规则清单）、`GET /api/v1/biobank/abort-receipts/{receipt_id}`（原回执文档）、CLI `abort-receipts`。
