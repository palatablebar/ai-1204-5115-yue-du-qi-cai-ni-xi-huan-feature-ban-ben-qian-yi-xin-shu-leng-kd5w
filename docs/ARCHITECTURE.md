# 架构与核心设计 · 阅读器猜你喜欢特征版本迁移与新书冷启兜底 (`book_rec_features`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：通过 SQLite WAL 维护特征视图版本与乐观锁迁移，联动因果 Out-of-Fold 防穿越目标编码、Welford 稳健标准化、新书冷启多级先验与 OOD 异常时长拒识、过期分片时效栅栏、摘要键缓存失效及血缘守恒审计台账，输出确定性精排特征包。
- **业务场景**：推荐特征平台与精排模型工程师在在线阅读器猜你喜欢场景下，安全灰度升级特征视图 Schema、隔离脏阅读分片与冷启新书并核验全链路血缘一致性。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `长短期阅读分片加载与批组装` | 读取读者长短期书架分片并执行混长批不变特征组装 | `src/book_rec_features/reader_slice_loader/contracts.py` `src/book_rec_features/reader_slice_loader/slice_assembler.py` `src/book_rec_features/reader_slice_loader/service.py` | `tests/test_reader_slice_loader.py` |
| `特征视图版本迁移与乐观锁适配` | 校验视图半开生效区间、打包请求时窗栅栏、请求级视图绑定（不改全局指针）、乐观锁提交切换并写迁移血缘 | `src/book_rec_features/catalog_version_shim/contracts.py` `src/book_rec_features/catalog_version_shim/version_migrator.py` `src/book_rec_features/catalog_version_shim/service.py` | `tests/test_catalog_version_shim.py` `tests/test_view_coexistence_acceptance.py` |
| `题材作者防穿越编码与稳健缩放` | 拟合因果 K 折 Out-of-Fold 目标编码与 Welford 标准化 | `src/book_rec_features/genre_oof_encoder/contracts.py` `src/book_rec_features/genre_oof_encoder/oof_welford.py` `src/book_rec_features/genre_oof_encoder/service.py` | `tests/test_genre_oof_encoder.py` |
| `新书冷启多级兜底与异常拒识` | 执行四级先验兜底、温度缩放概率校准与 OOD 阅读行为拒识 | `src/book_rec_features/cold_title_fallback/contracts.py` `src/book_rec_features/cold_title_fallback/prior_calibrator.py` `src/book_rec_features/cold_title_fallback/service.py` | `tests/test_cold_title_fallback.py` |
| `过期分片时效栅栏与降级标志` | 检测长短期分片滞后、水位倒挂与时钟偏移并注入衰减标志 | `src/book_rec_features/stale_shard_fence/contracts.py` `src/book_rec_features/stale_shard_fence/freshness_guard.py` `src/book_rec_features/stale_shard_fence/service.py` | `tests/test_stale_shard_fence.py` |
| `摘要键特征缓存与派生图校验` | 校验特征派生 DAG 无环性；复合键按视图/Schema/编码/策略/上游摘要隔离，同视图漂移淘汰、他版缓存共存 | `src/book_rec_features/feature_digest_cache/contracts.py` `src/book_rec_features/feature_digest_cache/digest_store.py` `src/book_rec_features/feature_digest_cache/service.py` | `tests/test_feature_digest_cache.py` `tests/test_view_coexistence_acceptance.py` |
| `精排特征血缘台账与守恒审计` | 核验数量与维度守恒、落盘 SQLite WAL 台账并原子导出 JSON | `src/book_rec_features/reading_feat_ledger/contracts.py` `src/book_rec_features/reading_feat_ledger/provenance_audit.py` `src/book_rec_features/reading_feat_ledger/service.py` | `tests/test_reading_feat_ledger.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 两个特征视图的生效时间区间发生重叠：声明半开区间 `[effective_from, effective_to)`，注册前逐一检测交集并抛出 `IntervalOverlapError` | `src/book_rec_features/catalog_version_shim/version_migrator.py:21` | `tests/test_catalog_version_shim.py::TestCatalogVersionShim::test_overlapping_effective_intervals_rejected` |
| INV-02 | 并发运维或滞后请求使用旧版本号覆盖新特征视图：SQLite WAL 事务内强制 `WHERE revision_no = expected_revision` 乐观锁更新，陈旧提交抛出 `StaleRevisionError` | `src/book_rec_features/catalog_version_shim/version_migrator.py:219` | `tests/test_catalog_version_shim.py::TestCatalogVersionShim::test_optimistic_lock_rejects_stale_active_view_commit` |
| INV-03 | 阅读速度等数值特征含大常数偏移（`1e6 + delta`）或全常数列：单趟 Welford 在线方差归约并将 `eps` 置于 `sqrt(var + eps)` 内，零方差列置标并安全归零 | `src/book_rec_features/genre_oof_encoder/oof_welford.py:19` | `tests/test_genre_oof_encoder.py::TestGenreOofEncoder::test_welford_huge_offset_resists_catastrophic_cancellation` |
| INV-04 | 全量数据先算题材/作者目标编码或混入未来交互时间戳：强制按 `cutoff_ts` 截断未来记录，且每条训练样本仅由其余 K-1 折 Out-of-Fold 统计量编码 | `src/book_rec_features/genre_oof_encoder/oof_welford.py:113` | `tests/test_genre_oof_encoder.py::TestGenreOofEncoder::test_future_interactions_never_leak_past_cutoff` |
| INV-05 | 新读者空书架或历史阅读全为未完读负样本：显式区分 `EMPTY_SHELF`、`ZERO_POSITIVE_READS`、`ACTIVE_HISTORY` 三态，零安全输出并记录空桶计数 | `src/book_rec_features/reader_slice_loader/slice_assembler.py:141` | `tests/test_reader_slice_loader.py::TestReaderSliceLoader::test_zero_positive_reads_no_div_zero` |
| INV-06 | 未校准过自信 Logits 直接放行，且对挂机超长时长/异常翻页速度给高分：黄金分割温度缩放优化 NLL/ECE，结合时长/速率/能量 OOD 门控显式拒识并封顶输出概率 | `src/book_rec_features/cold_title_fallback/prior_calibrator.py:129` | `tests/test_cold_title_fallback.py::TestColdTitleFallback::test_ood_extreme_duration_and_speed_rejected_and_capped` |
| INV-07 | 长短历史读者混长拼批后补齐槽位渗入衰减聚合：逐元素传播显式有效掩码且严禁跨行统计，`batch=1` 与混长 `batch=N` 最大误差 `< 1e-9` | `src/book_rec_features/reader_slice_loader/slice_assembler.py:261` | `tests/test_reader_slice_loader.py::TestReaderSliceLoader::test_batch_invariance_mixed_length_padding` |
| INV-08 | 特征派生图成环或视图/编码超参改动后静默命中旧缓存：DFS 三色环检测拒绝循环派生图；缓存键绑定视图/Schema/编码/策略/上游摘要，同视图血缘内漂移立即淘汰重算，跨视图条目互不清扫 | `src/book_rec_features/feature_digest_cache/digest_store.py:66` | `tests/test_feature_digest_cache.py::TestFeatureDigestCache::test_same_view_schema_drift_evicts_and_forces_recompute`、`test_cross_view_lookup_keeps_other_views_cache` |
| INV-09 | 单次打包指定视图时改写全局活跃指针或清全站缓存，导致双版推荐无法共存：指定视图只构建请求级绑定，打包不写 `active_view_pointer`；时窗硬核验 `request_ts ∈ [effective_from, effective_to)`；缓存陈旧清扫与对账均按 `view_id` 限定 | `src/book_rec_features/cli.py::_resolve_pack_binding`、`src/book_rec_features/catalog_version_shim/version_migrator.py::evaluate_view_window` | `tests/test_view_coexistence_acceptance.py::TestViewCoexistenceAcceptance::test_explicit_view_pack_preserves_global_pointer_and_coexists_cache`、`test_pack_hard_verifies_effective_window_with_half_open_boundaries` |
| INV-10 | 视图迁移绕过乐观锁/无血缘，或陈旧迁移失败时旧版特征被误删：迁移唯一走 `activate_view` 乐观锁提交，成功后才全局失效并写 `view_migration_lineage`；陈旧提交事务回滚且不触发淘汰/血缘，旧指针与旧缓存保留 | `src/book_rec_features/cli.py::ReaderFeaturePipeline::migrate_active_view`、`src/book_rec_features/catalog_version_shim/version_migrator.py::WalCatalogStore::record_committed_migration` | `tests/test_view_coexistence_acceptance.py::TestViewCoexistenceAcceptance::test_migration_uses_optimistic_lock_records_lineage_and_failure_keeps_old`、`test_cli_pack_and_migrate_entries_acceptance_flow` |
