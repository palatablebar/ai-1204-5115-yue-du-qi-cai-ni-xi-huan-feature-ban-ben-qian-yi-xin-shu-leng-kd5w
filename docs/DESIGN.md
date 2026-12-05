# 系统设计文档 · 阅读器猜你喜欢特征版本迁移与新书冷启兜底（`book_rec_features`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：通过 SQLite WAL 维护特征视图版本与乐观锁迁移，联动因果 Out-of-Fold 防穿越目标编码、Welford 稳健标准化、新书冷启多级先验与 OOD 异常时长拒识、过期分片时效栅栏、摘要键缓存失效及血缘守恒审计台账，输出确定性精排特征包。
- 使用者与场景：推荐特征平台与精排模型工程师在在线阅读器猜你喜欢场景下，安全灰度升级特征视图 Schema、隔离脏阅读分片与冷启新书并核验全链路血缘一致性。
- **业务对象与输出**：对象：阅读器书架长短期阅读分片与特征视图版本元数据；结果：经过版本契约校验与新书冷启兜底的精排特征包
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 长短期阅读分片加载与批组装 | 读取读者长短期书架分片并执行混长批不变特征组装 | `POST /api/slices/assemble` | `src/book_rec_features/reader_slice_loader/contracts.py` `src/book_rec_features/reader_slice_loader/slice_assembler.py` `src/book_rec_features/reader_slice_loader/service.py` | `tests/test_reader_slice_loader.py` |
| 特征视图版本迁移与乐观锁适配 | 校验视图半开生效区间、打包时窗栅栏、请求级视图绑定、乐观锁提交切换与迁移血缘 | `POST /api/catalog/migrate`、`POST /api/features/pack`（`active_view_id`） | `src/book_rec_features/catalog_version_shim/contracts.py` `src/book_rec_features/catalog_version_shim/version_migrator.py` `src/book_rec_features/catalog_version_shim/service.py` `src/book_rec_features/cli.py` | `tests/test_catalog_version_shim.py` `tests/test_view_coexistence_acceptance.py` |
| 题材作者防穿越编码与稳健缩放 | 拟合因果 K 折 Out-of-Fold 目标编码与 Welford 标准化 | `POST /api/encoder/fit` | `src/book_rec_features/genre_oof_encoder/contracts.py` `src/book_rec_features/genre_oof_encoder/oof_welford.py` `src/book_rec_features/genre_oof_encoder/service.py` | `tests/test_genre_oof_encoder.py` |
| 新书冷启多级兜底与异常拒识 | 执行四级先验兜底、温度缩放概率校准与 OOD 阅读行为拒识 | `POST /api/fallback/evaluate` | `src/book_rec_features/cold_title_fallback/contracts.py` `src/book_rec_features/cold_title_fallback/prior_calibrator.py` `src/book_rec_features/cold_title_fallback/service.py` | `tests/test_cold_title_fallback.py` |
| 过期分片时效栅栏与降级标志 | 检测长短期分片滞后、水位倒挂与时钟偏移并注入衰减标志 | `POST /api/fence/inspect` | `src/book_rec_features/stale_shard_fence/contracts.py` `src/book_rec_features/stale_shard_fence/freshness_guard.py` `src/book_rec_features/stale_shard_fence/service.py` | `tests/test_stale_shard_fence.py` |
| 摘要键特征缓存与派生图校验 | 校验特征派生 DAG 无环性；复合键按视图/编码摘要隔离，同视图漂移淘汰、他版缓存共存 | `POST /api/cache/sync` | `src/book_rec_features/feature_digest_cache/contracts.py` `src/book_rec_features/feature_digest_cache/digest_store.py` `src/book_rec_features/feature_digest_cache/service.py` | `tests/test_feature_digest_cache.py` `tests/test_view_coexistence_acceptance.py` |
| 精排特征血缘台账与守恒审计 | 核验数量与维度守恒、落盘 SQLite WAL 台账并原子导出 JSON | `POST /api/features/pack` | `src/book_rec_features/reading_feat_ledger/contracts.py` `src/book_rec_features/reading_feat_ledger/provenance_audit.py` `src/book_rec_features/reading_feat_ledger/service.py` | `tests/test_reading_feat_ledger.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 版本生效时间窗重叠控制 | 两个特征视图的生效时间区间发生重叠；直觉处理易导致：查询某时刻特征视图结果不确定，取到哪版靠扫描顺序 | 声明半开区间 `[effective_from, effective_to)`，注册前逐一检测交集并抛出 `IntervalOverlapError` | `src/book_rec_features/catalog_version_shim/version_migrator.py:21` | `tests/test_catalog_version_shim.py::TestCatalogVersionShim::test_overlapping_effective_intervals_rejected` |
| 并发更新乐观锁冲突拦截 | 并发运维或滞后请求使用旧版本号覆盖新特征视图；直觉处理易导致：后到达的陈旧提交静默回滚生效视图，导致线上特征错位 | SQLite WAL 事务内强制 `WHERE revision_no = expected_revision` 乐观锁更新，陈旧提交抛出 `StaleRevisionError` | `src/book_rec_features/catalog_version_shim/version_migrator.py:219` | `tests/test_catalog_version_shim.py::TestCatalogVersionShim::test_optimistic_lock_rejects_stale_active_view_commit` |
| 单趟方差归约与零方差保护 | 阅读速度等数值特征含大常数偏移（`1e6 + delta`）或全常数列；直觉处理易导致：朴素 `E[x^2] - E[x]^2` 出现灾难性抵消致负方差/NaN，常数列除零崩溃 | 单趟 Welford 在线方差归约并将 `eps` 置于 `sqrt(var + eps)` 内，零方差列置标并安全归零 | `src/book_rec_features/genre_oof_encoder/oof_welford.py:19` | `tests/test_genre_oof_encoder.py::TestGenreOofEncoder::test_welford_huge_offset_resists_catastrophic_cancellation` |
| 时序防穿越与折外隔离 | 全量数据先算题材/作者目标编码或混入未来交互时间戳；直觉处理易导致：验证集与未来标签信息穿越至训练特征，导致离线指标虚高、线上退化 | 强制按 `cutoff_ts` 截断未来记录，且每条训练样本仅由其余 K-1 折 Out-of-Fold 统计量编码 | `src/book_rec_features/genre_oof_encoder/oof_welford.py:113` | `tests/test_genre_oof_encoder.py::TestGenreOofEncoder::test_future_interactions_never_leak_past_cutoff` |
| 空集与零正样本安全评测 | 新读者空书架或历史阅读全为未完读负样本；直觉处理易导致：直接计算完读率或正样本占比触发 `0/0` 异常，或静默混入有效桶扭曲均值 | 显式区分 `EMPTY_SHELF`、`ZERO_POSITIVE_READS`、`ACTIVE_HISTORY` 三态，零安全输出并记录空桶计数 | `src/book_rec_features/reader_slice_loader/slice_assembler.py:141` | `tests/test_reader_slice_loader.py::TestReaderSliceLoader::test_zero_positive_reads_no_div_zero` |
| 置信度校准与分布外拒识 | 未校准过自信 Logits 直接放行，且对挂机超长时长/异常翻页速度给高分；直觉处理易导致：分布外异常阅读行为拿到 0.99 预测概率污染排序，且校准误差偏高 | 黄金分割温度缩放优化 NLL/ECE，结合时长/速率/能量 OOD 门控显式拒识并封顶输出概率 | `src/book_rec_features/cold_title_fallback/prior_calibrator.py:129` | `tests/test_cold_title_fallback.py::TestColdTitleFallback::test_ood_extreme_duration_and_speed_rejected_and_capped` |
| 单条与拼批推理结果一致性 | 长短历史读者混长拼批后补齐槽位渗入衰减聚合；直觉处理易导致：同一读者在 `batch=1` 与 `batch=N` 下算出的衰减时长与完读率不一致 | 逐元素传播显式有效掩码且严禁跨行统计，`batch=1` 与混长 `batch=N` 最大误差 `< 1e-9` | `src/book_rec_features/reader_slice_loader/slice_assembler.py:261` | `tests/test_reader_slice_loader.py::TestReaderSliceLoader::test_batch_invariance_mixed_length_padding` |
| 版本与参数变更缓存自动失效 | 特征派生图成环或视图/编码超参改动后静默命中旧缓存；直觉处理易导致：派生图死循环，或切换视图/平滑参数后仍返回旧版本特征包 | DFS 三色环检测拒绝循环派生图；缓存键绑定视图/Schema/编码/策略/上游摘要，同一视图血缘内漂移立即淘汰重算，跨视图条目保留以支持双版共存 | `src/book_rec_features/feature_digest_cache/digest_store.py:66` | `tests/test_feature_digest_cache.py::TestFeatureDigestCache::test_same_view_schema_drift_evicts_and_forces_recompute` |
| 指定视图打包污染全局指针与他版缓存 | 打包收到 `--view`/请求体视图时直接 `activate_view` 改写单例指针并执行全站缓存淘汰，且不核生效时窗；读请求硬绑单指针撑不起双版推荐共存 | 指定视图仅生成请求级 `ActiveViewState` 绑定，打包全程不写全局指针；先核验 `request_ts ∈ [effective_from, effective_to)` 否则抛 `ViewEffectiveWindowError`；lookup 陈旧清扫与 `reconcile_request_view` 按 `view_id` 隔离 | `src/book_rec_features/cli.py::_resolve_pack_binding` | `tests/test_view_coexistence_acceptance.py::TestViewCoexistenceAcceptance::test_explicit_view_pack_preserves_global_pointer_and_coexists_cache` |
| 迁移无血缘与失败误删旧版特征 | 迁移若先清缓存再提交，或绕过乐观锁/不落审计，陈旧提交会让线上特征错位且旧版缓存被删 | 迁移唯一入口 `migrate_active_view` 先经 `activate_view` 乐观锁提交，成功后才全局淘汰并写 `view_migration_lineage`；`StaleRevisionError` 时事务回滚、不淘汰、不写血缘，旧版指针与缓存保留 | `src/book_rec_features/cli.py::ReaderFeaturePipeline::migrate_active_view` | `tests/test_view_coexistence_acceptance.py::TestViewCoexistenceAcceptance::test_migration_uses_optimistic_lock_records_lineage_and_failure_keeps_old` |

## 4. 核心不变式与一致性约束

- 跨模块版本传播（全局迁移路径）：`catalog_version_shim` 经乐观锁提交新视图版本至 SQLite WAL 并写 `view_migration_lineage` 后，`genre_oof_encoder` 产出新 `encoder_digest`，`feature_digest_cache` 对齐新指针淘汰全部非匹配缓存，`cold_title_fallback` 切换至新视图先验维度，`reading_feat_ledger` 落盘完整一致的血缘记录。
- 请求级指定视图路径：单次打包携带视图时只做请求级绑定与时窗核验，编码器摘要与缓存键均按该视图派生，全局指针与他版缓存保持不变，从而支持双版推荐灰度共存。
- 批不变性不变量：混长拼批与单条推理的数值最大绝对误差 `< 1e-9`。
- 守恒与有限性不变量：`total_packages == cache_hits + cache_recomputed == warm_served + cold_fallback + ood_rejected`，且所有输出向量无 `NaN`/`Inf`、维度与生效视图完全对齐。

## 5. 运行边界与非目标范围

- 不包含分布式在线 KV 存储集群（如 Redis/RocksDB 网络客户端）与 GPU 深度学习精排模型前向推理，聚焦单机 SQLite WAL 状态一致性与纯标准库特征工程验证。
