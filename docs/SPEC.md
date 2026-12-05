# 技术规格与数据契约 (`docs/SPEC.md`)

## 1. 业务目标与数据流

输入为读者 7 天短期与 90 天长期书架阅读分片、历史交互训练日志、概率校准对以及特征视图版本元数据；输出为经过版本契约校验、Out-of-Fold 防穿越编码、新书冷启多级先验兜底与时效降级标记的精排特征包（`RankingFeaturePackage`），同步落盘 SQLite WAL 血缘台账并支持原子写盘导出 JSON 审计报告。

```text
M2 catalog_version_shim (SQLite WAL 生效视图 + schema_digest)
   ├──► M3 genre_oof_encoder (因果 OOF 目标编码 + Welford 标准化 -> encoder_digest)
   │       └──► M6 feature_digest_cache (视图/编码/策略/分片复合摘要缓存与自动失效)
   ├──► M4 cold_title_fallback (四级冷启先验 + 温度缩放校准 + OOD 拒识)
   ├──► M5 stale_shard_fence (◄── M1 reader_slice_loader)
   └──► M7 reading_feat_ledger (◄── M1, M4, M5, M6: 守恒审计 + WAL 血缘 + 原子 JSON)
```

模块依赖构成严格有向无环图（DAG），所有跨模块调用仅经由公开 `contracts.py`、`service.py` 或 `__init__.py` 门面衔接。

## 2. 特征视图版本契约

系统预置三版递增特征视图（详见 `sample_data/catalog_views_registry.json`），相邻视图采用半开生效区间 `[effective_from, effective_to)`：

| 视图 ID | 版本 | 维度 | 生效区间（UTC 半开） | 关键演化 |
|---|---:|---:|---|---|
| `fv_reader_rank_v1` | 1 | 10 | `[2026-01-01, 2026-04-01)` | 基础衰减时长、完读率、题材/作者 OOF、冷启先验与新鲜度权重 |
| `fv_reader_rank_v2` | 2 | 12 | `[2026-04-01, 2026-07-01)` | 新增 `genre_sub_oof_ctr`、`calibrated_finish_prob` 与旧列名重命名映射 |
| `fv_reader_rank_v3` | 3 | 14 | `[2026-07-01, 2026-12-31)` | 新增 `ood_energy_score` 与 `shard_degraded_flag` |

### 乐观锁更新契约

- `feature_view_versions` 表与 `active_view_pointer` 单例表均维护整型单调递增 `revision_no`。
- 切换生效视图或修改视图规格时，调用方必须提交 `expected_revision`；SQL 语句通过 `WHERE ... AND revision_no = ?` 校验。若影响行数不为 1，立即回滚事务并抛出 `StaleRevisionError`（HTTP 映射为 `409 Conflict`）。

### 打包时窗栅栏与请求级视图绑定（双版共存）

- **全局活跃指针只有一个写入入口**：`active_view_pointer` 仅由迁移入口 `CatalogVersionService.activate_view`（CLI `migrate-view` / `POST /api/catalog/migrate`）在乐观锁保护下提交。特征打包（CLI `pack-features --view`、`POST /api/features/pack` 的 `active_view_id`）收到指定视图时，只构建**请求级临时绑定** `ActiveViewState`（携带该视图的 `schema_digest` 与本次拟合的 `encoder_digest`），绝不 `UPDATE` 全局指针，也不回写编码器摘要。
- **时窗硬核验**：打包解析出所选视图后，必须核验请求时点 `request_ts` 落在该视图半开生效区间 `[effective_from, effective_to)` 内（起点含、终点不含，与区间解析一致）。越界即抛出 `ViewEffectiveWindowError`（原因码 `VIEW_OUTSIDE_EFFECTIVE_WINDOW`）：HTTP 映射 `409 Conflict` 并返回 `view_id/request_ts/effective_from/effective_to`，CLI 输出结构化错误到 stderr 并以退出码 `2` 结束；拒绝发生在任何特征计算、缓存写入与台账落盘之前。
- **缓存按视图血缘隔离**：缓存键为「视图 + Schema 摘要 + 编码器摘要 + 策略摘要 + 上游分片摘要」复合键；`lookup` 的同读者/同书陈旧清扫与打包时的 `reconcile_request_view` 都以 `view_id` 精确限定，只淘汰**同一视图血缘内**的漂移条目，绝不删除其他共存视图（如灰度中的 v2/v3 或历史重放的 v1）缓存。
- **迁移才触发全站切换失效**：仅当迁移入口成功提交新全局指针后，才调用 `synchronize_with_view` 淘汰与新活跃视图/Schema/编码器不一致的全部缓存；乐观锁失败时提交事务回滚，不执行任何淘汰，旧版指针与旧版特征缓存完整保留。
- **迁移血缘台账**：每次成功迁移在同一 SQLite WAL 库的 `view_migration_lineage` 表落盘一条血缘记录（`lineage_id`、`from_view_id/from_revision_no`、`to_view_id`、`expected_revision`、`committed_revision_no`、双方 `schema_digest`、`encoder_digest`、淘汰/剩余缓存数、`created_at_ts`，状态 `COMMITTED`），并随 `migrate-view` 输出与 `GET /api/catalog/views` 的 `migration_lineage` 字段返回；失败的陈旧提交不写血缘、不产生迁移跃迁。

## 3. 核心数学公式与数值容限

### 3.1 指数衰减分片聚合与批不变性（M1）

对单条有效阅读事件（满足 `min_valid_duration_sec <= read_sec <= max_valid_duration_sec` 且处于对应时间窗内），衰减分钟数为：

$$w(e) = \frac{\min(\text{read\_sec}, d_{\max})}{60} \cdot \exp\left(-\ln 2 \cdot \frac{\max(0, t_{\text{ref}} - t_e)}{H}\right)$$

其中 $H$ 分别为短期半衰期（默认 36h）与长期半衰期（默认 360h）。在混长拼批 `assemble_padded_batch` 中，所有补齐位置携带显式布尔掩码 `mask[i][j] = False`，所有求和与分母计数仅对有效位累加，确保 `max |batch_1 - batch_N| <= 1e-9`。

空书架三态约定：
- `EMPTY_SHELF`：有效事件数为 0，`completion_rate = 0.0`、`positive_engagement_score = 0.0`、`empty_bucket_flag = True`。
- `ZERO_POSITIVE_READS`：存在有效事件但完读率达标正样本为 0，`positive_engagement_score = 0.0`、`empty_bucket_flag = True`，避免 `0/0`。
- `ACTIVE_HISTORY`：至少存在 1 条正样本阅读记录。

### 3.2 因果 Out-of-Fold 目标编码与 Welford 标准化（M3）

- **因果截断**：在拟合任何统计量前，严格剔除 `event_ts > cutoff_ts` 的未来交互。
- **K 折防穿越**：按 `SHA256(seed:interaction_id) mod K` 分配折号；第 $k$ 折样本的编码仅由其余 $K-1$ 折计算：

$$\hat{r}_{\text{oof}}(c) = \frac{\text{pos}_{-k}(c) + m \cdot \bar{y}_{-k}}{\text{cnt}_{-k}(c) + m}$$

当 $\text{cnt}_{-k}(c) < \text{min\_category\_support}$ 时直接回退至 $\bar{y}_{-k}$。

- **Welford 单趟方差与标准化**：在线更新 $\mu_n = \mu_{n-1} + (x_n - \mu_{n-1})/n$ 与 $M_{2,n} = M_{2,n-1} + (x_n - \mu_{n-1})(x_n - \mu_n)$，总体方差 $\sigma^2 = \max(0, M_2 / n)$。标准化公式将 $\varepsilon$ 置于根号内部：

$$z = \begin{cases} 0.0, & \sigma^2 \le 10^{-15} \\ \dfrac{x - \mu}{\sqrt{\sigma^2 + \varepsilon}}, & \text{otherwise} \end{cases}$$

### 3.3 温度缩放校准与 OOD 拒识（M4）

- 通过对数网格 + 黄金分割搜索最小化验证对的二元负对数似然（NLL），求得最优温度 $T^* > 0$，校准概率为 $\hat{p} = \sigma(\text{logit} / T^*)$，降低预期校准误差（ECE）。
- 异常阅读能量分数综合超长时长、异常翻页速率与极端 Logit 幅度：

$$E = \ln\left(1 + 4 r_{\text{dur}}^2\right) + \ln\left(1 + 4 r_{\text{speed}}^2\right) + 0.65 \cdot \max(0, |\text{logit}| - 3.5)$$

触发任一硬规则或 $E > \tau_{\text{ood}}$ 时标注 `OOD_REJECTED` 并将输出置信度截断至 `ood_confidence_cap`。

## 4. 退化与异常原因码

| 模块 | 原因码 / 状态码 | 含义与处置 |
|---|---|---|
| M1 | `EMPTY_SHELF` / `ZERO_POSITIVE_READS` | 空书架或零正样本阅读记录，输出零安全有限特征并标记空桶 |
| M2 | `EFFECTIVE_INTERVAL_OVERLAP` | 半开生效时间区间重叠，拒绝注册并返回冲突区间 |
| M2 | `STALE_REVISION` | 提交版本号落后于 SQLite WAL 当前版本，拒绝覆盖 |
| M2 | `VIEW_OUTSIDE_EFFECTIVE_WINDOW` | 打包请求时点不在所选视图 `[effective_from, effective_to)` 内，拒绝打包（HTTP 409 / CLI 退出码 2） |
| M4 | `OOD_DURATION_NEGATIVE` / `OOD_DURATION_SPIKE` | 负时长或超长挂机时长，触发拒识并封顶概率 |
| M4 | `OOD_SPEED_IMPOSSIBLE` / `OOD_ENERGY_EXCEEDED` | 翻页速率异常或综合 OOD 能量超限，触发拒识 |
| M5 | `STALE_SHORT_SHARD` / `STALE_LONG_SHARD` | 短/长期分片滞后超出 SLA 栅栏，乘以降级权重 |
| M5 | `SHARD_WATERMARK_INVERSION` | 短期分片水位早于长期快照水位，强制降级短期特征 |
| M5 | `SHORT_CLOCK_SKEW_FUTURE` / `MISSING_SHORT_WATERMARK` | 时钟前倾异常或缺失水位时间戳，进入回退态 |
| M6 | `EVICTED_VERSION_DRIFT` / `EVICTED_CONFIG_DRIFT` | 视图版本或编码配置摘要漂移，淘汰旧缓存并强制重算 |

## 5. 台账守恒与持久化不变量

1. **缓存分桶守恒**：`total_packages == cache_hits + cache_recomputed`。
2. **冷启处置守恒**：`total_packages == warm_served + cold_fallback + ood_rejected`。
3. **维度与有限性不变量**：所有特征包向量长度等于当前生效视图特征列数，且不存在 `NaN`/`Inf`。
4. **原子导出不变量**：JSON 审计报告通过同目录临时文件 + `fsync` + `os.replace` 写入，不遗留半写文件或 `.tmp` 残片。
5. **指针稳定与多版共存不变量**：单次指定视图打包前后，`active_view_pointer` 的 `active_view_id/revision_no` 必须逐字节不变；`feature_digest_entries` 中其他 `view_id` 的行不得被该次打包删除；各视图缓存命中分桶守恒仍满足第 1 条。
6. **迁移血缘与失败保留不变量**：每次成功的乐观锁迁移恰有一条 `view_migration_lineage`（`COMMITTED`，`committed_revision_no = expected_revision + 1`）；陈旧/未知目标提交后指针行与既有缓存行数保持不变，且不新增血缘记录。
