> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 阅读器猜你喜欢特征版本迁移与新书冷启兜底 (`book_rec_features`)

面向数字阅读推荐精排链路的特征视图版本迁移、Out-of-Fold 防穿越目标编码、新书冷启多级先验兜底、过期分片时效栅栏与血缘审计台账后端服务（纯 Python 3.11 标准库，零第三方依赖）。

## 核心能力

- **长短期阅读分片组装 (`reader_slice_loader`)**：将读者 7 天短期与 90 天长期阅读记录按半衰期衰减加权，支持混长拼批（Batch Invariance）与空书架/零正样本三态安全语义。
- **特征视图版本迁移 (`catalog_version_shim`)**：基于 SQLite WAL 存储特征视图版本元数据，强制半开区间 `[effective_from, effective_to)` 冲突检验与版本号乐观锁提交，并完成字段重命名、类型强转与缺省填充。
- **防穿越目标编码与稳健缩放 (`genre_oof_encoder`)**：按时间截断与确定性 K 折 Out-of-Fold 计算题材、作者与子题材目标编码，采用单趟 Welford 算法消除大偏移方差抵消与零方差除零风险。
- **新书冷启兜底与异常拒识 (`cold_title_fallback`)**：提供「热书观测 → 作者/题材经验贝叶斯先验 → 题材先验 → 视图对齐全局先验」四级兜底，结合温度缩放概率校准与异常阅读时长/翻页速度 OOD 拒识门控。
- **过期分片时效栅栏 (`stale_shard_fence`)**：监测长短期分片水位滞后、时钟前倾偏移与长短水位倒挂，注入确定性降级衰减权重与回退标志。
- **摘要键特征缓存 (`feature_digest_cache`)**：校验特征派生 DAG 无环性，以「视图版本 + Schema 摘要 + 编码器摘要 + 策略摘要 + 上游分片摘要」作为复合缓存键，在版本切换或配置变更后自动失效陈旧缓存。
- **血缘审计台账 (`reading_feat_ledger`)**：核验特征包数量守恒、维度一致、数值有限性与向量摘要完整，落盘 SQLite WAL 台账并支持原子写盘导出 JSON 审计报告。

## 快速运行

本项目仅依赖 Python 3.11 标准库，无需安装任何第三方包：

```bash
# 运行全部单元测试与端到端集成测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行正常样例特征打包演练（输出 JSON）
PYTHONPATH=src python3 -m book_rec_features.cli demo

# 运行脏数据与降级场景演练（空书架、水位倒挂、OOD 异常时长、大偏移/零方差特征）
PYTHONPATH=src python3 -m book_rec_features.cli degraded

# 启动标准库 HTTP 诊断与特征打包服务
PYTHONPATH=src python3 -m book_rec_features.server --host 127.0.0.1 --port 8000
```

## CLI 子命令

- `demo`：使用 `sample_data/bookshelf_events_normal.json` 执行完整 M1–M7 链路。
- `degraded`：使用 `sample_data/bookshelf_events_degraded.json` 执行边界退化与异常处理演练。
- `pack-features --input <json> --db <sqlite_path> [--view <view_id>] [--report <out.json>]`：打包自定义候选特征并写入 SQLite WAL 血缘台账。
- `migrate-view --db <sqlite_path> --to-view <view_id> --expected-revision <rev>`：在乐观锁保护下切换生效特征视图并清理旧版本缓存。

## HTTP API 端点

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/healthz` | 服务健康与 SQLite WAL 状态探测 |
| `GET` | `/routes` | 查看完整路由目录 |
| `GET` | `/api/catalog/views` | 查询已注册特征视图列表与当前生效指针 |
| `POST` | `/api/catalog/migrate` | 乐观锁切换特征视图并触发缓存失效（陈旧版本返回 409） |
| `POST` | `/api/slices/assemble` | 混长阅读分片批不变组装与对账 |
| `POST` | `/api/encoder/fit` | 拟合因果 Out-of-Fold 目标编码器与 Welford 统计量 |
| `POST` | `/api/fallback/evaluate` | 新书冷启先验分级与 OOD 异常时长拒识 |
| `POST` | `/api/fence/inspect` | 长短期分片时效栅栏检测与降级标志注入 |
| `POST` | `/api/cache/sync` | 按当前视图与编码摘要清理过期缓存 |
| `POST` | `/api/features/pack` | 端到端特征打包、守恒核验与台账落盘 |
| `GET` | `/api/ledger/batch?batch_id=<id>` | 查询指定批次的持久化血缘记录 |

## 容器部署

```bash
docker compose up --build
```

容器对外映射宿主机端口 `18315` 至服务端口 `8000`，兼容 Apple Silicon (`linux/arm64`) 与 `linux/amd64`。

## 文档导航

- 架构、数据契约与数值公式规范：[docs/SPEC.md](docs/SPEC.md)
- `docs/ARCHITECTURE.md`：子系统边界、关键工程约束与回归测试索引。
