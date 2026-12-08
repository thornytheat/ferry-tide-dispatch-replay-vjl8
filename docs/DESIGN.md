# 海峡客滚轮渡配载推荐特征升版兼容与潮位兜底引擎设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐
- 工程定位：面向海峡客滚轮渡码头调度场景的纯标准库配载推荐特征处理与版本治理引擎，串联时序因果截断、多代吃水契约迁移、单趟数值稳健归约、三级潮位断流兜底、批不变特征打包、WAL 乐观锁契约发布与哈希链审计导出。
- 目标场景：轮渡码头调度员在车辆集中滚装作业与潮位计突发断流期间，提交待配载车辆流与实时/残缺水文观测，系统输出无未来装船延误信息穿越、跨版本吃水特征对齐且带航线历史基线兜底的配载推荐特征帧。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `roro_stream_guard` | 严格因果截断过滤未来装船延误与离泊后标签穿越 | `POST /api/v1/stream/guard` | `src/ferry_berth_feats/roro_stream_guard/service.py` | `tests/test_roro_stream_guard.py` |
| `draft_schema_bridge` | v1/v2/v3 吃水（米/英尺）、轴载与跳板坡角桥接及派生特征 DAG 环检 | `POST /api/v1/schema/bridge` | `src/ferry_berth_feats/draft_schema_bridge/service.py` | `tests/test_draft_schema_bridge.py` |
| `tide_welford_stat` | 单趟 Welford 在线均值、方差与 Z 分数归约，防大偏置相消与零方差除零 | `POST /api/v1/tide/welford` | `src/ferry_berth_feats/tide_welford_stat/service.py` | `tests/test_tide_welford_stat.py` |
| `gauge_outage_mux` | 潮位计断流三级兜底多路复用（实测 -> 邻近浮标 -> 航线历史基线）与 OOD 能量拒判 | `POST /api/v1/gauge/mux` | `src/ferry_berth_feats/gauge_outage_mux/service.py` | `tests/test_gauge_outage_mux.py` |
| `stow_batch_packer` | 严格有效槽位掩码隔离的批不变配载特征帧打包 | `POST /api/v1/stow/pack` | `src/ferry_berth_feats/stow_batch_packer/service.py` | `tests/test_stow_batch_packer.py` |
| `ferry_contract_vault` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁契约升版/回滚与下游缓存失效 | `POST /api/v1/contract/upgrade` / `CLI contract` | `src/ferry_berth_feats/ferry_contract_vault/service.py` | `tests/test_ferry_contract_vault.py` |
| `roro_feat_audit` | SHA-256 哈希链特征溯源台账与临时文件 `fsync + os.replace` 原子导出 | `GET /api/v1/audit/chain` / `POST /api/v1/audit/export` | `src/ferry_berth_feats/roro_feat_audit/service.py` | `tests/test_roro_feat_audit.py` |
| `ferry_drift_probe` | 离线 PSI/KS 特征漂移、校准 ECE 与空分片/全负桶安全评测 | `POST /api/v1/probe/drift` / `CLI probe` | `src/ferry_berth_feats/ferry_drift_probe/service.py` | `tests/test_ferry_drift_probe.py` |
| `stow_frame_ledger` | 等待窗口决策、晚到浮标补报因果准入、幂等不可变配载帧发布与读数撤回墓碑/乱序重放防护 | `POST /api/v1/stow/frame/release` / `GET /api/v1/stow/frame` / `POST /api/v1/stow/reading/ingest` / `POST /api/v1/stow/reading/revoke` | `src/ferry_berth_feats/stow_frame_ledger/service.py` | `tests/test_stow_frame_ledger.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 未来装船延误与离泊后状态穿越 | 特征窗口混入 `decision_ts` 之后发生的装船延误或离泊时间导致离线训练与在线预测失真 | 强制剥离未来标签字段，并按统一 UTC 截断 `event_ts <= decision_ts` 的历史事件 | `src/ferry_berth_feats/roro_stream_guard/service.py` | `tests/test_roro_stream_guard.py::TestRoroStreamGuard::test_future_sailing_mutation_never_changes_past_features` |
| 派生特征公式依赖成环 | 新增派生指标引用自身或形成环路导致拓扑计算死循环或栈溢出 | 在特征桥接加载阶段执行三色 DFS 环检测，返回精确环路径并阻断计算 | `src/ferry_berth_feats/draft_schema_bridge/service.py` | `tests/test_draft_schema_bridge.py::TestDraftSchemaBridge::test_derived_graph_cycle_rejected_with_path` |
| 大高程偏置水位与冻结常数通道 | 高程基准 `1e5` 量级下朴素二阶矩相消产生负方差，或传感器卡死常数行除零 | 单趟 Welford 更新均值与平方差累加器，标准差开方内部加入稳定地板 `eps` | `src/ferry_berth_feats/tide_welford_stat/service.py` | `tests/test_tide_welford_stat.py::TestTideWelfordStat::test_large_datum_offset_and_constant_zero_variance` |
| 潮位计断流与极端风暴潮 OOD 异常 | 主站断流时特征置零引发误排，或传感器尖峰噪声以虚高置信度放行 | 三级顺序切换兜底，并结合温度缩放与自由能/Z-范数双门限标记 OOD 拒判 | `src/ferry_berth_feats/gauge_outage_mux/service.py` | `tests/test_gauge_outage_mux.py::TestGaugeOutageMux::test_ood_storm_surge_rejected_with_calibration` |
| 动态补齐批大小影响单条特征 | 混长短车辆清单补齐成批后，补齐槽位噪声参与归一化或跨样本串联 | 在特征打包全链路透传 `valid_mask`，仅聚合有效槽位并锁定只读统计量 | `src/ferry_berth_feats/stow_batch_packer/service.py` | `tests/test_stow_batch_packer.py::TestStowBatchPacker::test_batch_one_equals_padded_batch_eight` |
| 契约并发升版碰撞与不可写路径 | 过期版本号覆盖当前生效契约，或只读/阻塞路径导致 SQLite 直接崩溃 | WAL `BEGIN IMMEDIATE` 校验 `expected_version` 拒绝陈旧提交；阻塞父路径自动回退运行时兜底库 | `src/ferry_berth_feats/contract_wal_db.py` | `tests/test_ferry_contract_vault.py::TestFerryContractVault::test_stale_version_rejected_and_unwritable_fallback` |
| 契约变更后陈旧特征缓存继续命中 | 吃水单位或分箱阈值升版后，桥接、潮位路由或审计摘要仍返回旧缓存结果 | 契约升版与回滚同步生成新 `config_hash` 并主动失效下游三处缓存 | `src/ferry_berth_feats/ferry_contract_vault/service.py` | `tests/test_ferry_contract_vault.py::TestFerryContractVault::test_upgrade_rollback_invalidates_downstream_caches` |
| 离线评估空分片或全负样本分桶 | 空切片或全负例分桶触发 `0/0` 异常导致批量评估中断 | 显式区分空切片、全负桶与单类退化状态码，稳定返回非零防护指标 | `src/ferry_berth_feats/ferry_drift_probe/service.py` | `tests/test_ferry_drift_probe.py::TestFerryDriftProbe::test_empty_slice_and_all_negative_bucket_safe` |
| 主站断流时补报等待与装船时刻冲突 | 按时发帧漏掉晚到浮标读数，死等补报又延误装船 | 以离装船剩余时间的四档纯函数策略计算绝对等待截止时刻，并强制预留装船安全余量 | `src/ferry_berth_feats/stow_frame_ledger/service.py` | `tests/test_stow_frame_ledger.py::TestWaitWindowPolicy` |
| 晚到读数测量时间穿越配载时点 | 补报携带 `measured_ts > stow_decision_ts` 的未来读数污染水文统计与风险分 | 双时钟（测量/到达）独立判定：窗口门控管到达时刻，因果门控管测量时刻，未来测量仅登记排除项 | `src/ferry_berth_feats/stow_frame_ledger/service.py` | `tests/test_stow_frame_ledger.py::TestCausalReadingExclusion::test_future_measured_reading_never_enters_statistics_or_risk` |
| 同配载单并发重试重复发帧 | 多线程/客户端重试产生多份不一致帧，下游无法按原样复核 | 单把 `RLock` 保护的发布状态机 + 规范化帧摘要冻结，重试仅累加 `retry_count` 不消耗新发布序号 | `src/ferry_berth_feats/stow_frame_ledger/service.py` | `tests/test_stow_frame_ledger.py::TestIdempotentFramePublication::test_concurrent_retries_publish_exactly_once` |
| 浮标读数撤回与旧报文乱序重放 | 撤回后旧报文重放复活读数，或撤回不反映到后续配载风险分与降级原因 | 单调序号墓碑记录最高水位，撤回永久压制同序号/旧序号重放，后续配载排除墓碑读数并附加 `BUOY_READING_REVOKED` | `src/ferry_berth_feats/stow_frame_ledger/service.py` | `tests/test_stow_frame_ledger.py::TestTombstoneAndReplay` |

## 4. 核心一致性与工程不变式
- **因果单调与前向不可知**：固定 `decision_ts` 下的车辆配载特征张量仅依赖 `event_ts <= decision_ts` 的记录，任何 `event_ts > decision_ts` 的新增、篡改或删改均不改变历史特征输出。
- **契约版本与配置哈希绑定**：每次契约升版或回滚都会推进单调整数版本号并计算新的 16 位 SHA-256 `config_hash`，所有带缓存的子系统必须以 `(contract_version, config_hash)` 作为缓存键并在变更时整表清空。
- **批不变性与特征值守恒**：单个配载请求的打包输出与混合长度 `batch=8`（含任意极端补齐值且 `valid_mask=0`）中对应槽位的特征向量在浮点误差 `< 1e-9` 内一致。
- **溯源链防篡改连续性**：审计台账每条记录的 `prev_hash` 严格等于前序记录 `entry_hash`，并支持通过临时文件落盘、`fsync` 刷盘与 `os.replace` 原子替换导出。
- **配载帧发布幂等与可复核性**：同一 `order_id` 在任意并发重试下只发布一次，冻结后的 `frame_digest`、帧体与 `publication_seq` 永久不变；发布后的补报只登记供后续配载使用，绝不改写已发帧，`GET` 始终取回同一帧。
- **等待窗口装船安全边界**：等待截止时刻是离装船剩余时间的确定性纯函数，任何策略下 `wait_deadline_ts <= boarding_ts - boarding_safety_margin_sec`（`NO_WAIT` 时截止时刻等于当前时刻）。
- **墓碑单调与重放不可复活**：读数状态仅允许沿 `ACTIVE -> TOMBSTONE` 单向迁移并维护最高 `seq_no`；同序号重复与更旧序号重放均不能覆盖墓碑，未知名先撤回同样阻断其后到达。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库离线自足运行，不依赖第三方包、外网遥测或分布式消息队列。
- 已知非目标范围：不包含船舶稳性水动力有限元求解器，也不包含跨港务局多机房分布式共识锁。
