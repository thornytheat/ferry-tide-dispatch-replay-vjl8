# 海峡客滚轮渡配载推荐特征契约与算法规范 (`SPEC`)

## 1. 数据契约与单位规范

### 1.1 吃水与车辆配载多代 Schema (`v1` / `v2` / `v3`)
- **v1（早期人工港务报单）**：
  - `draft_ft` (float, 英尺) -> 换算公式：`vessel_draft_m = draft_ft * 0.3048`
  - `gross_weight_kg` (float, 千克) + `axle_count` (int >= 1) -> `axle_load_ton = (gross_weight_kg / 1000.0) / axle_count`
  - `apron_delta_cm` (float, 厘米) -> `ramp_slope_deg = atan2(apron_delta_cm / 100.0, ramp_length_m) * 180 / pi`（默认 `ramp_length_m = 14.0`）
- **v2（半自动地磅采集）**：
  - `draft_m` (float, 米), `axle_load_kg` (float, 千克 -> 除 `1000.0` 转吨), `ramp_grade_pct` (float, 坡度百分比 -> `atan(pct / 100.0) * 180 / pi`)
- **v3（标准配载特征帧）**：
  - `vessel_draft_m` (float, 米), `axle_load_ton` (float, 吨), `ramp_slope_deg` (float, 度)
- 所有代际统一输出固定维度结构 `BridgedVehicleFeatures`（float64 数值，单位均归约为米、吨、度、无量纲比率）。

### 1.2 因果时间截断契约
- 所有时间统一解析为 UTC Epoch 秒（`float`），同时支持 `Z`、`+08:00` 及常见 ISO-8601 字符串。
- 严格截断规则：仅保留 `event_ts <= decision_ts` 的观测行；输入载荷中携带的 `actual_departure_ts`、`boarding_delay_min`、`post_sailing_dwell_min`、`actual_ramp_clear_ts` 等未来结果列在特征抽取前一律剥离并计入 `stripped_leak_fields`。
- 浮标读数双时钟约定：`measured_ts` 为物理采样时刻（因果时钟），`received_ts` 为网关到达时刻（摄入时钟）。晚到补报的 `received_ts` 很新但 `measured_ts` 较旧；凡 `measured_ts > stow_decision_ts` 的读数一律不得进入水文统计或风险分，仅登记为 `FUTURE_MEASUREMENT_EXCLUDED` 排除项。

### 1.3 配载帧发布等待窗口与幂等契约
- 等待窗口由离装船的剩余时间 `boarding_ts - now_ts` 纯函数决定，四档策略：
  - `NO_WAIT`（剩余 <= `skip_wait_threshold_sec`，默认 120s）：不等待任何补报，立即发帧保装船；
  - `SHORT_WAIT`（<= `soft_wait_threshold_sec`，默认 600s）：仅等待 `soft_grace_sec`（默认 90s）短宽限；
  - `BOARDED_DEADLINE`（<= `deadline_wait_threshold_sec`，默认 1800s）：等待至 `boarding_ts - boarding_safety_margin_sec`（默认预留 180s）；
  - `FULL_WINDOW`（剩余更充裕）：等待 `max_wait_window_sec`（默认 900s）封顶窗口。
- 任意策略的 `wait_deadline_ts` 都不得越过装船安全边界 `boarding_ts - boarding_safety_margin_sec`。
- 补报只有同时满足 `received_ts <= wait_deadline_ts` 且 `measured_ts <= stow_decision_ts` 才能纳入本单；窗口外补报返回 `LATE_REPORT_AFTER_WINDOW`，不改变已发布帧。
- 同一 `order_id` 的并发/重复发布只产生一帧：帧体经规范化 SHA-256 计算 `frame_digest` 后冻结，重试返回同一摘要与同一 `publication_seq`，仅累加 `retry_count`；带不同 `stow_decision_ts/boarding_ts` 的冲突重放返回 409。
- 浮标读数撤回写入墓碑（`TOMBSTONE`）并记录最高 `seq_no`：后续配载的风险分、兜底层级与降级原因必须反映撤回；同序号或更旧序号的乱序重放返回 `TOMBSTONE_REVIVAL_BLOCKED` / `STALE_REPLAY_IGNORED`，读数永不复活。未知名先撤回时同样预置墓碑，阻断其后首次到达。

## 2. 核心数学公式与数值容限

### 2.1 Welford 单趟在线归约
给定输入序列 $\{x_1, \dots, x_n\}$（针对潮高基准偏置 `1e5` 量级仍保持精度）：
$$\delta_k = x_k - \mu_{k-1}, \quad \mu_k = \mu_{k-1} + \frac{\delta_k}{k}, \quad S_k = S_{k-1} + \delta_k (x_k - \mu_k)$$
总体方差 $\sigma^2 = \max(0.0, S_n / n)$（样本方差 $S_n / (n - 1)$），标准化输出：
$$z(x) = \frac{x - \mu}{\sqrt{\sigma^2 + \varepsilon}}, \quad \varepsilon = 10^{-8}$$
- 数值容限：在 `1e5 + O(1e-2)` 强偏置与常数零方差通道下，相对 50 位 `Decimal` 参考结果绝对误差 `< 1e-7`，绝不产生 `NaN` 或除零异常。

### 2.2 三级潮位兜底与自由能 OOD 拒判
1. **Tier 1 (`LIVE_SENSOR`)**：主潮位计在线且数据时延 `age_min <= max_stale_minutes`，置信度基线 `0.96`。
2. **Tier 2 (`CORRIDOR_BUOY`)**：主站断流或超时，按航线邻近浮标列表顺序选取有效读数，并叠加物理高程补偿 `corridor_buoy_offset_m[buoy_id]`，置信度基线 `0.81`。
3. **Tier 3 (`ROUTE_BASELINE`)**：实测与全部邻近浮标断流时，回退航线历史均值 `(historical_tide_baseline_m, historical_swell_baseline_m)`，置信度基线 `0.58`。
4. **温度缩放与自由能 OOD 门限**：
   - 将状态向量映射到稳定分箱 logits $l_c$，经温度系数 $T > 0$ 缩放计算平滑概率 $p_c = \text{softmax}(l_c / T)$（先减去 $\max_c l_c / T$ 防溢出）。
   - 计算能量分数 $E = -T \log \sum_c \exp(l_c / T)$ 与水文 Z-范数 $Z_{\text{norm}} = \sqrt{z_{\text{tide}}^2 + z_{\text{swell}}^2}$；当 $E > E_{\max}$ 或 $Z_{\text{norm}} > 4.5$ 时判定 `ood_rejected = true` 并给出降权原因码。

### 2.3 批不变配载帧打包与掩码约定
- 打包维度为 `[batch_size, max_slots, feat_dim]`，配套布尔/二进制 `valid_mask`（`1` 为有效待装车槽位，`0` 为补齐槽位）。
- 任意归约（槽位均值、最大轴载压力、有效加权和）仅在 `valid_mask == 1` 的索引上执行；`valid_mask == 0` 位置在输出帧强制清零。
- 不变量：同一车辆清单在 `batch=1` 与混合补齐 `batch=8` 中对应有效槽位的特征差值 $\max |\Delta| < 10^{-9}$。

### 2.4 离线漂移与校准指标
- **PSI**：对基线与当前分布按分箱占比 $p_i, q_i$ 使用平滑底数 $\epsilon = 10^{-6}$ 计算 $\sum_i (q_i - p_i) \ln(q_i / p_i)$。
- **KS**：两经验分布函数最大垂直距离 $\sup_x |F_1(x) - F_2(x)|$。
- **ECE**：按预测概率分箱计算 $\sum_b \frac{n_b}{N} |\text{acc}_b - \text{conf}_b|$；空分片返回 `EMPTY_SLICE`，全负例分桶返回 `ALL_NEGATIVE_BUCKET` 而不发生除零崩溃。

## 3. 退化原因码与错误码表
| 状态/错误码 | 触发模块 | 含义 |
|---|---|---|
| `LEAKAGE_FIELDS_STRIPPED` | `roro_stream_guard` | 输入含未来装船延误或实际离泊列，已隔离剥离 |
| `FUTURE_EVENTS_PRUNED` | `roro_stream_guard` | 已截断 `event_ts > decision_ts` 的未来观测行 |
| `DERIVED_GRAPH_CYCLE` | `draft_schema_bridge` | 派生特征依赖图存在自环或有向环，拒绝加载 |
| `ZERO_VARIANCE_CHANNEL` | `tide_welford_stat` | 通道读数恒定零方差，已启用 `eps` 安全地板 |
| `GAUGE_FALLBACK_BUOY` | `gauge_outage_mux` | 主潮位计断流，已切换走廊邻近浮标读数 |
| `GAUGE_FALLBACK_BASELINE` | `gauge_outage_mux` | 实测与浮标均断流，已兜底至航线历史基线 |
| `OOD_SURGE_REJECTED` | `gauge_outage_mux` | 水文自由能或 Z-范数越界，触发 OOD 拒判 |
| `STALE_CONTRACT_VERSION` | `ferry_contract_vault` | 契约升版/回滚 `expected_version` 过期，乐观锁拒绝 |
| `UNWRITABLE_DB_FALLBACK` | `contract_wal_db` | 指定数据库路径不可写，已切换运行时兜底库 |
| `EMPTY_SLICE` / `ALL_NEGATIVE_BUCKET` | `ferry_drift_probe` | 评估切片为空或无正例样本，已安全跳过除零计算 |
| `LATE_REPORT_ACCEPTED` | `stow_frame_ledger` | 晚到浮标补报在等待窗口内且测量时间合规，已纳入本单 |
| `LATE_REPORT_AFTER_WINDOW` | `stow_frame_ledger` | 补报到达晚于本单等待截止时刻，未纳入且不改变已发帧 |
| `FUTURE_MEASUREMENT_EXCLUDED` | `stow_frame_ledger` | 读数测量时间晚于配载时点，禁止进入水文统计与风险分 |
| `LATE_REPORT_DUPLICATE` | `stow_frame_ledger` | 同序号重复报文，保留既有活动读数或撤回状态 |
| `STALE_REPLAY_IGNORED` | `stow_frame_ledger` | 旧序号乱序重放，低于当前活动序号被忽略 |
| `TOMBSTONE_REVIVAL_BLOCKED` | `stow_frame_ledger` | 读数已撤回，任何重放均不能复活该读数 |
| `BUOY_READING_REVOKED` | `stow_frame_ledger` | 浮标读数撤回墓碑已影响后续配载的兜底与风险分 |
