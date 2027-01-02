# ProofMesh 新一代积分与实验激励微服务（`proofmesh-points`）设计方案

- **文档版本**：v1.0（基于 `ProofMesh Baseline v4.7.0` 编制）
- **编制日期**：2026-12-30
- **目标仓库**：`ProofMesh-org/proofmesh-points`（**Private 私有仓库**，闭源保护计分策略与防刷模型）
- **负责团队**：PM 主站与基础设施组（`@Hengbote`、`@IssacL04`、`@zhu-chen`、`@Crescent12138`）领衔；独立管理端审计与实验看板协同 `@XiaoFeng7418`（`proofmesh-dashboard`）
- **工程准入要求**：PostgreSQL 持久化账本 · 标准接入 `proofmesh-observability`（Vector + ClickHouse + Grafana） · 强制经 **Staging 预发环境**联调对账通过后上线生产

---

## 目录

1. [背景与设计目标](#一背景与设计目标)
2. [老积分方案源码摸底与新老方案对比](#二老积分方案源码摸底与新老方案对比)
3. [总体架构、技术选型与算法黑盒保密设计](#三总体架构技术选型与算法黑盒保密设计)
4. [核心机制设计：五层自洽奖励积分池模型](#四核心机制设计五层自洽奖励积分池模型)
5. [双核心接口规范与「3 小时零 Redis 一致性」设计](#五双核心接口规范与3-小时零-redis-一致性设计)
6. [PostgreSQL 核心数据库表结构草案（DDL）](#六postgresql-核心数据库表结构草案ddl)
7. [管理端积分池可视化与可观测管线对接](#七管理端积分池可视化与可观测管线对接)
8. [延迟性能账本与四阶段落地实施计划图](#八延迟性能账本与四阶段落地实施计划图)
9. [小规模团队（~20 人）怎么做实验？方法论与操作工作流](#九小规模团队20-人怎么做实验方法论与操作工作流)

---

## 一、背景与设计目标

随着 ProofMesh `v4.7.0` 正式投产以及下一代边缘验证 **PMEV（`ProofMesh-Edge-Verifier`）** 进入线上灰度与公测阶段，原有的主站内置静态计分逻辑已无法满足多维度贡献激励与高频策略实验的需求。本次将积分工具从 `pm-host` 控制面彻底拆解为独立微服务 `proofmesh-points`，达成以下六项核心目标：

1. **老模式平滑兼容与多模式热切换**：1:1 兼容老积分计算模式作为基准插件（`legacy_v1`），同时支持多套新实验策略并跑（影子对比、3~5 人小规模白名单实验、新老加权混合），管理端可无停机调节。
2. **算法黑盒与策略闭源**：计分特征工程、CPU Boost 模型权重、池子动态调节系数与防刷判定阈值全部驻留 **Private 私有仓**，对外接口严格脱敏，防止针对明文规则套利刷分。
3. **事前报价（`GET`）+ 事后裁决（`SET`）双接口闭环**：
   - `GET` 接口支持输入一批候选题目（或算力档位）+ 用户及特征上下文，通过轻量 CPU Boost / 策略模型实时输出激励报价；
   - `SET` 接口传入用户与核验凭证（如做题真证出回执、挂验证机健康在线时长凭证），裁决用户是否具备领分资格并原子记账。
4. **3 小时「所见即所得」报价一致性（零 Redis 极简方案）**：用户在 3 小时窗口内查询到的题目/算力得分与最终达成条件领到的得分严格一致，采用 **「L1 进程内存 + L2 PostgreSQL 锁价表兜底」** 实现微秒级命中且服务重启不丢锁价。
5. **机制自洽的多子池奖励系统**：从博弈机制上杜绝“月初刷干月末停摆”“挂机吸干做题预算”“恶意刷 `GET` 锁死奖池”与“空挂烂机器白嫖算力分”。
6. **管理端积分池全透明可观测**：让管理端（`proofmesh-dashboard`）实时看清积分池的水位呼吸曲线、3 小时锁价敞口、每一笔扣减/补水归因以及多组实验模型的发分对比。

---

## 二、老积分方案源码摸底与新老方案对比

### 2.1 原先的方案是怎么做的？（现役代码盘点）

现役源码中，老积分分散在 `ProofMesh` 主仓（`rust/crates/pm-service/src/live/contribution_impact.rs`、`contribution.rs`）与 `ProofMesh-Adapter-Goldbach`（`src/goldbach_report/settlement.rs`）两处：

1. **主站内部贡献分（无池子、无账本的静态明文计件器）**
   - **无积分池、每次查榜全表重算**：数据库里没有独立的积分池或流水账本表；每次请求 `GET /api/leaderboard`，`pm-host` 读取所有未剪枝节点在内存里重算总分（不仅带来 `#789` / `#1240` 的主库扫表压力，且一旦节点树或署名变更，历史分数会被原地改写，缺少审计流水）。
   - **叶子节点固定死分**：仅统计 `status == "VERIFIED"` 的叶子节点，严格按建题时静态填写的 `difficulty` 给固定分：
     - `chore = 2.0 分`
     - `normal = 6.0 分`
     - `hard = 14.0 分`
     - *缺陷*：无论某道 `normal` 题是 1 分钟秒杀的套路水题，还是卡住全队 72 小时、阻塞十余个下游节点的关键瓶颈题，得分永远是 6 分，导致理性参与者优先挑软柿子。
   - **拆题祖先固定抽成 + 字面模板防刷**：`status == "DECOMPOSED"` 的直接父节点获得该叶子分的 `20%`，每向上隔一层减半（`10%`、`5%`…）；若拆题人与解题人为同一人则再打 `2.5 折`（`×0.25`）；把题面中的十进制数字抹去后做 Token 对比，若兄弟子题字符模板完全一致（防枚举拆 `n=1..100`），则该次拆题抽成归 `0`。
   - **挂验证机与过程贡献完全 0 分**：源码硬编码 `effort_score = 0`，挂验证机时长、核验单量、会话活跃时长与有效接力检查点均只作统计展示，不给任何积分。
   - **计算公式 100% 明文公开**：`/api/leaderboard` 直接在返回 JSON 的 `scoring_formula` 字段中把上述计算公式完整明文返回，极易被针对性规避（例如拆题时仅替换一个辅助局部变量名即可绕过同模板检测）。
2. **Goldbach 外部整题回流结算（事后权重切蛋糕）**
   - 仅当整道大题在外部主站最终 `accepted` 后，适配器才将各成员内部 `impact_score` 转换为百万分比整数权重（`round(score * 1_000_000)`）切分外部总分，写入本地 SQLite `score_ledger_events`（支持 `:g2/:g3` 冲正重算）；大题尚未合龙前，中间解题与算力投入无即时池子支撑。

### 2.2 新老方案全方位对比

| 核心维度 | 原先方案（`pm-host` 内置老积分） | 新方案（`proofmesh-points` 独立微服务） |
| :--- | :--- | :--- |
| **预算与池子控制** | **无积分池**（无限印钞计件，发放总量与流速不可控） | **三子池物理隔离 + 连续滴灌补水 + 水位恒温器**（总量可控、丰水促销、枯水护盘永不硬停摆） |
| **定价机制** | 静态难度标签死分（`2 / 6 / 14`） | **基础锚点 × CPU Boost 模型 × 水位恒温系数**（融合卡壳时长、阻塞度、用户画像动态定价） |
| **算法保密性** | Public 仓源码公开 + API 明文返回公式 | **Private 私有仓闭源 + 服务端暗特征拼装 + 接口仅返回不透明报价与粗粒度裁决码** |
| **调用与一致性契约** | 无事前报价，仅事后查榜全表重算 | **`GET` 批量查分锁定 3h 个人单价 + `SET` 准入裁决落账**（L1 内存 + L2 PG 兜底，零 Redis） |
| **激励覆盖范围** | 仅奖励过叶子题与拆题，算力挂机 `0` 分 | **解题攻坚 + 关键拆题/反证 + PMEV 挂验证机有效算力时长 + 研究台悬赏**全覆盖 |
| **实验与兼容能力** | 改一行公式需重新发布 `pm-host` 主控 | **插件化多模式热切换**：内置 `legacy_v1` 兼容老模式，支持影子实验并跑与小规模白名单 A/B |

---

## 三、总体架构、技术选型与算法黑盒保密设计

### 3.1 技术栈选型
- **服务框架**：**Python 3.12 + FastAPI + `uvicorn`（多 worker）+ `uvloop` + `orjson`**
- **推理内核**：**LightGBM / XGBoost / ONNX Runtime（CPU 批量矩阵推理）** + Python 可插拔规则树插件（支持热加载模型权重文件 `.lgb` / `.onnx` 与策略参数 JSON，无需改主框架即可上线新实验）
- **数据库驱动与存储**：**`asyncpg` + PostgreSQL 16**（独立数据库或独立 Schema `pm_points`，承载不可变账本、积分池流水与 3h 锁价兜底表）
- **可观测与环境链**：标准输出结构化 JSON 日志由 **Vector** 采集入 **ClickHouse + Grafana**（`proofmesh-observability`）；部署流水线固定走 **`Staging 预发环境 → Production 生产环境`**

### 3.2 系统全景拓扑与黑盒隔离边界

```mermaid
flowchart TB
  subgraph PublicCallers["公开端与外部调用方 (零算法细节 / 仅见最终分值与裁决结果)"]
    UserClient["Web 前端 / CLI 客户端"]
    Host["pm-host 控制面 (Public 仓)<br/>1. 过题/拆题结案内部推送 SET<br/>2. 读取成员轻量配额快照 (#1352)"]
    PMEV["PMEV 验证面<br/>每 30min 推送验证机在线健康时长与核验量"]
  end

  subgraph PrivateService["proofmesh-points 独立微服务 (Private 私有仓 · 算法黑盒区)"]
    Gateway["双核心 API 层 (FastAPI + orjson)<br/>• GET/POST /v1/quotes (批量题目+用户特征报价)<br/>• POST /v1/claims (SET 准入裁决与实发记账)<br/>• GET /api/leaderboard (兼容老榜单协议, 隐藏明文公式)"]

    L1Cache["L1 进程内 TTL 内存缓存<br/>key=(user_id, target_key, policy_epoch)<br/>TTL = 3 小时 (<0.8ms 命中)"]

    subgraph StrategyCore["多模式实验与 CPU Boost 引擎"]
      PolicyRouter["多模式策略路由器<br/>legacy_v1 | cohort_ab (白名单实验)<br/>shadow_run (后台影子并跑) | hybrid_blend"]
      DarkFeature["服务端暗特征拼装器<br/>(题目卡壳时长/失败次数/阻塞度 + 用户信誉 + 池子实时充盈率)"]
      BoostModel["CPU Boost 向量化计算内核<br/>(LightGBM / XGBoost / ONNX / 恒温乘数)"]
      ClaimJudge["SET 准入与防刷裁决器<br/>(幂等防重 / Host&PMEV签名核验 / 空挂报错节点剔除 / 沙盒硬上限)"]
    end

    PG[("PostgreSQL 16 (pm_points)<br/>• pools & pool_ledger (三子池水位与滴灌流水)<br/>• score_quotes (L2: 3h 锁价重启兜底表)<br/>• credit_ledger (用户不可变积分账本)<br/>• experiment_evaluations (多实验对比记录)")]
  end

  subgraph Governance["管理端透视与统一可观测 (仅限授权管理员)"]
    Dashboard["proofmesh-dashboard (@XiaoFeng7418)<br/>三池水位呼吸曲线 / 3h 敞口 / 实验沙盘热切换"]
    Obs["proofmesh-observability<br/>Vector → ClickHouse → Grafana"]
  end

  UserClient -->|"查分报价 (GET)"| Gateway
  Host & PMEV -->|"内部 HMAC 凭证触发裁决 (SET)"| Gateway
  Host -.->|"短缓存拉取配额快照 (故障自动降级默认配额)"| Gateway
  Gateway <--> L1Cache
  L1Cache <-->|"穿透回填 & UPSERT 持久化"| PG
  Gateway --> PolicyRouter --> DarkFeature --> BoostModel
  Gateway --> ClaimJudge --> PG
  Dashboard <-->|"管理端内部鉴权 API (/admin/v1/*)"| Gateway
  Gateway -->|"结构化结算与池水位日志"| Obs
```

### 3.3 四重算法保密护栏
1. **代码与模型物理隔离**：公开仓（`ProofMesh`、`proofmesh-web`）只保留薄 HTTP 调用客户端，所有特征定义、模型文件、恒温函数与防刷阈值 100% 存放于私有仓 `proofmesh-points`。
2. **暗特征服务端内聚**：外部调用 `GET` 时仅需传 `user_id`、题目/目标 ID 列表与基础公开上下文；核心定价敏感特征（如池子剩余充盈率 $\rho$、反套娃信誉惩罚因子、全网尝试失败热度）均由积分服务在内部异步同步构建，不暴露在请求参数中。
3. **响应彻底去白盒化**：`GET` 仅输出最终整数/一位小数分值与过期时间戳；`SET` 仅输出布尔结论、实发分值与粗粒度业务状态码（如 `GRANTED`、`DUPLICATE_CLAIM`、`INELIGIBLE_FAULTY_UPTIME`）；兼容老接口 `/api/leaderboard` 的 `scoring_formula` 字段统一替换为静态说明 `"Managed by ProofMesh Dynamic Incentive Policy"`。
4. **防高频探测限流**：同一用户对同一题在 3 小时锁价窗口内无论变换非核心参数请求多少次 `GET`，始终命中同一锁定报价，攻击者无法通过微调输入做梯度探测反推内部 CPU Boost 模型权重。

---

## 四、核心机制设计：五层自洽奖励积分池模型

为确保积分池在数学与博弈机制上**既不会月初被刷空停摆，也不会被挂机空转吸干做题预算，更能自动给卡壳难题涨价攻坚**，设计以下五层联动机制：

```mermaid
flowchart TB
  subgraph L1_Pools["第一层 & 第二层：三池物理隔离 + 令牌桶连续滴灌补水"]
    SolvePool["① 解题攻坚池 (大盘 65%)<br/>滴灌速率 +R_solve/h · 蓄水上限 C_solve<br/>内置 15% 锁价兑付缓冲垫"]
    CompPool["② 验证机算力池 (大盘 25%)<br/>滴灌速率 +R_comp/h · 每 30min 定额切片释放<br/>(30% 健康待机保底 + 70% 实干核验瓜分)"]
    ExpPool["③ 实验机动沙盒池 (大盘 10%)<br/>绝对硬上限熔断 (Hard Cap)<br/>专供小规模新模型 A/B 实验溢价补贴"]
  end

  subgraph L3_Pricing["第三层：GET 三因子动态黑盒定价"]
    Base["基础难度锚点 B(i)<br/>(chore=2 / normal=6 / hard=14)"]
    Boost["CPU Boost 个性化与荷兰式时间乘数 M(u,i)<br/>卡壳越久 / 阻塞下游越多 → 自动涨价<br/>秒杀水题 / 自拆自证套娃 → 自动压价"]
    Thermo["池子水位恒温器 Θ(ρ)<br/>丰水期(>1.2) 溢价促销 1.1~1.5x<br/>枯水期(<0.3) 温和降温 0.4~0.8x"]
    FinalQuote["3h 个人软锁定报价 S(u,i)<br/>Round( B(i) × M(u,i) × Θ(ρ) )"]
  end

  subgraph L4_Settle["第四层 & 第五层：软锁价敞口监控 + SET 准入硬核销"]
    Exposure["管理端 3h 潜在锁价敞口预警<br/>(GET 不硬冻死公共池，防恶意脚本刷 GET 瘫痪奖池)"]
    SettleTx["SET 单事务核销与缓冲垫兜底<br/>100% 按 3h 锁定分兑付诚实贡献 → 水位回落驱动新报价自动降温"]
  end

  SolvePool --> Thermo
  ExpPool --> Boost
  Base & Boost & Thermo --> FinalQuote
  FinalQuote --> Exposure
  FinalQuote & CompPool --> SettleTx
```

### 4.1 第一层：三池物理隔离（防跨类挤兑、防新实验失控炸盘）
PostgreSQL `pools` 表在账务上将总预算物理隔离为三个互不挪用的子池：
1. **解题攻坚池（`solve_pool`，参考配比 65%）**：专项用于 `VERIFIED` 证明通过、高价值 `DECOMPOSED` 拆题与有效反证奖励。
2. **验证机算力池（`compute_pool`，参考配比 25%）**：专项用于 PMEV / Verifier 节点挂机有效时长与编译核验单量奖励。**隔离效果**：即使某段时间全队都在构思无人提交新证明，挂机节点也只会分配算力池的额度，绝不会侵蚀解题攻坚池；反之高频交题也不会挤占算力补贴。
3. **实验机动沙盒池（`experiment_pool`，参考配比 10%）**：专项用于小规模新实验模型（如 `boost_exp_v2`）相比基准模式的额外激励差额，设置**绝对硬上限（Hard Cap）**。即便某次实验模型参数调错输出极端高分，触及这 10% 沙盒池上限即自动熔断退回基准模式，主池零风险。

### 4.2 第二层：令牌桶式连续滴灌补水 + 蓄水上限（防月初刷空、月末停摆）
取代“按周/按月一次性注入固定总额”的脉冲模式，采用**按时间连续滴灌（Lazy Token-Bucket Refill）**：
- 每个子池配置 **每小时滴灌速率 $R$** 与 **最大蓄水容量 $C_{\max}$**（惰性计算：每次读写池子时按 $\Delta t \times R$ 自动结算补水并截断至 $C_{\max}$，无需高频定时写库）：
  $$W_{\text{after\_refill}}(t) = \min\Big(C_{\max},\; W(t_0) + R \cdot \frac{t - t_0}{3600}\Big)$$
- **机制优势**：夜间低谷期池子自动蓄水升压，抬高次日悬赏吸引力；白天密集攻坚期水位平缓回落并交由恒温器平滑控速，全年任何时刻都有持续活水。

### 4.3 第三层：水位恒温器 $\times$ 荷兰式卡壳涨价 $\times$ CPU Boost 三因子定价
当用户 $u$ 调 `GET` 查询题目 $i$ 时，内部计算公式定义为：
$$S(u, i) = \text{Round}\Big(\, \text{Clip}\big(B_{\text{base}}(i) \times M_{\text{boost}}(u, i) \times \Theta_{\text{pool}}(\rho_t),\; S_{\min}(i),\; S_{\max}(i)\big) \,\Big)$$

1. **基础锚点 $B_{\text{base}}(i)$**：沿用 `chore=2 / normal=6 / hard=14` 量纲，确保与老积分及 `#1352` 动态租约配额平滑兼容。
2. **CPU Boost 模型乘数 $M_{\text{boost}}(u, i) \in [0.4, 4.0]$（核心实验迭代区）**：
   - *题目侧特征（荷兰式时间拍卖效应）*：节点公开后**无人攻克的卡壳小时数**、历史认领超时/验证失败次数、在证明树 DAG 中阻塞的下游节点数（关键路径权重）、题面 AST 复杂度。**卡壳越久的关键硬骨头，$M_{\text{boost}}$ 随时间自动上涨，直到悬赏高到吸引高手攻克**；而刚拆出来即被秒杀的流水线子题，乘数贴近下限。
   - *用户与关系侧特征*：用户近期有效一次通过率、当前负载、是否与父节点拆题人为同一人或高频互拆对子（用连续特征平滑压制自拆自证套利）。
3. **池子水位恒温系数 $\Theta_{\text{pool}}(\rho_t) \in [0.4, 1.5]$**：
   定义池子充盈率 $\rho_t = \frac{W_{\text{available}}(t)}{W_{\text{target}}}$（例如目标健康水位 $W_{\text{target}} = 0.6 \, C_{\max}$），采用平滑 S 型/分段线性恒温函数：
   $$\Theta_{\text{pool}}(\rho_t) = \text{Clip}\big(0.4 + 0.75 \cdot \rho_t,\; 0.4,\; 1.5\big)$$
   - 当池子充盈（$\rho_t \ge 1.47$）时，$\Theta = 1.5$（**丰水期 1.5 倍溢价促销**，鼓励大家多领题）；
   - 当池子健康（$\rho_t = 0.8$）时，$\Theta = 1.0$（标准定价）；
   - 当短期消耗过猛水位偏低（$\rho_t \le 0.1$）时，$\Theta$ 平滑托底在 $0.4 \sim 0.5$（**枯水期自动温和缩水护盘**，配合连续滴灌补水，**从机制上保证池子永不硬归零拒付**）。

### 4.4 第四层：挂验证机（PMEV）算力池「30% 待机保底 + 70% 实干瓜分」防白嫖机制
针对挂验证机时长给分，若采用“在线 1 小时固定给 $X$ 分”，必然引发两个问题：① 有人开大量低配/故障容器空挂白嫖；② 接入机器变多时直接把算力池发穿。因此采用 **每 30 分钟固定预算切片 $P_{\text{slice}}$（如每半小时全网算力池定额释放 `30 分`）的两段式 `SET` 结算机制**：
1. **准入红线（一票否决）**：在该 30 分钟窗口内，节点心跳在线率须 $\ge 90\%$、沙箱与 `.lcas` 预热自检全绿，且**期间零超时拒单、零 `WORKER_ENV_FAULT` 环境故障**。凡领到真单却报环境故障或超时的空挂劣质节点，当期 `SET` 直接裁决 `granted = false`（得 `0` 分）。
2. **30% 健康待机津贴（Readiness Base，$0.3 \, P_{\text{slice}}$）**：由当期所有通过准入红线的健康在线节点均分（或按机器核数档位加权均分）。深夜无单可跑时，老实挂机备勤的成员稳定获得保底补贴；机器总数增加时单机保底自动稀释，**绝对不超预算**。
3. **70% 实干核验奖金（Verified Work Share，$0.7 \, P_{\text{slice}}$）**：按当期该节点实际完成并通过 PMEV 中心官方 Lean 内核复核的有效工作量 $w_k = \sum (\text{单数} \times \text{档位权重})$ 占全网当期总工作量 $\sum w$ 的比例瓜分（若当期全网无核验任务，则该 70% 自动滚存留回算力池蓄水，不白送空转）。

### 4.5 第五层：3 小时锁价下的「软锁单价 + 15% 兑付缓冲垫」
- **`GET` 软锁个人单价，不硬冻公共池**：用户调 `GET` 时，仅在缓存与 `score_quotes` 表中锁定该用户未来 3 小时攻克该题的成交单价，**不提前扣减公共池可用余额**——彻底免疫“恶意写脚本把全站题目 `GET` 一遍锁死积分池”的拒绝服务攻击。管理端同时汇总当前**已被认领（`LEASED`）节点的 3h 锁定分总和**作为「活跃锁价敞口」实时展示。
- **`SET` 100% 履约与 15% 兑付缓冲垫（Overdraft Reserve）**：子池底部预留 $15\% \, C_{\max}$ 作为锁价兑付缓冲垫。若 3 小时内多名成员集中攻克了丰水期锁定的高分难题，即使常规可用水位不足，系统也允许短暂动用缓冲垫 **100% 按用户 3 小时内查到的锁价全额发分（严守契约一致性）**；与此同时可用水位趋近 0，恒温器立即将后续新查询的 $\Theta_{\text{pool}}$ 压至 `0.4x`，靠每小时滴灌自动将缓冲垫回填补平。

### 4.6 数值推演直观示例
假设解题池目标健康水位 `6,000 分`，滴灌补水 `+100 分/h`：
- **上午 10:00（丰水期，池余额 `8,000 分`，$\rho = 1.33 \Rightarrow \Theta = 1.4$）**：
  - 题目 A 是刚拆出的普通水题（`normal=6`），CPU Boost 评定乘数 $M = 0.6$ $\Rightarrow$ `GET` 报价 $= \text{Round}(6 \times 0.6 \times 1.4) = \mathbf{5.0\text{ 分}}$；
  - 题目 B 是卡了全队 36 小时、堵住 8 个下游节点的普通标签硬骨头（`normal=6`），CPU Boost 评定乘数 $M = 2.5$ $\Rightarrow$ `GET` 报价 $= \text{Round}(6 \times 2.5 \times 1.4) = \mathbf{21.0\text{ 分}}$（锁定至 `13:00`）。
- **上午 11:30**：期间大伙狂过了一批题，池余额降到 `3,600 分`（$\rho = 0.6 \Rightarrow \Theta = 0.85$）。此时新人来查题目 B 报价已降温为 `12.8 分`；但**在 10:00 锁了价并正在攻坚的用户 u** 在 `12:15` 再次刷新 `GET` 看到的依然是 **`21.0 分`**，`12:40` 他真把题目 B 证出来触发 `SET`，系统校验签名回执通过，**一分不少实发 `21.0 分`**！

---

## 五、双核心接口规范与「3 小时零 Redis 一致性」设计

### 5.1 为什么采用「L1 进程内存 + L2 PostgreSQL 兜底」而非 Redis？
- **容量账**：20～200 名活跃成员 $\times$ 每人关注 100 道候选题目 = 3 小时窗口内最多 `2,000 ~ 20,000` 条报价记录，在进程内 Python `dict` 中仅占 **< 10 MB 内存**，哈希查找 `< 0.05 ms`，引入 Redis 徒增运维与故障面。
- **持久化账**：实验期会频繁修改模型与策略并重启服务。L1 内存未命中时自动穿透查询同一 PostgreSQL 实例中的 `score_quotes` 表（带 `(user_id, target_key)` 联合主键索引，单次点查 `~0.5 ms`）并回填 L1——**零 Redis 依赖，既享微秒级读性能，又保证频繁发版重启 100% 不丢 3 小时锁价**。
- *多 worker 一致性细节*：生产/预发启动 `uvicorn --workers 2` 时，若 Worker-1 刚写入 PG `score_quotes`，用户下一次请求落到 Worker-2，Worker-2 本地 L1 未命中会自动从 PG 读到 Worker-1 刚持久化的那条 3h 报价并回填自身 L1，天然跨进程强一致！

### 5.2 接口一：批量计算得分报价（`POST /v1/quotes` & 简写 `GET /v1/quotes`）
> 支持 `GET /v1/quotes?user_id=alice&task_ids=t1,t2` 便捷查询；当传入丰富题目列表与用户特征上下文时推荐使用 `POST /v1/quotes`（REST 语义下为纯幂等只读/锁价查询）。

**请求载荷示例**：
```json
{
  "user_id": "github:123456",
  "member_login": "alice",
  "user_features": {
    "active_leases": 2,
    "recent_pass_rate_7d": 0.82,
    "verifier_online_24h": true,
    "role": "prover"
  },
  "targets": [
    {
      "target_type": "proof_node",
      "target_key": "node:task-88:n-042",
      "task_id": "task-88",
      "difficulty": "normal",
      "stalled_hours": 36.5,
      "failed_attempts": 4,
      "blocked_descendants": 8,
      "parent_author": "bob"
    },
    {
      "target_type": "verifier_uptime_30m",
      "target_key": "uptime:pmev-tier-l1",
      "worker_cores": 16
    }
  ]
}
```

**响应载荷示例（算法黑盒脱敏，3h 内重复调用分值恒定）**：
```json
{
  "user_id": "github:123456",
  "policy_epoch": "exp-2027q1-e3",
  "quotes": [
    {
      "target_key": "node:task-88:n-042",
      "quoted_score": 21.0,
      "quote_id": "qt_01JGF8K9M2X4...",
      "locked_at": "2026-12-30T02:00:00Z",
      "expires_at": "2026-12-30T05:00:00Z",
      "cache_hit": true
    },
    {
      "target_key": "uptime:pmev-tier-l1",
      "quoted_score": 3.5,
      "score_hint": "estimated_per_30m_window",
      "quote_id": "qt_01JGF8K9M3A9...",
      "locked_at": "2026-12-30T02:00:00Z",
      "expires_at": "2026-12-30T05:00:00Z",
      "cache_hit": false
    }
  ]
}
```

### 5.3 接口二：裁决资格与结算发分（`POST /v1/claims`，即 `SET` 接口）
> 仅供 `pm-host`、`PMEV`、研究台桥接器或网关持内部 HMAC 服务令牌调用，幂等裁决用户是否可获分并完成扣池入账。

**请求载荷示例（场景 A：做题真做出来实时结算 / 场景 B：验证机挂机窗口结算）**：
```json
{
  "idempotency_key": "host:receipt:sub_994812",
  "user_id": "github:123456",
  "member_login": "alice",
  "claim_type": "PROOF_SOLVED",
  "target_key": "node:task-88:n-042",
  "evidence": {
    "task_id": "task-88",
    "node_id": "n-042",
    "node_version": 3,
    "verifier_verdict": "VERIFIED",
    "submission_receipt_sig": "sha256:8f3c...",
    "solve_duration_sec": 4120
  }
}
```
*(若为挂验证机时长：`claim_type = "VERIFIER_UPTIME_30M"`，`idempotency_key = "pmev:win:20261230T0230:worker_07"`，`evidence` 传入 `uptime_ratio: 0.98, env_fault_count: 0, timeout_reject_count: 0, verified_jobs_weighted: 6.0`)*

**响应载荷示例**：
```json
{
  "idempotency_key": "host:receipt:sub_994812",
  "user_id": "github:123456",
  "granted": true,
  "decision_code": "GRANTED_LOCKED_QUOTE",
  "awarded_score": 21.0,
  "matched_quote_id": "qt_01JGF8K9M2X4...",
  "ledger_event_id": "led_01JGF9Z1P8...",
  "user_total_score_after": 186.5
}
```
*(若不满足条件，返回 `"granted": false, "awarded_score": 0.0, "decision_code": "REJECTED_ENV_FAULT_IN_WINDOW"` 等粗粒度原因码。)*

### 5.4 `GET` + `SET` 全链路时序图

```mermaid
sequenceDiagram
  autonumber
  actor Caller as 用户客户端 / pm-host / PMEV
  participant W as proofmesh-points Worker
  participant L1 as L1 内存字典 (TTL 3h)
  participant PG as PostgreSQL (pm_points)
  participant Engine as CPU Boost & 恒温引擎

  rect rgb(235, 245, 255)
    Note over Caller,Engine: 读路径：GET / POST /v1/quotes（3 小时锁价一致性）
    Caller->>W: 查询 user_id 对一批题目的得分报价
    W->>L1: 批量查找未过期的 (user_id, target_key, policy_epoch)
    L1-->>W: 返回已命中项；收集未命中 keys
    opt 存在 L1 未命中项（首次查，或落到另一 Worker / 刚重启）
      W->>PG: SELECT * FROM score_quotes WHERE user_id=$1 AND target_key=ANY($2) AND expires_at > now()
      PG-->>W: 返回 PG 中仍处于 3h 有效期内的锁价行 → 回填 L1
      opt 仍存在真正首次/已过 3h 的目标
        W->>PG: 读取子池当前余额（惰性结算滴灌补水）
        W->>Engine: 拼装暗特征矩阵 → LightGBM/ONNX 批量推理 × 恒温系数 Θ(ρ)
        Engine-->>W: 输出激活模式报价 + 后台影子实验报价
        W->>PG: UPSERT score_quotes (expires_at = now() + 3h) & 记录影子对比样本
        W->>L1: 写入 L1 内存缓存
      end
    end
    W-->>Caller: 返回 quotes[] (3h 内恒定一致)
  end

  rect rgb(238, 252, 242)
    Note over Caller,Engine: 写路径：POST /v1/claims（SET 资格裁决与扣池发分）
    Caller->>W: 提交领分请求 (idempotency_key, user_id, claim_type, evidence)
    W->>PG: 检查 credit_ledger 是否已存在该 idempotency_key（幂等重放直接返回原结果）
    W->>W: 执行准入裁决 (核验签名 / 防空挂环境故障 / 实验沙盒硬上限)
    alt 准入不通过
      W->>PG: INSERT claim_rejections (审计留痕)
      W-->>Caller: { granted: false, awarded_score: 0, decision_code: "REJECTED_..." }
    else 准入通过
      W->>L1: 取 3h 锁定报价 (未命中查 PG score_quotes；若用户从未查过直接盲交过题则实时算分)
      W->>PG: BEGIN → 惰性补水并扣减 pools 余额(允许动用15%缓冲垫) → INSERT pool_ledger & credit_ledger → UPDATE member_scores → COMMIT
      W-->>Caller: { granted: true, awarded_score: 锁定一致分值, decision_code: "GRANTED_..." }
    end
  end
```

---

## 六、PostgreSQL 核心数据库表结构草案（DDL）

```sql
CREATE SCHEMA IF NOT EXISTS pm_points;

-- 1. 积分池主表（解题池 / 算力池 / 实验沙盒池）
CREATE TABLE pm_points.pools (
    pool_id             TEXT PRIMARY KEY,                 -- 'solve_pool' | 'compute_pool' | 'experiment_pool'
    display_name        TEXT NOT NULL,
    available_balance   NUMERIC(18, 4) NOT NULL,          -- 当前常规可用水位（可短暂跌至 -overdraft_limit）
    max_capacity        NUMERIC(18, 4) NOT NULL,          -- 蓄水上限 C_max
    target_balance      NUMERIC(18, 4) NOT NULL,          -- 恒温器健康基准水位 W_target
    overdraft_limit     NUMERIC(18, 4) NOT NULL DEFAULT 0,-- 15% 3h锁价履约缓冲垫（experiment_pool 设为 0 硬封顶）
    refill_per_hour     NUMERIC(18, 4) NOT NULL,          -- 令牌桶每小时滴灌速率 R
    last_refilled_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 2. 积分池水位变动流水表（供管理端看清每一笔池子怎么变化）
CREATE TABLE pm_points.pool_ledger (
    entry_id            BIGSERIAL PRIMARY KEY,
    pool_id             TEXT NOT NULL REFERENCES pm_points.pools(pool_id),
    delta               NUMERIC(18, 4) NOT NULL,          -- 正数=滴灌/人工补水，负数=实发扣减
    balance_after       NUMERIC(18, 4) NOT NULL,
    thermostat_coeff    NUMERIC(8, 4)  NOT NULL,          -- 发生时的水位恒温系数 Θ(ρ)
    reason_kind         TEXT NOT NULL,                    -- 'STREAM_REFILL' | 'CLAIM_DISBURSE' | 'ADMIN_ADJUST' | 'REVERSAL'
    ref_claim_id        TEXT,
    policy_id           TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_pool_ledger_pool_time ON pm_points.pool_ledger (pool_id, created_at DESC);

-- 3. L2 3小时报价锁定表（支撑零 Redis 跨 worker 与重启一致性）
CREATE TABLE pm_points.score_quotes (
    user_id             TEXT NOT NULL,
    target_key          TEXT NOT NULL,
    policy_epoch        TEXT NOT NULL,
    quote_id            TEXT NOT NULL UNIQUE,
    quoted_score        NUMERIC(12, 2) NOT NULL,
    legacy_baseline     NUMERIC(12, 2) NOT NULL,          -- 同期老模式得分（仅供管理端对比溢价，不对外返回）
    locked_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at          TIMESTAMPTZ NOT NULL,             -- locked_at + interval '3 hours'
    consumed_at         TIMESTAMPTZ,
    PRIMARY KEY (user_id, target_key, policy_epoch)
);
CREATE INDEX idx_score_quotes_expires ON pm_points.score_quotes (expires_at);

-- 4. 用户不可变积分总账流水表（Append-Only Credit Ledger）
CREATE TABLE pm_points.credit_ledger (
    ledger_id           TEXT PRIMARY KEY,
    idempotency_key     TEXT NOT NULL UNIQUE,             -- 严格防重领幂等键
    user_id             TEXT NOT NULL,
    member_login        TEXT NOT NULL,
    pool_id             TEXT NOT NULL REFERENCES pm_points.pools(pool_id),
    claim_type          TEXT NOT NULL,                    -- 'PROOF_SOLVED' | 'DECOMP_ACCEPTED' | 'VERIFIER_UPTIME_30M' | 'REVERSAL'
    target_key          TEXT NOT NULL,
    awarded_score       NUMERIC(12, 2) NOT NULL,
    legacy_equiv_score  NUMERIC(12, 2) NOT NULL,          -- 若按老模式应得多少分（管理端实验收益评估）
    policy_id           TEXT NOT NULL,
    matched_quote_id    TEXT,
    internal_debug_meta JSONB NOT NULL DEFAULT '{}'::jsonb, -- 私有特征与模型归因快照（仅管理端可见）
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_credit_ledger_user_time ON pm_points.credit_ledger (user_id, created_at DESC);

-- 5. 成员积分汇总快照表（毫秒级喂给 /api/leaderboard 与 pm-host #1352 动态租约配额）
CREATE TABLE pm_points.member_balances (
    user_id             TEXT PRIMARY KEY,
    member_login        TEXT NOT NULL,
    total_score         NUMERIC(18, 2) NOT NULL DEFAULT 0,
    solve_score         NUMERIC(18, 2) NOT NULL DEFAULT 0,
    compute_score       NUMERIC(18, 2) NOT NULL DEFAULT 0,
    legacy_shadow_score NUMERIC(18, 2) NOT NULL DEFAULT 0,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

---

## 七、管理端积分池可视化与可观测管线对接

### 7.1 管理端（`proofmesh-dashboard`，协同 `@XiaoFeng7418`）四大专属视图
通过内部管理接口 `/admin/v1/pools/*` 与 `/admin/v1/experiments/*` 向管理台输出：
1. **三池实时水位与恒温总览卡**：实时显示 `解题攻坚池`、`验证机算力池`、`实验沙盒池` 的当前余额、蓄水百分比 $\rho$、当前生效恒温乘数 $\Theta(\rho)$、每小时滴灌流速、**当前 3h 活跃锁价敞口**及 15% 兑付缓冲垫健康度。
2. **池子变化时序曲线与瀑布流明细**：折线图展示过去 24h / 7d 池子水位的“夜间滴灌回升—白天发分回落”变化轨迹；下方表格逐笔列出谁因哪道题或哪台验证机领走了多少分、触发了哪套策略。
3. **多模式实验对比沙盘**：同一时间轴叠加展示 `实际发出积分曲线` vs `legacy_v1 老模式基准曲线` vs `后台影子实验模型 B 曲线`，直观评估新模型是否发得太松或太紧。
4. **运行态热调节开关**：支持管理员在线切换全局模式、增删 3~5 人小规模白名单实验分组（Cohort）、微调子池滴灌速率或人工补水（所有管理动作记入 `pool_ledger` 审计日志）。

### 7.2 统一可观测管线（`proofmesh-observability`）对接
- 服务以结构化 JSON 输出四类标准事件流供 **Vector** 采集至 **ClickHouse + Grafana**：
  - `points.quote.issued`（延迟、命中层 `L1/PG/COMPUTE`、策略 ID，不含向公网泄露的日志面）；
  - `points.claim.adjudicated`（`granted`、`decision_code`、`pool_id`、`awarded_score`、事务耗时）；
  - `points.pool.heartbeat`（每分钟输出一次三子池余额、$\rho$、$\Theta(\rho)$ 与 3h 锁价敞口，直接渲染 Grafana 告警面板）；
  - `points.experiment.circuit_breaker`（当 10% 实验沙盒池触及硬上限熔断时触发高优告警）。

---

## 八、延迟性能账本与四阶段落地实施计划图

### 8.1 Python 技术栈端到端延迟评估（单机 2~4 核）
- **`GET` 报价（3h 缓存命中，占 90%+ 流量）**：`L1 dict` + `orjson` $\rightarrow$ **P50 `0.3 ~ 0.8 ms` / P99 `< 2 ms`**；
- **`GET` 报价（首次批量推理 50~200 题）**：向量化拼矩阵 $\rightarrow$ LightGBM/ONNX C++ SIMD 推理（`< 1 ms`）+ 单次 PG `UPSERT` $\rightarrow$ **P50 `2 ~ 6 ms` / P99 `< 15 ms`**；
- **`SET` 裁决落账**：验签裁决 + `asyncpg` 单事务扣池写账本 $\rightarrow$ **P50 `3 ~ 8 ms` / P99 `< 20 ms`**（耗时主要在 PostgreSQL 磁盘 `COMMIT`，单机可轻松支撑 `1,500+ QPS`，远超团队与公测峰值需求）。

### 8.2 四阶段实施计划图

```mermaid
flowchart LR
  subgraph Phase1["阶段 1：建私有仓与双接口底座 (约 2~3 天)"]
    S1["创建私有仓 proofmesh-points<br/>FastAPI + asyncpg + PG Schema"] --> S2["实现 legacy_v1 兼容插件<br/>与三子池滴灌/恒温账本引擎"]
    S2 --> S3["实现 L1内存 + L2 PG 3h锁价<br/>及 /v1/quotes 与 /v1/claims"]
  end

  subgraph Phase2["阶段 2：CPU Boost 引擎与管理端看板 (约 3~4 天)"]
    S4["接入 LightGBM/ONNX 批量推理<br/>支持多实验影子并跑 & 白名单分桶"] --> S5["实现过题回执核验 &<br/>PMEV 30min 两段式挂机裁决器"]
    S5 --> S6["协同 @XiaoFeng7418 对接管理端<br/>上线积分池水位曲线与热切换台"]
  end

  subgraph Phase3["阶段 3：Staging 预发全链路验收 (约 2 天)"]
    S7["部署至 Staging 预发环境<br/>打通 Vector → ClickHouse → Grafana"] --> S8["回放真实历史任务与模拟挂机心跳<br/>核验 3h 锁价一致性、防刷与熔断护栏"]
  end

  subgraph Phase4["阶段 4：线上小规模实验 → 全量接管"]
    S9["生产上线先跑 legacy_v1 + 影子实验<br/>开放 3~5 人白名单实测新积分模型"] --> S10["联动 PMEV 线上灰度公测<br/>开启验证机挂机得分与实时过题奖"]
    S10 --> S11["运行稳定后 Caddy 切流榜单与 #1352 配额快照<br/>退役 pm-host 内置老计分重扫逻辑"]
  end

  Phase1 --> Phase2 --> Phase3 --> Phase4
```


---

## 九、小规模团队（~20 人）怎么做实验？方法论与操作工作流

在 ~20 人的精干科研社区做积分实验，不能照搬互联网大厂“随机分 50%/50% 人群跑大样本显著性”那套做法——一是因为样本小，哪组恰好分到两个高产主力就会彻底掩盖策略差异；二是因为群里大家互相认识，同一道题如果张三看 6 分、李四看 20 分，很容易引发“区别对待”的负面情绪。

为此，系统内置一套专门适配小团队的 **「四阶实验漏斗 + 单文件插件热插拔」** 实验工作流：

### 9.1 四阶实验方式（从“零风险暗测”到“真发分实测”）

```mermaid
flowchart LR
  E1["第 1 步：历史数据 10s 回放<br/>(Offline Replay)<br/>用过去 7~14 天真实做题/挂机流<br/>秒级检验新模型会不会发爆池子"] --> E2["第 2 步：线上影子暗跑<br/>(Shadow Mode · 主力高频方式)<br/>前台照旧发分，后台静默并跑 N 套新模型<br/>各自扣减虚拟影子池，同屏对比曲线"]
  E2 --> E3["第 3 步：局部真发分微实验<br/>(避免按人硬分引发不公)<br/>A. 按新题单/子树切实验<br/>B. 3~5人志愿者白名单(保底不低于老分)<br/>C. 按天轮转 (Switchback)"]
  E3 --> E4["第 4 步：一键晋升主策略<br/>(Promote / 触顶自动熔断回退)<br/>表现达标一键切为主模式；<br/>异常触及 10% 实验沙盒池硬上限即秒退"]
```

1. **方式一：离线历史回放（Offline Replay，写完新想法 10 秒看账单）**
   - 服务自动落盘每次真实请求的题目状态特征、用户动作与完题时间。
   - 当你调出一个新公式或训出新 LightGBM 模型，执行一行命令：`pm-points replay --days 7 --policy exp_boost_v2`。
   - 10 秒内直接输出对比报告：如果过去一周用这套新算法，总池子水位最低跌到多少？那几道卡了 36 小时的硬骨头涨到了多少分？疑似套娃拆题的收益被砍掉了百分之几？**当场就能筛掉 80% 参数失衡的废案**。
2. **方式二：线上影子暗跑（Shadow Mode，零风险同时测 3~5 套脑洞）**
   - 线上真实给用户展示和入账的仍是当前主策略，但在后台配置 `shadow_policies = ["exp_model_A", "exp_model_B", "exp_dutch_fast"]`。
   - 每次真实的 `GET` 和 `SET` 请求进来，后台静默把所有影子模型全跑一遍，各自维护一个**虚拟影子积分池**写入 `experiment_evaluations` 表。
   - 你在管理端直接看多条虚拟池子水位曲线与发分分布，**完全不惊动前台用户、零爆池风险**。
3. **方式三：三种适合 20 人团队的“真金白银”在线实验切法（消除不公平感）**
   - **切法 A · 按课题/子树切片实验（最推荐、最公平）**：比如给“新开的一批 LAMPAS 子任务”或“StrongBSD 公测 9 模块”单独绑定新激励模型（对所有人同题同规则，溢价部分从 **10% 实验沙盒池**出），直接观察这批实验题的攻克速度是不是比普通题更快。
   - **切法 B · 志愿者白名单 + 保底承诺（3~5 人 Cohort）**：拉 3~5 个核心成员/PMEV 测试机进白名单测个性化 CPU Boost 定价，开启 **`max(老模式得分, 新实验得分)` 保底保护**（高出的差额扣实验沙盒池）——参与测试的人只赚不亏，积极性高且零怨言。
   - **切法 C · 时间轮转实验（Time-Switchback）**：全员统一在奇数天跑策略 A、偶数天跑策略 B，彻底消除 20 人里“个体实力差距大”造成的小样本偏差。

### 9.2 你日常发起一次新实验只需 3 步（不碰核心账本与缓存代码）
1. **丢入单个插件或模型文件**：在私有仓 `policies/` 目录下新增一个 `.py` 策略文件或 `.onnx/.lgb` 模型权重，只需实现**一个纯计算函数** `evaluate_batch(features_matrix, pool_snapshot) -> scores`（3 小时锁价、PostgreSQL 事务、防重领幂等键全由底座自动接管）。
2. **Staging 预发自动回放过检**：推到预发环境自动跑最近 7 天真实样本回归，校验无负数、无 `NaN`、单笔不超过安全硬上限。
3. **管理端面板勾选生效**：在 `proofmesh-dashboard` 后台直接点选该策略进「影子暗跑」或「绑定某课题/白名单实发」，并设好实验沙盒池预算上限（如 `500 分` 触顶自动熔断退回 `legacy_v1`）。

### 9.3 怎么判断实验成功？（管理端自动统计 4 个核心评价指标）
不用靠感觉猜，管理端针对每个实验自动对照 `legacy_v1` 输出 4 个指标：
1. **硬骨头拔除耗时（Stalled Clearance Time）**：卡壳 $>24\text{h}$ 的关键阻塞节点，从涨价到被人认领证出的平均耗时下降了多少？
2. **单位积分有效推进率（Key Progress per 100 Pts）**：每发出 100 分，换回了多少关键路径节点合龙？（衡量有没有多花冤枉钱通胀）
3. **水题/套娃吸金占比（Low-Value Drain %）**：3 分钟内被秒杀的流水线简单题或自拆自证分走了总池子的百分之几？（越低说明防刷越成功）
4. **PMEV 健康算力留存率（Healthy Compute Retention）**：算力池发出补贴后，全网健康无报错验证机的在线核时增长了多少？
