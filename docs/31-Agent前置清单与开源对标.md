# 31 · Agent 前置清单与开源对标

> 2026-11-09。本文是「动手写 Agent 之前还剩什么」的唯一权威清单。
> `docs/30` 的「下一步」从本文发布之日起由本文接管，不再各自维护。
>
> 数据来源标注规则：**star / 活跃度取自 shields.io 实时徽章与仓库首页，抓取时点 2026-11-09；
> 仓库内的数字全部来自本机直连 Doris（`hive_catalog.music_dw`）的实测量，不是引用。**

---

## 一、三句话结论

1. **架构没跑偏，且有 18k star 的项目在走同一条路。** WrenAI 把「业务语义放进 Git、用 YAML/Markdown 管理指标与已批准的 JOIN」当成核心主张——和我们的 4 个语义层 YAML 是同一思路，这条路被验证过。
2. **但我们的护栏「安全够强、聚合语义偏弱」。** 16 条里约 10 条是只读/白名单/限流/防幻觉这类**通用安全与规范**，业界同类工具一条都不做；而**聚合口径的数学正确性**（JOIN 扇出、比率可加性、半可加度量）我们只有 R8 一条半。
3. **这不是理论缺口，仓库里已经埋了一个同类的坑**：`dim_user` 是 SCD2 拉链表（1,150,000 行 / 1,000,000 用户），
   `dwd_session ⋈ dim_user` 不加 `is_current='Y'` 时 11-08 返回 **3,171 行**，加了返回 **2,660 行**，
   **静默多 19.2%，零报错**。现有 R7 只检查「有没有 ON」，对这类扇出完全不设防。

---

## 二、检索方法与核实口径

GitHub Search API 在本机被拦（返回非 JSON），因此改用两条通道交叉验证：

| 通道 | 用途 | 局限 |
|---|---|---|
| `img.shields.io/github/stars/<repo>.json` | 取实时 star 数 | 只有数，无 license/活跃度 |
| `WebFetch` 抓仓库首页与 README | 核 license、最后提交、架构、规则清单 | 页面结构会变，需人工判读 |

**一条必须记下的教训**：网上有文章称 Vanna 于 2026-03-29 归档只读。直接抓仓库后确认**该说法错误**——
Vanna 已重写为 2.0，Agent + Tool 架构、行级安全、`<vanna-chat>` 前端组件、SSE 流式都在。
**二手技术文章的时间线不可信，涉及选型必须抓一手仓库。**

---

## 三、四个项目的定位与取舍

| 项目 | star | 最后活跃 | 与我们什么关系 | 取什么 | 不取什么 |
|---|---|---|---|---|---|
| `vanna-ai/vanna` | **24k** | 活跃（2.0 重写） | 交互形态参考 | `<vanna-chat>` 的「提问 → 流式表格 → 可展开 SQL」三段式；生命周期 hook 的设计 | 它的 RAG-only 路线（无强语义层，靠训练样本堆准确率） |
| `Canner/WrenAI` | **18k** | 2026-05 合并 wren-engine | **同构**：语义层即代码 | 「Business meaning lives in Git」；`dry-plan validation`（执行前验计划，不验结果）；structured errors with hints；`wren-langchain` 对接 LangGraph | 整套引擎（MDL 编译、多数据源适配），我们 31 张表用不上 |
| `tencentmusic/supersonic` | **5.2k** | 2026-10-21 | **同场景**：腾讯音乐的音乐 App BI 平台 | 流水线切分：`Schema Mapper → Semantic Parser → Semantic Corrector → Semantic Translator`；三级权限（dataset / column / row）；Chat Memory 做 few-shot | 规则+LLM 混合的纠错器（我们纯规则更可控，且可解释）；Java/SPI 架构 |
| `sqlsure/sqlsure` | **99** | 2026-07 发 v0.1 | **规则清单同源** | 9 条聚合语义规则的**分类学** | **不依赖它的代码**——99 star、v0.1，工程成熟度不足以当依赖 |

### 3.1 为什么 sqlsure 只取清单不取代码

它是四个里唯一 99 star 的。但它的问题定义与本轮审计的结论完全咬合，值得单独引用：

> A query can be perfectly valid, run without error, and return a number that's **silently wrong** —
> revenue double-counted by a join, an average summed.
> **Databases don't catch this. Linters don't catch this. LLMs reviewing their own SQL don't catch this.**

这三句正好解释了为什么我们的两轮审计都是**人肉**发现问题的：数据库不报错、静态 linter 只查语法、
让 LLM 自审 SQL 也看不出来。**唯一能抓的是「带元数据的语义检查」**——这就是语义层必须补 `relationships` 和
`additivity` 的根本理由，不是「学个新概念」。

### 3.2 一个可直接抄的设计：每条违规带机器可执行的 `fix`

sqlsure 最值得抄的不是规则，是**每条违规都带 machine-actionable 的 fix**，所以 Agent 能跑
`draft → check → fix → check → execute`，官方称「照 fix 原样改」10/10 通过。

我们现在 `guard.py` 的 `add(level, rule, msg, hint)` 里 `hint` 是**人话**，Agent 读完还得自己猜怎么改。
这直接影响两件事：**首次修复成功率**，以及我们那个「字段类错误一次重试修复率」的 A/B 指标。
改造量很小（见 P0-6），收益直接落在评测指标上。

---

## 四、逐条对照：9 条聚合语义规则 × 我们 16 条护栏

`✅ 有 / ⚠️ 部分 / ❌ 缺`

| sqlsure 规则 | 拦什么 | 我们的现状 | 判定 |
|---|---|---|---|
| `FANOUT` | 一对多 JOIN 之后仍对可加度量做 SUM/COUNT | R7 只要求「有 ON」，不判基数 | ❌ |
| `CHASM` | 两个以上扇出 JOIN 相互放大（乘法效应） | 无 | ❌ |
| `ADDITIVITY` | 对非可加度量（比率、均值、单价）求 SUM | R8 只拦 `AVG(比率)`，`SUM(complete_rate)` 直接放行 | ⚠️ |
| `SEMI_ADDITIVE` | 余额/存量类指标跨快照维度求和（如 VIP 数逐日相加） | 无。`vip_user_cnt`、`login_user_cnt` 属此类 | ❌ |
| `JOIN_KEY` | JOIN 键不匹配任何已声明关系 | R14 只覆盖「song 必须走 `dim_song`」这一个特例 | ⚠️ |
| `CROSS_JOIN` | 无谓词 JOIN（笛卡尔积） | R7 已拦 | ✅ |
| `WEIGHTED_AVG` | AVG 被扇出静默重新加权 | R8 只拦「列名在 WEIGHTED 集合里」的情形 | ⚠️ |
| `UNDECLARED_JOIN` | 未声明关系的 JOIN（不可验证 ≠ 安全） | 无 | ❌ |
| `SENSITIVE_COLUMN` | PII 字段出现在输出 | 不需要（造数无真实 PII） | — |

**反过来看我们独有的**（sqlsure 一条都不做，但对我们同样关键）：

只读（R1）、单语句（R2）、表白名单（R3）、幻觉字段（R4）、明细限流（R5）、分区裁剪（R6）、
禁 `SELECT *`（R9）、去重键（R10）、库名白名单（R11）、禁 `DROP`（R12）、时区声明（R13）、
分区落表（R15）、游客实体（R16）。

**结论：互补，不重复。** 16 条里 13 条是通用安全与规范，聚合语义只有 R7/R8/R14 三条沾边，且都只到「部分」。

---

## 五、语义层缺的三类元数据——这是所有静态检查的前提

护栏再强，没有元数据也判不了。逐条对照 sqlsure 的 rulebook 来源
（`primaryKey → grain` / `relationship joinType + condition → join edges` / `cube measures → additivity`）：

| 我们有的 | 状态 |
|---|---|
| `grain`（31/31 表） | ✅ 齐 |
| `pk`（31/31 表） | ⚠️ **有，但失真**——见 5.1 |
| `rows`（31/31 表，全部实测一致） | ✅ 齐 |

| 我们缺的 | 缺了会怎样 |
|---|---|
| `relationships`（join 边 + 基数 1:1 / N:1 / 1:N） | FANOUT / CHASM / UNDECLARED_JOIN 全部无从判断 |
| `additivity`（full / semi / none） | ADDITIVITY / SEMI_ADDITIVE 无从判断 |
| `catalog` + `database`（执行面） | Agent 不知道要 `SWITCH hive_catalog`，会静默落到实时库（差 6.2 倍） |

### 5.1 `pk` 字段现在是失真的（本次新发现）

`tables.yaml` 里 `dim_user` 写的是 `pk: user_id`，语义上等于「一个 user_id 一行」。
**实测不是**：

```
dim_user 行数 1,150,000    去重 user_id 1,000,000    多版本用户 150,000 个（各 2 行）
```

它是 SCD2 拉链表（`start_date` / `end_date` / `is_current`），`06_dim_tables.sql` 的注释写得很清楚，
但**语义层没有把这个事实编码进去**。于是任何「`dwd_session ⋈ dim_user`」的写法在护栏眼里完全合规。

实测代价（11-08，`event_name='app_launch'`，`user_id<>''`）：

| 写法 | 结果行数 |
|---|---|
| `JOIN dim_user ON s.user_id = u.user_id` | **3,171** |
| 同上 `AND u.is_current = 'Y'` | **2,660** |
| 差额 | **+511 行，虚高 19.2%，无任何报错** |

如果在这条 JOIN 之后做 `COUNT(*)`、`SUM(amount)`、`COUNT(DISTINCT session_id)`，答案就是错的，
而且**看起来完全合理**。这就是「数据库不报错、linter 不报错、LLM 自审也看不出」的活标本。

修法不是加一条「dim_user 必须带 is_current」的特例规则，而是给表加两个字段：

```yaml
  dim_user:
    pk: user_id
    pk_unique: false          # 主键不唯一——存在多历史版本
    versions: scd2            # 拉链表，需要 is_current / 时间区间之一来收敛
    relationship_hint: "join 到 dim_user 必须收敛到单版本，否则行数膨胀"
```

`pk_unique: false` + `versions: scd2` 这两个字段一旦存在，FANOUT 检查就能对**任意表**生效，
而不是对 `dim_user` 写死。

---

## 六、Agent 前置清单（权威版）

编号即执行顺序。**P0 不做完，不写 Agent 的第一行代码。**

### P0 · 硬阻塞

| ID | 事项 | 具体改动 | 依赖 | 验收标准 |
|---|---|---|---|---|
| **P0-1** | 语义层补执行面字段 | `tables.yaml` 31 张表加 `catalog: hive_catalog` + `database: music_dw`；去掉或改写 `path`（HDFS 路径对人无用，对 Agent 更无用） | — | `sem_check.py` 新增校验：每表必须有 `catalog`/`database`，且 `catalog` 在 `{hive_catalog, internal, music_offline}` 白名单内；31/31 通过 |
| **P0-2** | 重定义 `realtime` | 现 55 个指标里 **37 个是 `realtime: True`、6 个 `approx`、12 个已经写成 `realtime: offline_only`**——同一个字段混了 `bool` 和 `str` 两种类型，是历史修补留下的不一致。而执行面只有离线、实时链路停在 11-08。统一改为 `availability: offline_only` + `data_until: 2026-11-08` + `max_lag_hours: null` | — | 语义层中不再出现 `realtime` 字段（55/55 迁移完）；`sem_check.py` 断言「`availability=offline_only` 的指标，`data_until` 必填」，且该字段类型全库一致 |
| **P0-3** | 语义层补 JOIN 与可加性元数据 | ① 每表加 `pk_unique`、`versions`（5.1）；② 新增 `relationships` 段（本库只有 3 条真实关系：`dwd_*.song_id → dim_song.song_id` N:1、`dwd_*.user_id → dim_user.user_id` N:1（SCD2）、`dwd_*.dt → dim_date.dt` N:1）；③ 55 指标加 `additivity: full/semi/stock/none`（四档，见第十一节） | P0-1 | `sem_check.py` 断言：`dim_user.pk_unique == false` 且 `versions == scd2`；所有 ratio/cny 类指标 `additivity == none`；`*_cnt` 类为 `full`；`dau`/`*_uv`/`*_user_cnt` 为 `semi`；`vip_user_cnt`/`login_user_cnt` 为 `stock` |
| **P0-4** | 护栏 R17 · 跨 catalog 显式引用 | 拦 `internal.*`、`music_offline.*`、以及 `hive_catalog.` 前缀混用；理由是切了 catalog 之后这些写法要么报错、要么落错库 | — | 新增 3 个回归用例：`select * from internal.music_dw.dwd_play_start` → REJECT；`select count(*) from music_offline.ads_daily_overview` → REJECT；`select count(*) from dwd_play_start`（裸名，切 catalog 后正确）→ 放行 |
| **P0-5** | 护栏 R18/R19/R20 · 聚合语义三条 | R18 FANOUT：JOIN 到 `pk_unique=false` 的表后，对另一侧可加度量做 `SUM`/`COUNT`，且未加收敛条件（`is_current` / 时间区间）→ REJECT。R19 CHASM：一条查询中出现 ≥2 个扇出 JOIN → REJECT。R20 ADDITIVITY/SEMI_ADDITIVE：`none` 档被 `SUM` → REJECT；`stock` 被跨日 `SUM` → REJECT；`semi` 被跨日 `SUM` → WARN（人日合法但要标注）。R8 维持只拦 `AVG(比率)`，`SUM(比率)` 交给 R20 | P0-3 | 4 个新用例全中：① `dwd_session ⋈ dim_user` 无 `is_current` 且 `COUNT(*)` → REJECT（对应实测 3,171 vs 2,660）；② 两个扇出 JOIN 叠加 → REJECT；③ `SUM(vip_user_cnt)` 跨 35 天 → REJECT；④ `SUM(complete_rate)` → REJECT（旧 R8 会放行）。合规对照：带 `is_current='Y'` 的同一查询 → 放行 |
| **P0-6** | 护栏输出加结构化 `fix` + `--json` | `add()` 扩为 `add(level, rule, msg, hint, fix=None)`；`fix` 是 `{op, target, replacement}` 三字段，Agent 可直接照改；`--json` 输出 `[{rule, level, message, fix}]` 供程序消费 | — | 每条 REJECT 都有非空 `fix`；`--json` 输出可被 `json.loads` 解析；用 R16 的用例验证「照 fix 原样改」能通过（改完重跑应为 0 条） |
| **P0-7** | LLM API key | 按 DeepSeek（OpenAI 兼容）写 `config.yaml`，key 走环境变量 `LLM_API_KEY` | — | `python -c` 能跑通一次 10 token 的 completion |

> P0-6 与 P0-4/P0-5 可并行，但**必须先于 Agent 的 validator 节点**——validator 直接读 `fix` 字段回填 prompt，
> 契约变了 validator 要重写。

### P1 · 能跑但会答错

| ID | 事项 | 说明 | 验收 |
|---|---|---|---|
| **P1-8** | 评测集重画 | 可答面从「7 张 ADS」扩到「31 张表」，原按 ADS 设计的 20 题作废。明细题现在能真算（0.05~0.33 秒），题目可上探：「某首歌的分省完播率」「某用户 35 天听了几首不同的歌」。**期望值必须全部按 `docs/30` 4.3 重算** | `eval/cases.yaml` ≥ 30 题（≥20 数值 + ≥10 拒答），每条带 `expected` 与 `tolerance` |
| **P1-9** | 独立 ground truth 的定位修正 + harness | 原说法「Doris vs Hive 两个独立来源」**不准确**：两者读同一份 HDFS 文件。真正的独立性只有一层——**独立计算引擎**（Doris MPP vs Hive/Spark）。能抓 SQL 逻辑错，抓不到数据本身的错。这个限制必须写进答辩口径，否则被追问会崩 | `ground_truth_independent.py` 能对指定指标输出 Doris 值与 Hive 值两列，并显式打印「同一数据源、不同引擎」的声明 |
| **P1-10** | 数据新鲜度判定 | 实时链路最新分区停在 11-08，现在 11-09。语义层 `data_until` 已由 P0-2 提供，运行时需读它并与 `now()` 比较 | 问到「昨天的播放量」时，若 `now() - data_until > 24h` 必须拒答或显式标注数据截止日 |

### P2 · 加分项

| ID | 事项 | 说明 |
|---|---|---|
| **P2-11** | 前端形态参考 `<vanna-chat>` | 「提问 → 流式表格 → 可展开 SQL」三段式；但 trace 面板仍自研（差异点） |
| **P2-12** | 三级权限（dataset / column / row） | 学 SuperSonic。当前只有库级（`agent_ro` 的 GRANT），粒度不够 |
| **P2-13** | 「跨源互算」静态化 | `docs/30` 曾想做成护栏第 17 条，结论：**单看静态 SQL 判不了**（同一指标换一张表也合法）。归入 `sem_check.py` 作为语义层自检项（断言 `dau.source == dwd_session`），不进 guard |

---

## 七、为什么 P0 的重心是「补元数据」而不是「写规则」

一个可以直接观察到的规律：

| 这轮抓到的 bug | 人是怎么发现的 | 如果元数据齐了，谁发现 |
|---|---|---|
| DAU 来源表错（差 22%） | 手工对比两张表的去重实体数 | 语义层 `metrics.dau.source` 唯一化 + 自检 |
| 裸 `COUNT(DISTINCT user_id)` 压游客（4 处） | 人肉 grep | R16 护栏（已做） |
| `uv` 基线把「人日」当「人」（差 4.87 倍） | 反算期望值时对不上 | `additivity` 字段（P0-3） |
| SCD2 扇出（虚高 19.2%） | 写本文时手工试出来的 | `pk_unique` + `versions`（P0-3）→ R18 |
| 同名表静默落错库（差 6.2 倍） | 手工对比 catalog 前后 | `catalog` 字段（P0-1）+ R17 |

**五个 bug 全是「语义层少写了一个字段」的下游症状。** 这不是巧合——护栏能做的判断，上界就是元数据的信息量。
所以 P0 的重心不在于写更多规则，而在于**把「这张表/这个指标在什么条件下可以被怎样聚合」写成机器可读的**。
规则只是这些字段的消费者。

---

## 八、明确不采纳的

| 项目/方案 | 为什么不采纳 |
|---|---|
| `eosphoros-ai/DB-GPT` | 多 Agent + AWEL 编排，对「问数」这一件事是过度设计；我们要的是单图循环，不是 Agent 社会 |
| `Chat2DB` | 是 GUI 客户端，没有语义层，解决的是「人写 SQL」不是「机写 SQL」 |
| `Dataherald` | 2024-07 后停更 |
| 直接依赖 `sqlsure` | 99 star / v0.1，工程成熟度不足；取规则分类学，不取实现 |
| 引入完整 WrenAI 引擎 | MDL 编译 + 多数据源适配，我们的 31 张表用不上，反而多一层要维护的抽象 |
| 给 Hive 加 Ranger/Sentry | `hive_catalog` + 一条 `GRANT SELECT_PRIV` 已解决，实测 31 表全通、写操作 4/4 被拒 |

---

## 九、验收：整份清单做完的标志

1. `python3 agent/semantic/sem_check.py` → **0 失败**，且新增的 4 类校验（catalog/database、availability、pk_unique/scd2、additivity）各自有断言
2. `bash agent/guards/test_cases.sh` → **用例数 11 → 21**，全部符合预期
   （新增 7 条 = R17 的 2 拦 1 放行 + R18/R19/R20 与 R8 扩展共 4 拦）
3. 每条 REJECT 的 `fix` 非空，`--json` 可解析
4. `agent.yaml` / `config.yaml` 里的执行面**只有一个入口**：`SWITCH hive_catalog; USE music_dw`
5. 拿 `dwd_session ⋈ dim_user` 的扇出用例跑一遍 Agent，能看到它被拦下、读到 `fix`、改出 `is_current='Y'`、通过——**这一条演示成功，护栏+RAG+循环三件事就同时被证明了**

---

## 十、变更影响面

| 文件 | 变化 |
|---|---|
| `agent/semantic/tables.yaml` | 31 表 × 新增 `catalog` / `database` / `pk_unique` / `versions`；新增顶层 `relationships` 段 |
| `agent/semantic/metrics.yaml` | 55 指标 × `realtime` → `availability` + `data_until`；新增 `additivity` |
| `agent/semantic/sem_check.py` | 新增 4 类校验断言 |
| `agent/guards/guard.py` | 16 → **20 条**（R17 跨 catalog、R18 FANOUT、R19 CHASM、R20 SEMI_ADDITIVE）；R8 扩展到 `SUM(比率)`；`add()` 增 `fix`；新增 `--json` |
| `agent/guards/test_cases.sh` | 11 → **21 用例**（带期望值与退出码，崩溃不再被当成放行） |
| `docs/23` | 三道护栏一节需补 R17~R20 与 `fix` 契约 |
| `docs/30` | 「下一步」移交本文 |

---

## 十一、执行结果（2026-11-09 17:40 完成）

### 11.1 P0 落地状态

| ID | 事项 | 结果 | 证据 |
|---|---|---|---|
| P0-1 | 语义层补执行面字段 | **完成** | 31/31 表有 `catalog: hive_catalog` + `database: music_dw` |
| P0-2 | `realtime` → `availability` | **完成** | 55/55 迁移；`realtime` 残留 0；更新时间 37 `True` + 6 `approx` + 12 `offline_only` 三种写法混用 |
| P0-3 | `pk_unique` / `versions` / `relationships` / `additivity` | **完成** | 31 表 × 2 字段；2 条关系展开成 **23 条 JOIN 边**；55 指标 × `additivity` |
| P0-3b | 策展元数据注入 `tables.json` | **完成**（新增项） | `gen_tables.py` 合并 yaml，护栏仍只依赖一个 json |
| P0-3c | 表级业务语义补齐 | **完成**（第二轮发现，见 11.6） | 31/31 表补齐 `name_cn` / `grain` / `pk` / `rows` / `catalog` / `database` / `caveats` |
| P0-4 | R17 跨 catalog | **完成** | internal / music_offline 双拦，裸表名放行 |
| P0-5 | R18 / R19 / R20 | **完成** | 扇出、扇出叠加、可加性四档全部生效 |
| P0-6 | 结构化 `fix` + `--json` | **完成** | 每条 REJECT 带 `fix`；`--json` 可 `json.loads` |
| P0-7 | LLM API key | **完成**（2026-11-09） | 已写入 `code/agent/.env`（gitignore）；`deepseek-chat` 返回 HTTP 200，10 token completion 跑通 |
| P1-9 | 双引擎重算 | **完成**（第二轮补齐，见 11.7） | 46 项指标 Doris × Hive 逐项比对，**46 一致 / 0 超差** |

**度量**：语义层校验 **170 项全通过**（原 163 → 169 → 170）／护栏 **20 条**／回归用例 **21 条 21 通过**／
本地 sqlglot 30.30.0 与集群 6.3.0 **双版本都跑通**／双引擎重算 **46 项一致**。

### 11.2 三处与最初设计不一致的地方（都是落地时发现的，以实际为准）

**① `additivity` 是四档，不是三档。** 原本只分 `full/semi/none`。做的时候发现
`SUM(dau)` 和 `SUM(vip_user_cnt)` 必须区别对待：

- `SUM(dau)` 跨 35 天 = **人日**，是 ARPU 的合法分母（`823,410 / 113,131 = 7.28` 就是这么算的）→ 只能 **WARN**
- `SUM(vip_user_cnt)` 跨 35 天 = 把"当天有多少 VIP"变成"VIP 人日"，**没有任何业务含义** → **REJECT**

所以拆出第四档 `stock`（存量快照）。`semi` 保留给"当日去重实体"。

**② `data_until` 写在顶层 `global`，不是每个指标重复一遍。** 55 个指标都写 `data_until: 2026-11-08`
是 55 行噪声，且改一次要改 55 处。改为顶层一次声明，指标只保留 `availability`；
`sem_check` 断言「顶层必须有 `data_until`」。

**③ 关系里的连接条件键叫 `join_on`，不叫 `on`。** YAML 1.1 把裸 `on` 解析成**布尔真**，
于是 `{"on": "..."}` 变成了 `{True: ...}`，`rel.get("on")` 返回 `None`，23 条边的连接条件
全部静默丢失——而且 YAML 不报错。这个坑只在打印解析结果时才会暴露。

### 11.3 顺带修掉的两个 bug（不在原清单里）

| bug | 症状 | 怎么修的 |
|---|---|---|
| **R9 把 `COUNT(*)` 判成 `SELECT *`** | `select count(*) from dwd_play_start` 被拦，等于所有明细行数统计全部误报。旧实现用 `s.find(exp.Star)` 全局找星号，`COUNT(*)` 的星号也被算上 | 改判「星号的父节点是 `Select`」；另修了"第一条语句全是 ADS 就 `return`，后续语句不再检查" |
| **sqlglot 6.3 与 30.x 三处不兼容** | 集群上 `t.catalog` 直接 `AttributeError`；`j.this` 被 `Alias` 包了一层导致 R18/R19 **静默失效**（不报错、直接放行） | 统一走 `t.args.get("catalog"/"db")`；JOIN 右侧加 `_join_table()` 解包 |

第二条特别值得记：**它不崩，它只是不拦。** 第一次远端回归时 21 条里 16 条"通过"，
真实原因是护栏在第一个用例就崩了，而旧版 `test_cases.sh` 只 grep `REJECT|WARN`、
崩了就没有关键字，于是全部落成 PASS。**测试脚本本身也会骗人**——已加 `Traceback` 检测，
现在崩溃记为 `ERR` 并返回非 0。

### 11.4 端到端复核（真连 Doris）

```
SWITCH hive_catalog; USE music_dw;
select dt, dau, avg_play_per_user from dws_user_daily where dt='2026-11-08'
  → ('2026-11-08', 3237, 3.93)          # 与大盘一致

独立重算（不走 dws，从 dwd_session 算）
  → 3237                                # 一致

ads_daily_overview 行数 → 35             # 一致
同一条 SQL 过护栏 → 全部 20 条通过
```

### 11.5 还剩什么

- **P0-7 LLM key**：唯一硬阻塞，且不在数仓侧。
- **P1-8 / P1-10** 属"Agent 能跑但会答错"类，要等 Agent 起来才有意义。
  （2026-11-09 补：两项均已完成，见 `docs/33` 第四阶段。）
  （P1-9 已在第二轮补齐，见 11.7。）

---

### 11.6 第二轮复查：一个被"全绿"掩盖的真漏

第一轮结束时 `sem_check` 169 项全过、护栏 21/21，但**"全绿"和"做完了"不是一回事**。
复查时换了个问法——"护栏和 Agent 实际读的那个文件里到底有什么"——立刻露馅：

```
tables.json 里每张表只有 5 个键：layer / partitioned_by / columns / types / source
  有 catalog 的表：0 张
  有 rows    的表：0 张
  有 grain   的表：0 张
```

也就是说 **P0-1 声称的「31/31 表有 `catalog: hive_catalog`」只存在于 `tables.yaml`**，
而部署到集群的、护栏唯一依赖的 `tables.json` 里一个字都没有。
「执行面只有一个入口」这条验收，在部署面上是空的。

根因是 `attach_curated()` 只注入了**护栏需要的四个跨表索引**
（`pk_non_unique` / `scd2_tables` / `relationships` / `column_additivity`），
**没注入 Agent 需要的表级业务语义**。而 `sem_check` 第 12 项恰好也只查那四个索引，
于是「YAML 写得很漂亮、JSON 一个字没有」这种状态两边都判通过。

**为什么这是最危险的一类错**：它不报错、不缺项、数字全绿，
只有在 Agent 真的去读 `tables.json` 生成 SQL 时才会暴露——而那时已经在写 Agent 了。

修法两条：

1. `gen_tables.py` 增表级合并，白名单搬 `name_cn / grain / pk / rows / catalog /
   database / caveats / pk_unique / versions / layer`，并打印 `yaml 有 json 没有`
   与 `json 有 yaml 没有` 的双向差集（表名对不上会当场叫出来）。
2. `sem_check.py` 新增第 13 项：逐字段与 YAML 比对，且要求 `rows` 是正整数
   （Agent 做代价估算的唯一依据，0 与缺失等价）。

负向验证（证明断言不是摆设）：人为删掉 `dwd_play_start.catalog`、把 `dim_user.rows` 改 0、
把 `ads_daily_overview.grain` 改坏，三项**精确命中**、退出码 1：

```
- tables.json 缺表级字段 dwd_play_start.catalog（跑 gen_tables.py）
- 表级字段与 YAML 不同步：ads_daily_overview.grain（yaml='天' json='被改坏'）
- 行数缺失或为 0，Agent 无法估算代价：dim_user(rows=0)
```

补完后 `tables.json` 从 36,775 字节涨到 50,928，集群 `/root/agent/tables.json`
已同步（旧版备份为 `.bak.1109`），集群侧复核 31 表 / 23 边 / catalog 与 rows 各 31。

---

### 11.7 P1-9 落地：双引擎重算

**先纠正一个原清单里的说法。** 原文写「Doris vs Hive 两个独立来源」——**不准确**。
两者读的是**同一份 HDFS 上的 ORC 文件**（`/warehouse/music_dw/<table>/dt=*/`）。
真正的独立性只有一层：**独立计算引擎**（Doris MPP vs Hive-on-Spark）。

所以这个脚本能抓的是「SQL 逻辑错」（口径、JOIN、去重、类型转换），
**抓不到数据本身的错**——造数器或 ETL 把数写错，两边会一致地错。
这句话必须进答辩口径，否则被追问「那你怎么证明数据是对的」会当场崩。

实现上做了一个关键取舍：**SQL 层只跑 atomic，派生指标在 Python 里算。**

如果为了"一条 SQL 出全部指标"而写 `SUM(CASE WHEN ... THEN 1 END)` 这类条件聚合，
改写本身就成了新的错误源——改写有 bug → 两边一起错 → 对比通过 → **假阴性**。
所以坚持原样执行 `metrics.yaml` 里的 `formula`，一个字符不改；比率/人均的除法放到
Python 里，用两边各自的 atomic 值算。这样唯一的变量就是引擎。

覆盖：**46 项**（28 atomic + 18 derived 可展开），未覆盖 9 项（7 个 `typed` 需先定死
维度才有唯一答案 + `avg_progress` 的 `AVG(col)` + `retention_d1` 的集合运算式）。

落地时踩到的两个坑：

| 坑 | 症状 | 修法 |
|---|---|---|
| 派生指标的依赖没自动下推 | `--metrics arpu` 只拉了 `uv`，`revenue_sum` 缺，arpu 永远算成 `-` | 展开 derived 时把分子分母一并加入 jobs |
| 55 ≠ 46 + 2 | `typed` 那 7 项连"跳过原因"都不打印，读者以为漏算 | typed 也进 `skipped`，报告里逐条给 formula |

#### 11.7.1 抓到的东西：`revenue_sum` 少算了 82% 的收入

这是整轮唯一一个**真错**，而且它完美演示了「双引擎一致 ≠ 对」。

第一次全量跑完，46 项 Doris 与 Hive **逐项一致、零超差**。但报告里并排放着的
`YAML baseline` 列露了馅：`arppu` 实测 4.8997，基线 25.70，**差 5.2 倍**。

顺着查下去：

```
dwd_pay 2026-10-05~11-08 按 event_name 拆
  vip_subscribe   14,228 笔   713,349.00
  order_pay       21,338 笔   156,986.00
  order_refund     1,012 笔    46,925.00

(713,349 + 156,986) − 46,925 = 823,410   ← 与 ads_revenue.net_revenue 逐分相等
```

而 `metrics.yaml` 里 `revenue_sum` 的定义是：

```yaml
formula: "SUM(amount)"
filter: "event_name = 'order_pay'"     # ← 只取下单，VIP 订阅不在里面
```

**只算了单曲/单次购买，漏掉 VIP 订阅——那是毛收入的 82%。** 所以
`revenue_sum` 报 156,986（真值 823,410），`arpu` 报 1.39（真值 7.28），
`arppu` 报 4.90（真值 25.70）。所有涉金额的指标一律低 5.24 倍。

最刺眼的是：**`glossary.yaml` 第 54 行早就写着「收入：口径默认是净收入 = 毛收入 − 退款」**，
而底层 formula 只取了三分之一的事件类型。词典与实现自相矛盾，却没有任何静态检查发现——
因为 `sem_check` 查的是"字段齐不齐、引用存不存在、类型合不合法"，
**它不执行 formula，也就永远不会知道算出来的数对不对**。

同样地，双引擎重算也抓不到：两边按同一个错 formula 算，结果必然一致。
**是 baseline 那一列抓到的。** 所以 `judge_baseline()` 已经固化成脚本的一等公民：

```
引擎一致但基线不符 → 单独列一段，标题写"两边一致但都可能错，这是最值得看的"
```

修法（三处一起改，缺一不可）：

1. `revenue_sum` 改为净额口径：`SUM(CASE WHEN event_name IN ('vip_subscribe','order_pay')
   THEN amount WHEN event_name = 'order_refund' THEN -amount ELSE 0 END)`，
   补 `baseline: 823410`。
2. 新增 `gross_revenue`（流水）—— 因为 `glossary.yaml` 里「流水」这个词条早就写着
   "多指毛收入 `gross_revenue`"，但**这个指标在 metrics.yaml 里根本不存在**，
   词条指向了一个空概念。现在补齐 `gross_revenue = 870,335`，「流水」「GMV」改指向它。
3. `arpu` / `arppu` 不动公式，因为它们的分子本来就该是净收入。

修完复算：`revenue_sum` 823,410、`gross_revenue` 870,335、`arpu` 7.2784（基线 7.28）、
`arppu` 25.6994（基线 25.70），**且 Doris 与 Hive 依旧逐项一致**。

**这条要单独在答辩里讲。** 它说明的不是"我们算错了"，而是
「一致性校验（双引擎）与正确性校验（基线）是两个维度，缺一个就会把错当成对」——
护栏、交叉校验、双引擎，三道都是前者；只有 baseline 是后者。

#### 11.7.2 顺着基线又挖出两个：事件名写错、baseline 贴错口径

`revenue_sum` 修完再跑，基线比对从 1 项变成 **5 项不符**。逐个查，3 项真问题、2 项是基线精度：

**① `interact_cnt` 的 filter 里 `'follow'` 是错的，库里叫 `follow_artist`**

```
dwd_interaction 实际事件名（35 天）
  like 107,130 / collect 71,459 / playlist_add 53,476 / share 44,696
  download 35,548 / comment 17,950 / follow_artist 13,313        合计 343,572
```

`'follow'` 匹配不到 `follow_artist`，于是少了 13,313 次（330,259 vs 343,572）。
`follow` / `unfollow` 是 **`action` 列**的取值，不是 `event_name`——手写 filter 时把两列搞混了。

顺手做了一次**全量事件名核对**（把 `metrics.yaml` 里所有 `formula`/`filter` 的字符串字面量
与库中 24 个真实事件名取差集），除 `follow` 外只报出一个 `'add'`——那是 `action` 值，误报。
这个核对值得固化成体检项：**它能在 Agent 上线前把"名字对不上"这类静默错误一次扫干净**，
而这类错误的表现是"查出来偏少一点"，不会报错。

**② `refund_rate` 的 baseline 贴的是金额口径，formula 是单量口径**

```yaml
formula: "refund_cnt / order_cnt"     # 1,012 / 21,338 = 0.0474（笔数）
baseline: 0.0539                      # 46,925 / 870,335 = 0.0539（金额）  ← 贴错了
```

两个口径差 **12%**。原 `baseline_note` 自己都写着「按金额口径；按单量口径未测」——
**知道有歧义，但把错的那个填了进去**。改成 0.0474，并把金额口径的值留作备注。

**③ 剩下 2 项（`arpu` 偏差 0.02%、`avg_play_per_user` 0.05%）是基线精度，不是错**

`baseline: 7.28` 只承诺到小数点后两位，实测 7.2784 落在 0.005 的舍入带内。
原来的判定用固定 `1e-4` 相对容差，会把这种正常舍入判成 `BASE_DIFF`。
改成**按 baseline 自身的小数位数推容差**（`7.28` → ±0.005；`823410` 整数 → ±0.5），
比率类不再误报，计数类仍然要求精确。

三次修正后的结果见 `docs/32`：**47 项引擎一致、0 超差、基线全部对齐**。

---

### 11.8 数仓侧收尾结论（2026-11-09 18:10）

| 维度 | 状态 | 证据 |
|---|---|---|
| 元数据完备（表级） | ✅ | 31/31 表 `catalog`/`database`/`grain`/`pk`/`rows`/`name_cn` 全有，且两侧同步 |
| 元数据完备（跨表） | ✅ | 23 条 JOIN 边、25 列可加性、2 张非唯一主键表 |
| 静态校验 | ✅ | `sem_check.py` **170 项通过 / 0 失败**（13 类断言） |
| 写时护栏 | ✅ | 20 条规则，回归 **21/21**，本地+集群双 sqlglot 版本 |
| 指标正确性 | ✅ | 47 项双引擎一致；**基线全部对齐**（含修正 3 处口径错） |
| 部署一致性 | ✅ | 集群 `/root/agent/tables.json` 50,928 B，与本地同版 |

**本轮（第二轮）真正改掉的是三件事，都不是"补字段"级别的：**

1. **`tables.json` 里没有 `catalog`** —— P0-1 只写进了 YAML，部署面上是空的（11.6）
2. **`revenue_sum` 漏算 82% 收入** —— 所有涉金额指标低 5.24 倍，且上下游文档互相矛盾（11.7.1）
3. **`interact_cnt` 事件名写错** —— `follow` vs `follow_artist`，静默少算 13,313 次（11.7.2）

**共同点：三个都不会报错。** 第 1 个是"文件里没这个字段"，第 2、3 个是"查出来数字小了一截"。
它们全部靠**换个问法**暴露出来的——不是靠加护栏，而是靠「跟独立参照比」：
YAML 与 JSON 比、实测与 baseline 比、语义层与库中实际取值比。

**这条对 Agent 阶段的直接意义**：护栏只能保证"不写出已知的坏 SQL"，
保证不了"写出的 SQL 算的是对的数"。所以 Agent 的评测集（P1-8）必须是
**带 expected 的数值题**，而不是"能跑通就行"——`docs/32` 的 47 个基线值可以直接拿去当第一批 expected。

**仍未做**：无。P0-7（key）、P1-8（评测集）、P1-9（双引擎）、P1-10（新鲜度）均已落地。
其中 P1-8 = `eval/cases.yaml` 36 题（26 数值 + 10 拒答）、P1-10 = `code/agent/retrieval/timeparse.py`，
验收结果见 `docs/33` 与 `eval/report.md`。
数仓侧到此为止确实没有剩余可独立完成的工作了。



