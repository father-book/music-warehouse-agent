# 50 - ETL 闭环实录：补上"各省销售额"这个真缺口

日期：2026-11-11。本文是一次完整的 **Agent ETL 开发闭环**实录：从一次拒答出发，
定位缺口 → Agent 生成 → 静态校验 → 人工口径复核（拦下一个真实口径错误）→ 执行 →
登记语义层 → 权限交付 → 全链路验证。可直接作为论文"ETL 协同开发"小节的案例素材。

## 一、问题起点

数据开发工程师问：**"帮我简要最近 7 天每个省份的销售额概况"** → 拒答。

错误明细（护栏输出）：

- `R3-越权名单：dws_trade_province_daily 不在数据白名单（共 31 张）`
- `R4-字段存在性：pay_amt 在 31 张登记表列清单中都不存在`

**根因一：拒答是护栏在正确工作。** `dws_trade_province_daily` / `pay_amt`
是大模型编造的表名和字段名——它知道用户要"省份×销售额"，就猜了一个很像样的名字。
护栏发现表、字段都不在语义层 31 张登记表里，宁拒不编。

**根因二：数仓确实缺这张表。** 盘点：

| 有什么 | 缺什么 |
|---|---|
| `dws_revenue_daily`：销售额（gross/net_revenue）但粒度是全国×天 | 省份维度 |
| `dws_province_daily` / `ads_province_dist`：省份维度但只有 DAU/播放 | 金额字段 |
| `dwd_pay`：明细层有 province + amount + event_name，**数据齐** | 没人聚合成省×日汇总 |

结论：**数据能答，表不存在，和角色无关**——换成分析师问同样被拦。

## 二、闭环七步

1. **生成**：engineer 调 `POST /api/etl`，Agent 生成 CTAS 并通过 etlguard 四项校验
   （CTAS 单语句 / `dev_` 前缀 / 源表白名单 / 危险词 + EXPLAIN 实证）。
2. **人工口径复核（本次最有价值的一步）**：Agent 首版 SQL 只取
   `event_name='order_pay'`——这正是 metrics.yaml `revenue_sum.trap` 记录过的口径坑
   （漏 VIP 订阅 82% 的毛收入，会**低估 5.24 倍**）。etlguard 只证"能跑"，不证"口径对"；
   人工对照指标层 trap 修正为
   `SUM(CASE WHEN event_name IN ('vip_subscribe','order_pay') THEN amount
   WHEN event_name='order_refund' THEN -amount ELSE 0 END)`。
   **"生成 ≠ 正确"，这是论文里 ETL 边界小节的核心论据。**
3. **执行**：Doris 不允许向外部 catalog INSERT（`NativeInsertStmt` 限制，
   `enable_external_ddl=true` 只放开 DDL），改走 **Hive 引擎 CTAS**（161 节点，
   表落 HDFS + Metastore，Doris hive_catalog 自动可见，且天然落在
   agent_ro 的 `music_dw.*` 授权内）。
4. **元数据刷新**：Hive 侧重建后 Doris 仍显示旧 schema——hive_catalog 有元数据缓存，
   需 root 执行 `REFRESH TABLE music_dw.dev_province_revenue_daily`
   （agent_ro 无 DROP 权限做不了这件事）。
5. **登记语义层**：`sql/offline/15_dev_tables.sql`（结构权威 DDL）+
   `tables.yaml` 策展条目（grain/pk/rows/caveats）+ `metrics.yaml` 新原子指标
   `revenue_sum_province`（formula=SUM(net_revenue)，source=dev 表）+
   `glossary.yaml` 补口语词 **"销售额" → revenue_sum**（此前只有"收入"没有"销售额"，
   导致检索层完全空命中，LLM 只能瞎选表）→ 重跑 `gen_tables.py` +
   `sem_check.py`（171 项全过，32 表 / 57 指标）。
6. **权限交付**：`ROLE_SPECS` 的 layers 把 `dev` 层加进 analyst / pm
   （engineer 本来全层可见），重跑 `seed(force=True)` 展开表级 allow 行。
7. **验证**：
   - 问数：同一句"最近7天每个省份的销售额概况" → `verdict: pass`，收入金额（净）×省份，
     广东 12,444 与直接查表**逐分相等**；
   - 看板：`/api/chart` 用 `revenue_sum_province` 机械拼 SQL，全国 31 省；
     华东账号（analyst_east）行级裁剪后只剩 7 省份——与问数同源的 policy 生效；
   - 回归：deploy_smoke 11/11、selftest_conversation 35/35、smoke.py 6/6。

## 三、本次踩坑清单（可复用）

| 坑 | 现象 | 处置 |
|---|---|---|
| Doris 外表 catalog 不许 INSERT | CTAS 报 `not allowed in 'NativeInsertStmt'` | 走 Hive 引擎建表 |
| 单 BE 副本数 | internal CTAS 报 replication 3 > backend 1 | （改走 Hive 后绕开） |
| hive_catalog 元数据缓存 | 重建后 Doris 看到旧 schema | root `REFRESH TABLE` |
| glossary 缺口语词 | "销售额"检索空命中，LLM 瞎选表 | glossary 补词条 |
| metrics.yaml 有 lru_cache | 改 yaml 不重启不生效 | 重启 webapp |

## 四、留下的资产

- 数仓：`music_dw.dev_province_revenue_daily`（31 省 × 35 天 = 1078 行，
  净收入合计 823,410 与指标 baseline 逐分相等）
- 语义层：第 32 张表 + 第 57 个指标 + "销售额"词条
- 登记：`etl_scripts` #6（口径修正版，含人工复核标记）；#3~#5 为 Agent 原始生成版
- 看板：新增"销售额 · 各省份分布"卡（第 5 卡，奇数卡自动跨全宽）

## 五、同日追加：建表意图分流 + 分步推理 ETL

用户实测暴露两个交互缺陷：① 对 engineer 说"帮我加一个 ads 表"被**问数链路截胡**，
返回一张查询表格冒充建表结果（表根本没建）；② ETL 生成是黑盒，看不到设计推理。

三项修复：

1. **意图分流**（`webapp.py`）：`_CREATE_INTENT_RE` 匹配建表/加表/新增表类措辞，
   命中即从问数链路分流——engineer 转 ETL 面板（需求自动带入并触发生成），
   非 engineer 返回引导说明（说明问数与数仓开发的职责边界）。刻意保守（宁漏勿错）：
   "做一张报表"不命中，"ads_revenue 是谁建的"不命中，"加一个 ads 表"命中。9 条正反例全过。
2. **分步推理 ETL**：`_ETL_SYSTEM` 要求模型先输出设计推理
   （需求理解 / 源表选择 / 口径设计 / 表设计，含 Top N 物化 vs 明细的取舍）再写 SQL；
   服务端追加两条**系统实证步骤**（etlguard 四项 + EXPLAIN 真跑结果、人工复核提醒）。
   前端渲染为编号时间线。系统的步骤不可省——它是唯一不会说谎的部分。
3. **指标联动召回**：金额类需求字面不含事实表名，`find_tables` 漏掉 `dwd_pay`，
   模型拿不到事实表就把 `event_name` 的取值**脑补成三张表**
   （vip_subscribe/order_pay/order_refund），EXPLAIN 抓出 `Unknown table`。
   修复：命中的指标的 source 表强制并入【可用表】，指标 formula 作为权威口径附进 prompt。
   修复后同一需求生成质量：四项检查 + EXPLAIN 全过，正确用 dwd_pay 单表
   + CASE WHEN 口径 + ROW_NUMBER() 物化 Top20（etl_scripts #8）。

这一段的论文价值：**"先推理后生成 + 系统实证兜底"的分工**——模型推理负责可解释性，
系统校验负责真实性；且第二次实测证明，生成质量的瓶颈常在**召回**而不在模型能力。

## 每日调度补全（2026-11-11 下午）

用户指出：agent 只会生成一次性建表语句，没有"每天自动更新"的调度代码。补全为
**建表 SQL + 每日重刷 SQL + 调度脚本** 三件套：

- **每日重刷 SQL**（模型产出）：`INSERT OVERWRITE TABLE <同一目标表> SELECT ...（与
  CTAS 的 SELECT 口径逐字一致）... WHERE dt <= '${hivevar:bizdate}'`。
  选**全量重刷**而非增量追加：dev_* 都是小聚合表（万行级），全量重刷代价可忽略，
  换来的是重跑幂等——同一天失败重试、手工补数都安全。Hive 实测：同一 SQL 连跑
  3 次，行数恒为 17,178。
- **调度脚本**（系统确定性生成，不走 LLM）：T-1 传参、hive -f 执行、日志、
  DolphinScheduler 接入参数（每日 01:30、上游依赖 dwd_pay T-1 分区就绪、失败重试
  2 次告警）。脚本必须可审计，所以由代码生成而不经模型之手。
- **etlguard 新增 validate_daily / summarize_daily**：只收 INSERT（OVERWRITE）单语句、
  目标仍限 dev_ 前缀、必须 OVERWRITE（INTO 追加重跑会重复计数）、时间上界必须
  `${hivevar:bizdate}` 参数化、EXPLAIN（bizdate 替换为样本日期）实证。
  自测 12→26 项全过。

### 又一次"校验通道 ≠ 执行通道"的教训

首版重测时 EXPLAIN 全过，但 Hive 真跑 `ParseException`：模型写了
`hive_catalog.music_dw.dwd_pay` 三段式表名——**Doris 的 EXPLAIN 认识它（那是 Doris
的 catalog 语法），而执行通道 161 的 Hive 引擎不认识**。与方案 B 里"Doris 不允许向
外部 catalog INSERT 所以改走 Hive"是同一类问题：护栏在 A 通道验证、生成物在 B 通道
执行，两条通道语法差异必须由静态检查显式覆盖。修复：etlguard 新增 `catalog_ok`
检查（出现 `hive_catalog.` 前缀即拒），prompt 明确两段式 `music_dw.<表名>` 规则。

### 真实闭环验证（dev_province_daily_top20_user，etl_scripts #13）

CTAS 建表 → 每日 SQL 重刷 → 再重刷 → 行数 17,178 恒定（31 省 × 35 天 × Top20，
部分省份天数不足），每省 700 行封顶。全流程零 FAILED。

论文价值：ETL 交付物从"一条能跑的 SQL"升级为"可挂调度的作业"；且再次证明
**EXPLAIN 通过 ≠ 能执行**，护栏必须对齐真实执行通道。
