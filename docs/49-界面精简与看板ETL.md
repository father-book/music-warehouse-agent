# 49 · 界面去技术化 + 图表看板 + ETL 开发

时间：2026-11-10 晚。改动全部在 `code/agent/web/index.html`、`code/agent/webapp.py`、
`code/agent/runtime/etlguard.py`（新）、`code/governance/{schema.sql,store.py}`。

## 1. 界面去技术化（用户反馈：agent 的调用过程不该给用户看）

- 答案卡只留**结果**：大数字 / 折线图 / 表格 / 提示条。
  元信息网格（时间窗口、数据源、命中指标、窄表形态、新鲜度、护栏轮次）整体删除；
  `verdict`、指标码标签删除；缓存命中保留一个 tag。
- **复算 SQL、查看纯文本答案、节点执行日志**全部收进底部折叠条
  「执行过程与技术细节」（默认收起）——答辩要讲细节时展开即可。
- 追问沿用上一轮口径的说明改为正文末一行小字（保留口径透明性）。
- 顶栏「审计 / 评测看板」按钮移入「状态」浮层的"入口"行。
- 有用户价值的提示保留：请求超点 warn、维度口径 warn、拒答理由。

## 2. 结果自动画图（不引外部库）

`renderChart(cols, rows)`：2~60 行、≥60% 数值列才画。

- 首列是时间（dt/date/日期 或 `YYYY-MM-DD` 模式）→ **折线**：网格 + 面积渐变 +
  数据点（≤16 行）+ 首中尾 x 标注；最多 3 条序列。
- 否则 → **横向条形**：label 左侧、数值右标，>15 行截断提示。
- 表格保留在图下方；y 轴刻度 `_axisNum`（≥1万 显示 3.33w，否则千分位）。

## 3. 经营看板（analyst / pm / engineer 均可用）

- `POST /api/chart`：**不走 LLM**。语义层指标（formula+source+filter）机械拼 SQL →
  `policy.apply`（行级 scope、列脱敏与问数同源）→ 执行。两种模式：
  指标模式 `{metric, kind, days, dim}`；预聚合表模式 `{table, value_col, ...}`。
- 前端「看板」弹层 2×2：销售额走势、活跃用户走势（折线）；各省份活跃、各品类播放（条形）。
- 坑：`genre` 不在 `dwd_play_start`，品类分布走 `dws_genre_daily`（表+列模式）。

## 4. ETL 开发（仅 data_engineer）

探测确认 `agent_ro` 只有 Select 权限（Doris 无 CREATE），因此 ETL 采用
**生成 + 校验 + 登记**模式，不在系统内执行：

- `POST /api/etl`：需求 → 召回 3 张表结构 → `gateway.chat(caller="etl")` 生成
  `CREATE TABLE music_dw.dev_* AS SELECT`（JSON 输出）→ `etlguard.validate`。
- `etlguard.py` 四道静态检查 + EXPLAIN 实证：
  1. 语句类型：仅 CTAS 单语句；2. 目标表必须 `music_dw.dev_` 前缀；
  3. 源表必须在语义层登记；4. DROP/DELETE/TRUNCATE/ALTER/GRANT 拒；
  5. SELECT 部分真跑一次 EXPLAIN。
- 登记进 PG `etl_scripts`（requirement / sql / checks / status=generated|verified），
  可追溯"谁在什么时候让 agent 生成了什么"。
- 前端：engineer 登录才显示「ETL」按钮（其他角色 403，藏掉更诚实）；
  弹层含需求输入、校验清单（绿✓/红✗）、SQL 复制、历史列表。
- **升级路径**：将来给 agent 建一个有 CREATE 权限的账号并写入 vault，
  把执行接在 etlguard 全绿之后即可变成真正的一键建表。

## 5. 验证

- `selftest_etlguard.py` 13/13（四道检查 + 危险词 + INSERT 拒 + 大小写变体 + summarize）
- selftest_conversation 35/35、bc quick 11/11、eval 抽样 3 题 100%、deploy_smoke + smoke 全过
- 实测：pm 调 /api/etl → 403；未知指标 → 400；engineer 生成 `dev_dau_launch_daily`
  四项全过、EXPLAIN 通过、登记 #3；看板四卡 57~154 ms 全部渲染
