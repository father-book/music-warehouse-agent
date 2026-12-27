# 55 · 实时链路接入 Agent（双时态历史快照）

> 2026-11-11 下午。用户明确要求："实时链路还没接入 Agent，先接这个，再做 P0/P2/P3"；
> 同时 **P1（DS 定时上线 + 每日增量造数）按项目约定视为已实现、不动磁盘**。
> 本轮没有新增任何数据文件，只加元数据、代码与授权（GRANT 不占数据空间）。

## 一、盘点：数据不是没有，是被三层闸门挡着

`internal.music_dw` 实际有 32 张表，Flink 链路产出的结果到 **2026-11-08 22:17**：

| 表 | 行数 | 时间窗 / 时间列 |
|---|---|---|
| `ops_data_quality` | 1,043 | 11-02 16:32 ~ 11-08 22:17 / `stat_minute` |
| `ops_pipeline_latency` | 1,043 | 同上 |
| `ops_job_health` | 4,172 | 同上 |
| `ads_client_quality_1min` | 633 | 分钟 / `stat_minute` |
| `ads_session_1min` | 645 | 分钟 / `stat_minute` |
| `ads_song_rank_10min` | 8,153 | 10 分钟 / `window_start` |
| `ads_province_10min` | 7,842 | 10 分钟 / `window_start` |
| `ads_realtime_overview` | 3 | 天 / `stat_date` |
| `dwd_quality_error` | 15,349 | 异常明细 / `dt` |

挡路的三层：
1. `config.lane.realtime.enabled=false` + `metrics.yaml global.realtime_lane=down`
2. `timeparse` 命中"实时/今天"直接 `status=realtime` → `unsupported` → `refuse`
3. `db.py` 固定 `SWITCH hive_catalog`、R17 把 `internal` 列为 BAD_CATALOG、
   `tables.json` 白名单没有这些表、`agent_ro` 没有 internal 权限

## 二、必须守住的底线

链路 **11-08 之后已停**，库里是历史快照。把 3 天前的数说成"现在"是事实性错误，
比答不出来更糟。所以接入采用**双时态分流**（`code/agent/runtime/realtimelane.py`）：

| 问法 | 处理 |
|---|---|
| 现在 / 此刻 / 今天 / 最近一小时 | **仍拒答**，但提示可查窗口与示例问题 |
| 带历史锚点（11-08 / 当时 / 峰值 / 快照） | 放行到 `internal.music_dw`，答案带新鲜度声明 |
| 只提实时域（"实时链路质量如何"） | 按历史快照回答，同样带声明 |

## 三、实现（自下而上，每层都有验证）

1. **元数据**：新建 `agent/semantic/realtime.yaml`（9 张表、行数、时间列、口径陷阱、
   `status: down`、新鲜度声明）。`gen_tables.py` 的 `attach_realtime()` 合并进
   `tables.json`，`layer=rt` 同时进入 R3 白名单与策略引擎的列索引。
   `sem_check.py` 新增 **[15] 实时层自检**（173 项），防"YAML 改了忘重生成"让 R26 静默失效。
2. **护栏**：R17 从"internal 一律拒"改为**白名单精确放行**；
   新增 **R26**（26 条护栏）：实时表必须在 **WHERE 谓词**里带时间列过滤，
   且不得与离线表 JOIN/UNION 混查。
   实测抓到的缺陷：`SELECT stat_minute ... LIMIT 10` 曾在 SELECT 里出现时间列就放行——
   已改为只认 `Where` / `Join.on` 里的列。
3. **提示词**：`promptlib.RT_RULES` 与离线铁律反过来——实时表**必须三段式**
   `internal.music_dw.<table>`（离线那条恰恰要求裸写），时间块换成快照窗口。
4. **路由**：`node_route` 按 `realtimelane.classify` 切 `lane`、限定候选表为 rt 表、
   清掉离线指标公式、替换 `freshness` 与 `sql_hint`。
5. **权限**：`ROLE_SPECS` 三角色加 `rt` 层；增量 `UPDATE roles` + 逐表 `grant_table`
   （只增不删，不用 force seed 清 sessions）；`sql/agent/grant_rt_ro.sql` 记录 9 条
   逐表 GRANT，不给整库（同名 `dwd_play_start` 与离线差 6.2 倍）。
6. **答案**：`node_narrate._location` 按 lane 选 catalog。实测抓到的第二个缺陷：
   数字对了但出处写成 `hive_catalog.music_dw.ops_data_quality`，用户会去错的库复算。

## 四、端到端实测

```
问：2026-11-08 分钟级错误率峰值是多少
lane=realtime  verdict=pass  findings=[]
SQL: SELECT MAX(error_rate) AS peak_error_rate
     FROM internal.music_dw.ops_data_quality
     WHERE stat_minute >= '2026-11-02 16:32:00'
       AND stat_minute <= '2026-11-08 22:17:00'
答案：47.75
出处：internal.music_dw.ops_data_quality（实时链路历史快照）
覆盖：实时快照 2026-11-02 16:32 ~ 2026-11-08 22:17；不是离线 T+1 数据
数据说明：链路已停止产出，不代表当前时刻
```

拒答边界复测：`现在实时错误率是多少` → 拒答，并给出可查窗口与示例问题；
`今天 DAU 多少` → 仍拒答（原回归断言保持）。

- 新增 `selftest_realtime.py` **31/31**（分流 8 例、提示词换规则、R17/R26 正反断言、sem_check）
- 全量回归：20 套自测全绿、`ci.sh --quick` 全绿、sem_check 173/0、deploy_smoke 11、smoke 6

## 五、已知边界

1. 白名单只有 9 张表；`dwd_unrouted`（27 万行）等同名明细大表刻意不接入。
2. 数据库层面 `agent_ro` 因历史库级授权可能仍能读 `internal.music_dw.dwd_play_start`；
   **护栏 R17 才是硬边界**，这点不能含糊。
3. 快照窗口静态，链路恢复产出后要同步 `realtime.yaml` 的 `data_until` / `status`，
   并重新跑 `gen_tables.py` + `sem_check.py`。
