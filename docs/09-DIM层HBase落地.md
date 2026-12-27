# 09 · DIM 层落地 HBase（真实歌曲 / 歌手）

> 目标：把 ADR-007 规划、但一直停在「只装了 HBase、维表没进去」的 DIM 层真正补齐，
> 并让它**参与实时查询路径**，而不是当摆设。
>
> 状态（2026-11-01）：**方案与全部 SQL/脚本已就绪；161 的 jar 与 Gateway 重启已完成，
> 实测发现还需补 Hadoop classpath 并重启整个 Flink 集群；162 建表待执行**。详见第六节踩坑记录。
> 本文如实标注每一步「已完成 / 待执行」，不要把「文件写好」当成「链路跑通」。

---

## 一、先纠错：connector 支持 LOOKUP JOIN，不用写 Java UDF

ADR-007 曾写下一条查证结论：

> `flink-sql-connector-hbase-2.2` 存在 1.17.1 版本，可作 source/sink，**但未实现 LookupTableSource，不能用于 LOOKUP JOIN**。

**这条是错的。** 2026-11-01 直接解包 `dist/flink-sql-connector-hbase-2.2-1.17.1.jar`
（26.8 MB，Flink 1.17.1 官方构件）逐类核对，证据如下：

| 证据 | 内容 |
|---|---|
| `META-INF/services/org.apache.flink.table.factories.Factory` | 注册 `org.apache.flink.connector.hbase2.HBase2DynamicTableFactory` |
| `HBase2DynamicTableFactory` | 同时实现 `DynamicTableSourceFactory` + `DynamicTableSinkFactory`，`factoryIdentifier()` = `hbase-2.2` |
| `HBaseDynamicTableSource` | 实现 `LookupTableSource` 与 `ScanTableSource`，有 `getLookupRuntimeProvider(LookupContext)` |
| 具体实现类 | `HBaseRowDataLookupFunction`（同步）、`HBaseRowDataAsyncLookupFunction`（异步） |
| 可选配置 | `lookup.async` / `lookup.cache.max-rows` / `lookup.cache.ttl` / `lookup.max-retries`；工厂还引用通用 `LookupOptions` 与 `DefaultLookupCache` |
| 限制（常量池里的报错文本） | `Currently, HBase table can only be lookup by single rowkey.` |

结论：**「按 rowkey 点查 HBase 维表」是 connector 自带的纯 SQL 能力**。
ADR-007 里「自定义 `ScalarFunction` + `hbase-shaded-client`」这一整套 Java UDF 工作量为零。

> 教训值得单独记：查证时看到的是「社区文章说 HBase connector 不支持 lookup」，
> 没有对**实际下载的 jar** 做校验。凡是「某组件支不支持某能力」这类会决定架构形态的判断，
> 应该以 `jar tf` / 类常量池为准，而不是转述。答辩被问「怎么确认的」时，能拿出上面这张表。

### 由此带来的方案变化

| | ADR-007 原案（A 路线） | 本文采用（A′ 路线） |
|---|---|---|
| 维表入 HBase | Flink SQL `hbase-2.2` sink | 不变 |
| 维表关联 | 自写 Java `ScalarFunction` 同步点查 | **`LOOKUP JOIN`，纯 SQL，零 Java 代码** |
| 客户端依赖 | 需额外引 `hbase-shaded-client:2.4.11` | 不需要，connector 自带 shaded client |
| 缓存 | UDF 里手写 2 万行 LRU | connector 内置 lookup cache（默认不缓存，可调 PARTIAL） |
| 作业形态 | 4 个 Flink 作业 + 1 个 UDF jar | 4 个 Flink 作业 + 1 个**一次性**装载作业 |

ADR-007 其余结论（HBase 作 DIM 存储、RowKey 散列前缀、单节点部署在 162、
「性能不优于 MySQL，收益在架构完整性」）**全部保留**。

---

## 二、整体形态

```
                    ┌────────────────────── 一次性装载作业（bounded）──────────────────────┐
 Doris 镜像表 6 张 ──→│  Flink SQL：doris source → hbase-2.2 sink                            │
 (1486/50/230/      │  dim_song 装载时预关联 artist/album，打平进一行                        │
  600/16440/3000)    └───────────────────────────┬───────────────────────────────────────┘
                                                 ↓
                                   HBase（WWC162，单列族 cf，6 张表）
                                                 ↑ LOOKUP JOIN（按 rowkey 点查）
                                                 │
 music_events → [作业 A] → ods_music_event → [作业 B] → dwd_play_end（带真实歌名/歌手）
                                                   └→ dwd_play_end topic → [作业 C/D] → DWS/ADS
                                                                              ↓
                                                                    大屏（DWD 直读维度列）
```

**四层仍然全部由 Flink 写入，生产链路里没有任何脚本参与计算。**
`code/pipeline/dwd/add_dim_columns.py` 是 DDL 变更工具、`code/pipeline/dim/check_hbase_dim.py` 是验证工具，
都不在运行时链路上。

---

## 三、HBase 表设计

### RowKey

```
rowkey = SUBSTRING(MD5(业务ID), 1, 2) + "_" + 业务ID
```

- 顺序 ID（`S000001`、`A00001`）直接做 rowkey 会让写入集中在一个 region；
  2 位 md5 前缀把连续 ID 打散到 256 个桶，规避写热点。
- 复合主键 `dim_playlist_song` 用 `playlist_id + '|' + song_id` 拼成单一业务 ID 再散列。
- **当前只有 1 台 RegionServer、总共 2 万余行，散列前缀没有实际收益**，
  它是为「千万级 + 多 RS」保留的设计（ADR-006 的规模论证），单 RS 下不预分区。
- 装载侧与查询侧必须用**逐字相同**的表达式还原 rowkey，否则命中率为 0 且不报错。

### 六张表（统一单列族 `cf`）

| 表 | rowkey | cf 内的 qualifier | 行数 |
|---|---|---|---|
| `dim_song` | md5 前缀 + song_id | song_id, song_name, artist_id, **artist_name**, artist_country, album_id, **album_name**, genre, duration, release_date, mbid | 1486 |
| `dim_artist` | md5 前缀 + artist_id | artist_id, artist_name, country, genre, mbid, type | 50 |
| `dim_album` | md5 前缀 + album_id | album_id, album_name, artist_id, release_date | 230 |
| `dim_playlist` | md5 前缀 + playlist_id | playlist_id, playlist_name, creator_user_id, genre | 600 |
| `dim_playlist_song` | md5 前缀 + pl\|song | playlist_id, song_id, seq | 16440 |
| `dim_user` | md5 前缀 + user_id | user_id, nickname, age, gender, city, register_time, vip_level | 3000 |

**为什么 `dim_song` 里冗余了歌手名和专辑名**：

流式侧只需要「song_id → 歌名 + 歌手 + 曲风 + 专辑」这一次点查。若把 artist 单独放一张表，
作业 B 就得做两级 LOOKUP JOIN（song → artist_id → artist），每条事件两次 HBase RPC。
维表是「一次装载、长期不变」的，在装载阶段把常用维度打平进同一行
（HBase 稀疏列天然适合宽行），是**用装载成本换查询路径**的典型取舍。

代价：歌手改名要重灌维表。本项目的维表本来就设计为一次性装载，可接受；
若维表变成 CDC 流，这里就要改成维表 join 后再写宽表，属于另一个设计。

---

## 四、装载：Doris 镜像 → HBase

文件：`sql/dim/hbase_dim_load.sql`（配合 `sql/dim/hbase_create_tables.txt` 先建物理表）

- **源不是 CSV 文件，而是已经校验过的 Doris 镜像表**。同一份数据两种存储，
  装载完可直接对账，这本身就是论文「技术选型」一节的对照素材。
- 6 个 `INSERT` 放在一个 `EXECUTE STATEMENT SET`，一个 bounded 作业、只占 1 slot，跑完自动 FINISHED。
- 所有字段统一写成 `STRING`（HBase 只存 byte[]），空值在 SELECT 里 `COALESCE` 成 `''`。
- `ROW<...>` 的外层字段名 `cf` 就是列族名，内部字段名就是 qualifier；
  `PRIMARY KEY (rowkey) NOT ENFORCED` 是 `hbase-2.2` 的硬性要求。

Flink HBase sink **不会自动建表**，必须先执行 `hbase_create_tables.txt`。

---

## 五、作业 B 接入 LOOKUP JOIN

文件：`sql/realtime/job_b_dwd_dim.sql`（原 `job_b_dwd.sql` 保留作「未接 DIM」对照）

```sql
CREATE TEMPORARY VIEW v_dim AS
SELECT t.*,
       COALESCE(d.cf.song_name,   '') AS dim_song_name,
       COALESCE(d.cf.artist_name, '') AS dim_artist_name,
       COALESCE(d.cf.genre,       '') AS dim_genre,
       COALESCE(d.cf.album_name,  '') AS dim_album_name
FROM v_tagged AS t
LEFT JOIN dim_song_hbase FOR SYSTEM_TIME AS OF t.proc_time AS d
ON CONCAT(SUBSTRING(MD5(COALESCE(t.p_song_id, '')), 1, 2), '_',
          COALESCE(t.p_song_id, '')) = d.rowkey;
```

几个刻意的取舍：

1. **`src_ods` 加 `proc_time AS PROCTIME()`** 并一路透传到 `v_tagged`，
   这是 `FOR SYSTEM_TIME AS OF` 要求的处理时间属性。
2. **只有 `dwd_play_end` 这一路读 `v_dim`**，其余 8 路仍读 `v_tagged`。
   若把 `v_dim` 铺到所有 INSERT，同一条事件会被重复点查 9 次。
   play_end 是主事实表（完播率、切歌率、榜单都基于它），维度退化到它收益最大；
   其余明细表保留 `song_id` 外键按需关联，避免无差别宽表化。
3. **用 `LEFT JOIN`**：维表查不到时事件不丢，维度列为空串，
   大屏 `COALESCE` 兜底显示 song_id，绝不会因为维表缺一行就少算一次播放。
4. **本轮不配 lookup 缓存选项**，用 connector 默认（每条一次 HBase RPC）。
   1486 行维表、几百条/秒的吞吐完全够；跑通后再开
   `lookup.cache = PARTIAL` + `lookup.partial-cache.max-rows = 5000` 调优。
   注意 HBase **只能按单一 rowkey lookup**，不能按其它列查——这正是 RowKey 设计要与主键绑定的原因。

### DWD schema 变更

`dwd_play_end` 增加 4 列（放在表末尾，与 sink 列序一致）：

```
song_name VARCHAR(128), artist_name VARCHAR(64), genre VARCHAR(32), album_name VARCHAR(128)
```

由 `code/pipeline/dwd/add_dim_columns.py` 执行。为什么单独写脚本：Doris 的 ALTER 是异步 schema change job，
同表同时只允许一个未完成的 job，4 条 ALTER 连发后 3 条会失败；脚本逐条提交并轮询
`SHOW ALTER TABLE COLUMN` 到 FINISHED 再发下一条，且幂等。

**`dwd_play_end` topic 不改列**，作业 C/D 完全不动 —— 这是把改动面压到最小的关键。

### 大屏

`dashboard/app.py` 的榜单查询改为：

```sql
COALESCE(MAX(NULLIF(d.song_name, '')), MAX(s.song_name), d.song_id) AS song_name
```

即**优先读 DWD 里已退化好的维度列，查不到才回退 join Doris 镜像表**。
这样无论作业 B 是否重启、历史数据有没有维度，榜单都显示真实歌名，不存在中间态空白。
做完这步，正常路径下大屏不再需要查询时关联维表 —— 这正是分层设计的本意
（docs/08 第八节当初的设想，现在用 HBase 而非 UDF 实现）。

---

## 六、部署步骤（哪些已完成、哪些要在集群上敲）

### 已完成（本机）

- [x] jar 解包核验，确认 Lookup 能力，修正 ADR-007
- [x] `sql/dim/hbase_create_tables.txt`、`sql/dim/hbase_dim_load.sql`
- [x] `sql/realtime/job_b_dwd_dim.sql`
- [x] `code/pipeline/dwd/add_dim_columns.py`、`code/pipeline/dim/check_hbase_dim.py`
- [x] `dashboard/app.py` 兼容 DWD 维度列
- [x] `code/pipeline/realtime/check_flink_sql.py` 修复（支持 `ROW<...>` 与 `PRIMARY KEY` 行），
      全部 5 个 job 文件 + 装载文件自检通过
- [x] HBase 单节点（WWC162）安装与 `create/put/scan/drop` 验证 —— 见上轮
- [x] Doris 6 张镜像表数据核对：1486 / 50 / 230 / 600 / 16440 / 3000

### 进度（集群侧）

- [x] **161**：connector jar 已放进 `/opt/module/flink/lib/`，SQL Gateway 已重启
      （`/v1/info` = `Apache Flink 1.17.1`），四个作业仍 RUNNING
- [x] **Windows**：Gateway 里 3 条 SET + 12 张 `CREATE TABLE` 全部 FINISHED，
      `hbase-2.2` factory 已被找到
- [x] **Windows**：Doris `dwd_play_end` 已加 4 列（28→32），
      `check_sink_schema.py` 对 8 张 sink 校验全通过
- [ ] **161**：设置 `HADOOP_CLASSPATH` 并重启 Flink 集群 + SQL Gateway（原因见下）
- [ ] **162**：下载 `hbase_create_tables.txt` 并 `hbase shell` 建 6 张表
- [ ] **Windows**：提交 `hbase_dim_load.sql`，等作业 FINISHED
- [ ] **Windows**：重提 A/B/C/D 四个作业（B 用 `job_b_dwd_dim.sql`）
- [ ] **Windows**：`check_hbase_dim.py` 全链路验证 + 大屏确认真实歌名

### 踩坑（2026-11-01 实测）：只重启 Gateway 不够，必须给 Flink 补 Hadoop classpath

Gateway 重启后所有 `CREATE TABLE` 都成功，但 `EXPLAIN PLAN FOR INSERT INTO hb_dim_song ...`
报错。根因不是 SQL 写错，而是缺类：

```
org.apache.flink.table.api.ValidationException: Unable to create a sink for writing table
  'default_catalog.default_database.hb_dim_song'.
Caused by: java.lang.NoClassDefFoundError: org/apache/hadoop/io/Writable
Caused by: java.lang.ClassNotFoundException: org.apache.hadoop.io.Writable
```

解包 `flink-sql-connector-hbase-2.2-1.17.1.jar`（13382 个条目）核对：

| 包 | 类数 | 说明 |
|---|---:|---|
| `org/apache/flink/hbase/shaded/org/apache/hadoop/hbase/*` | 6825 | HBase 客户端已 shade 自带 |
| `org/apache/hbase/thirdparty/*` | 5900 | protobuf / netty / guava 等已自带 |
| `org/apache/hadoop/hbase/codec/*` | 21 | **未 shade**，直接引用 Hadoop 的 `Writable` |
| `org/apache/hadoop/io/*` | 0 | Hadoop common 完全没打进来 |

结论：这个 connector 是「自包含 HBase 客户端、但把 Hadoop common 设为 provided」的
uber jar，必须由 Flink 进程（Gateway 编译期 + JM/TM 运行期）提供 Hadoop 依赖。
`SET 'pipeline.jars'` 只作用于提交到集群的 JobGraph，**补不了 Gateway JVM 的编译期缺类**；
JM/TM 未重启时同样缺 Hadoop 类。因此原先「只重启 Gateway、不动 JM/TM」的方案被实测推翻。

修正后的部署顺序：

1. `export HADOOP_CLASSPATH="$(hadoop classpath)"`，并写入 `/etc/profile.d/` 保证重启后仍生效
2. `stop-cluster.sh && start-cluster.sh`，再 `sql-gateway.sh stop && start`
   （必须在同一个 shell 里先 export，让新起的 JVM 继承该环境变量）
3. connector jar 已在 `flink/lib`，重启后所有 JVM classpath 一次到位；
   SQL 里保留的 `SET 'pipeline.jars'` 退化为冗余保险，留着无害
4. 重提 A/B/C/D 四个作业（B 用 `_dim` 版）

**为什么不只把 `hadoop-common.jar` 塞进 lib**：`hadoop classpath` 有几十个 jar，
手动挑容易漏掉 `Configuration` / `UserGroupInformation` 的间接依赖；
`HADOOP_CLASSPATH` 是 Flink 官方的 Hadoop 集成入口，`bin/config.sh` 会把它追加到
classpath（优先级低于 `flink/lib`，冲突风险最小）。

**代价**：四个作业中断需重提；窗口 state 丢失后 C/D 窗口重新计算，但数据不丢
（Kafka 保留 7 天，B/C 用 `group-offsets` 从已提交位点续接；D 用 `earliest-offset`
从头重放，把"CUMULATE 日累计"重建回真值，见 ADR-016）。

### 第二个坑：HBase sink 批量缓冲吞掉 62 行，命中率卡在 98.39%

集群恢复、四作业 RUNNING 后，`dwd_play_end` 的维度命中率只有 **98.39%**（489/497），
而未命中的 song_id 在 Doris 镜像表里**全都存在**。于是做了一次行级对账
（`sql/dim/check_hbase_rows.sql`：HBase 全表 → Doris 临时表，再用 SQL 求差集）：

| 侧 | 行数 | 结论 |
|---|---:|---|
| Doris 镜像 `dim_song` | 1486 | 基准 |
| Doris → Doris 对照（`check_src_rows.sql`） | 1486 | **源端读全了**，问题不在 source |
| HBase 回读 `dim_song` | 1424 | 少 62 行，丢在 sink |

缺失的 62 行分散在 52 个 rowkey 前缀桶（最多每桶 2 行），不是集中在某一 ID 段，
也不是字段解析问题（genre/duration 全有值，只有 6 行 release_date 为空，而命中行里
也有 35 行空发行日）。即**随机丢行**，指向缓冲区刷写时机。

**根因**：装载 sink 用了 `'sink.buffer-flush.max-rows' = '500'`。
bounded 作业在最后一批不足 500 行时，缓冲依赖算子 `close()` 刷写；
作业结束与 `BufferedMutator` 异步 flush 之间存在窗口，尾部数据没有全部落盘。

**修复**：6 张 HBase sink 全部改成 `'sink.buffer-flush.max-rows' = '1'`（逐条 flush）。
维表是一次性装载、总量 2 万余行，**可靠性优先于吞吐**。重装后回读 **1486 行、差集 0**，
新数据的维度命中率 **100.00%**（272/272）。

**顺带踩到的第三个坑**：Doris sink 的 Stream Load label 由
`(labelPrefix, db, table, checkpointId, subtask)` 拼成，bounded 作业没有递增的
checkpointId，同一个对账作业重复提交必撞
`LABEL_ALREADY_EXISTS ... has already been used`。
对账作业因此要给 `'sink.label-prefix'` 换唯一值（脚本里用时间戳），
或者每次对账前换一张目标表。

**这条对论文的价值**：它正好证明「双存储 + 行级对账」不是形式主义——
只统计 `COUNT(*)` 与抽样看歌名都发现不了这类静默丢行，
是 62 行缺口把「批量缓冲不可靠」这个工程细节挖出来的。

---

## 七、验证口径

| 检查 | 期望 | 手段 |
|---|---|---|
| HBase 6 张表存在 | `list` 能看到 | `hbase shell` |
| 每张表行数 | 1486 / 50 / 230 / 600 / 16440 / 3000 | `hbase shell` 的 `count` |
| RowKey 抽样 | `xx_S000001` 形式，中文歌名正常 | `scan 'dim_song', {LIMIT => 3}` |
| DWD 维度列存在 | 4 列 | `DESC dwd_play_end` |
| **维度命中率** | **100%** | 近 10 分钟 `song_name <> ''` 占比 |
| 大屏榜单 | 真实歌名 + 歌手 | `/api/all` |
| 四作业 | A/B/C/D 全 RUNNING、零失败 | Flink REST `/jobs` |
| 对账 | ODS 里 30 秒前去重后的事件 100% 落在 7 张明细 + 异常表 | `check_realtime.py` 的 `event_id` 反连接 |
| 地域占比 | 34 个省级单位，每窗口 `SUM(play_share)` ≈ 100 | `SELECT window_start, SUM(play_share) FROM ads_province_10min GROUP BY 1` |

命中率若明显偏低，先查：① HBase 表是否建了 ② 装载作业是否 FINISHED
③ 装载与查询两侧的 RowKey 表达式是否逐字一致（最容易错）。

---

## 八、答辩要点与代价

**能讲清楚的**：
- 「DIM 层为什么独立存储」：千万级大维表按主键点查，OLAP 表做宽表 JOIN 代价高，
  K-V 存储按 rowkey 点查是 O(1)，且列稀疏、可水平扩展。
- 「RowKey 为什么加散列前缀」：顺序 ID 写热点，md5 前缀打散；单 RS 时保留设计不预分区。
- 「为什么用 LOOKUP JOIN」：维表不变、事实流持续，用处理时间 temporal join 逐条点查，
  只缓存热点；比把维表广播到每个算子省内存。
- 「为什么只有 play_end 宽表化」：维度退化有存储与点查成本，只在最高频查询的事实表上做。
- 「怎么确认 connector 能力」：解包 jar 看 SPI 注册与 `LookupTableSource` 实现类，
  而不是看教程结论（对应第一节的纠错，是个很好的「工程严谨性」例子）。

**必须承认的代价**（别被问倒）：
- 性能上 HBase 点查**并不优于 MySQL 主键查询**，UDF/同步 lookup 吞吐更低；
  收益在架构完整性、选型论证、面试话题，不在 QPS。
- 单 RegionServer、2 万余行维表，HBase 的扩展能力**没有真实发挥作用**，
  这是教学环境与生产规模的差距，论文里要主动写明适用边界。
- 装载时预关联导致歌手信息变更需重灌维表。
- 本轮没开 lookup 缓存，每条事件一次 HBase RPC；规模上来后必须调 PARTIAL 缓存。

---

## 九、相关文件

| 文件 | 用途 |
|---|---|
| `sql/dim/hbase_create_tables.txt` | HBase 物理建表（162 执行） |
| `sql/dim/hbase_dim_load.sql` | Doris 镜像 → HBase 6 张表，一次性装载作业 |
| `sql/realtime/job_b_dwd_dim.sql` | 作业 B 的 DIM 接入版（原版保留） |
| `code/pipeline/dwd/add_dim_columns.py` | Doris 加 4 个维度列（异步 ALTER 串行化） |
| `code/pipeline/dim/check_hbase_dim.py` | 端到端验证（行数 / 命中率 / 作业 / 大屏） |
| `code/pipeline/realtime/check_flink_sql.py` | 静态自检（本轮修复 `ROW<>` 与约束行） |
| `code/pipeline/realtime/flink_gateway.py` | SQL Gateway REST 提交器 |
| `dist/flink-sql-connector-hbase-2.2-1.17.1.jar` | connector（161 放入 flink/lib） |
