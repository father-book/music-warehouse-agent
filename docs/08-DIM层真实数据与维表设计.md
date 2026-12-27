# 08 · DIM 层：真实歌曲与歌手数据

> 目标：把虚构维表（"盛夏之下 / 赵语汐"）换成真实数据，让榜单、明细、答辩材料都经得起看。
> 结果：**50 位真实歌手 / 230 张真实专辑 / 1486 首真实歌曲**，全部可回溯到 MusicBrainz 的 MBID。

---

## 一、为什么换数据

原 `dim_song.csv` 是程序组合生成的（"盛夏" + "之下"），歌名像真的但不是。问题出在两处：

1. **答辩现场**。评委看榜单看到"盛夏之下 — 赵语汐"，会问"这是什么歌"。答"生成的"就掉分；答不出来更糟。
2. **大屏可信度**。热度榜显示 `S000123` 已经够难看了，显示一个不存在的歌名是另一种难看。

用户明确要求：**歌曲和歌手必须真实，歌单可以虚构**（歌单本来就是用户行为，虚构合理）。

---

## 二、数据来源：MusicBrainz

选它的三个理由：

| | MusicBrainz | 其他方案 |
|---|---|---|
| 授权 | CC0 / CC BY-NC-SA，明确允许程序化访问 | 商业 API 需 key 且有调用限制 |
| 中文数据 | 有完整华语歌手条目（繁体为主） | 多数国际库缺失 |
| 可追溯 | 每条记录有 MBID，可上官网核对 | 无法交代出处 |

抓取脚本：`code/pipeline/dim/gen_real_dims.py`

### 抓取策略（性能关键）

**不要用 search API。** `/recording?query=arid:<mbid>` 走全文索引，100 条要 **44 秒**。

**用 browse API 的 release 接口**：`/release?artist=<mbid>&inc=recordings` —— 一次请求同时拿到该歌手全部专辑和每张专辑的曲目，41 张专辑只要 **5 秒**。快了一个数量级。

```
每位歌手 2 次请求：
  artist?query=<名字>          → 拿 MBID（1-5 秒）
  release?artist=<mbid>&inc=recordings → 拿专辑+曲目（约 5 秒）
```

官方限速 1 请求/秒，脚本 sleep 1.1 秒。50 位歌手约 9 分钟。

### 踩到的三个坑

**① 中文名搜不到，英文名能搜到。** 用 `周杰伦` 能命中（返回"周杰倫"），但 `陶喆` 搜不到，改用 `David Tao` 才行。所以配置里存了中英双名，中文失败自动回退英文。

**② 网络抖动被误判成"歌手不存在"。** 早期版本 API 失败返回 `{}`，"没查到"和"没找到"混为一谈，后半批歌手整片显示"未找到"。修复：失败返回 `None`，`find_artist` 遇到 `None` 重试一次，只有服务端明确返回空列表才算不存在。

**③ 匹配分数阈值。** 原设 80 分太严，`陶喆` 的最佳匹配只有 70 多分。降到 70 后命中率显著提升。

---

## 三、数据清洗

MusicBrainz 是社区维护的，有脏数据，必须清洗：

| 问题 | 例子 | 处理 |
|---|---|---|
| 未来发行日期 | 薛之谦《湖泊》标为 2026-02-14 | 晚于当天的日期一律置空 |
| 时长异常 | 99 秒、0 秒 | 超出 45–900 秒区间重置为 200 秒 |
| 现场版/串烧 | 《雙刀 / 雙截棍 / 龍拳》 | 专辑名或曲名含 Live/演唱會/串烧/伴奏 的过滤掉 |
| 精选集合辑 | 《Best of Na-Ying》 | 保留（是真实专辑），同歌手同曲名会被去重逻辑自动跳过 |
| 英文别名混入 | `Bai Si Xian`、`Syrup` | 保留——这是 MusicBrainz 的原始记录，部分华语歌确实有英文名 |

清洗脚本：`code/pipeline/dim/load_dims.py`（顺手把歌单关系也重建了）

**为什么歌单关系必须重建**：旧 `dim_playlist_song` 有 14710 条，引用的 song_id 是 S000001–S005000（旧虚构歌曲）。新数据只有 S000001–S001486，编号重叠但含义完全不同。不改就是全表错配。

重建逻辑：按曲风分组，每个歌单从同曲风的真实歌曲里随机抽 15–40 首。

---

## 四、DIM 层落在哪：Doris 镜像 + 待迁 HBase

按 ADR-007，DIM 层最终应落 **HBase + UDF 点查**。当前状态是分阶段的：

| 阶段 | 状态 |
|---|---|
| 真实数据生成 | ✅ 完成（1486 首） |
| Doris DIM 表（镜像层） | ✅ 完成，6 张表已装载 |
| 大屏关联真实歌名 | ✅ 完成（Doris Join） |
| HBase 部署 | 完成（WWC162 单节点，create/put/scan/drop 全通过） |
| 维表导入 HBase | 文件已就绪，待集群执行（`sql/dim/hbase_dim_load.sql`） |
| UDF 点查 + 作业 B 关联 | 方案变更：connector 原生支持 LOOKUP JOIN，改为纯 SQL，零 Java UDF；SQL 已就绪待执行 |

**为什么先落 Doris 而不是等 HBase**：

1. 数据正确性要先验证——CSV 里的数据对不对、关联有没有孤儿，在 Doris 里一条 SQL 就能查清楚，进了 HBase 反而不好核对
2. 大屏需要立刻能显示歌名，不能等 HBase 建好
3. Doris 版本可以作为 HBase 方案的**对照基准**：同样一份维表，两种存储的关联方式、实现成本、查询延迟可以量化比较，这本身就是论文里"技术选型"一节的素材

建表语句：`sql/dim/doris_dim_tables.sql`（6 张，UNIQUE KEY 模型，维表不按时间分区）

### 大屏如何拿到歌名

`dashboard/app.py` 的榜单查询从单表变成三表关联：

```sql
SELECT d.song_id,
       COALESCE(s.song_name, d.song_id) AS song_name,
       COALESCE(a.artist_name, '')      AS artist_name,
       COUNT(*) AS play_cnt, COUNT(DISTINCT d.device_id) AS uv
FROM dwd_play_end d
LEFT JOIN dim_song   s ON d.song_id = s.song_id
LEFT JOIN dim_artist a ON s.artist_id = a.artist_id
WHERE d.event_ts >= NOW() - INTERVAL 10 MINUTE
GROUP BY d.song_id, s.song_name, a.artist_name
ORDER BY play_cnt DESC LIMIT 20
```

用 `COALESCE` 兜底：万一某首歌在维表里找不到，退回显示 song_id，而不是整行消失。

---

## 五、数据一致性的两个连环坑

换维表暴露了两个必须处理的问题，都值得记住：

### 坑 1：历史埋点的 song_id 指向旧歌曲

埋点里的 `song_id` 是旧维表生成的。编号范围重叠（都是 S000001 起），但含义完全不同——S000001 以前是"盛夏之下"，现在是《愛在西元前》。

**处理**：清空四层重跑。不清的话，历史播放量会被算到新歌头上。

### 坑 2：中间层 topic 里的历史数据被重新消费

清表重跑时，作业 B 的 consumer group 换了新名字，`auto.offset.reset=earliest` 让它从 `ods_music_event` topic 的**最早位置**读起——把 topic 里历次实验留下的 3901 条旧消息全读进来了，而 ODS 表已经被 TRUNCATE。

结果：`ODS 2340` 但 `DWD 6241`，对账差了 -3901。

**修复**：中间层位点策略改为 **`group-offsets` + `auto.offset.reset=latest`**：

- 首次启动（无提交位点）→ 从最新位置开始，不追历史存量
- 之后重启 → 从上次提交的位点继续，既不重复也不丢

这个组合比 `earliest` 更适合"作业常驻 + 偶尔重启"的场景。`earliest` 只在"必须补齐 topic 里已有存量"时才对，而层间 topic 往往堆着历次实验的历史数据，从最早读就是灾难。

---

## 六、渲染层的分布问题

换完真实数据后，热度榜前十清一色是周杰伦。

**根因**：选歌用 Zipf 分布模拟长尾（`zipf_weights(n, 1.15)`），但权重是按**列表顺序**贴的，而 `song_id` 是按歌手顺序连号分配的——周杰伦占 S000001–S000030，整个头部概率全落在第一个歌手身上。

**修复**：`rng.shuffle(self.s_w)` 把权重打散再分配。

修复后榜单：張韶涵《驚天動地》129 次、周杰倫《愛在西元前》123 次、蘇打綠《后悔莫及》53 次、薛之谦、張惠妹、张杰……

---

## 七、当前规模

| 维表 | 行数 | 说明 |
|---|---|---|
| `dim_artist` | 50 | 真实歌手，含 MBID、国别、风格 |
| `dim_album` | 230 | 真实专辑，含发行日期 |
| `dim_song` | 1486 | 真实歌曲，含时长、曲风、发行日期 |
| `dim_playlist` | 600 | 虚构歌单（允许虚构） |
| `dim_playlist_song` | 16440 | 歌单曲目，全部指向真实歌曲 |
| `dim_user` | 3000 | 虚构用户画像 |

歌手国别分布：中国 23 / 中国台湾 17 / 中国香港 7 / 新加坡 2 / 马来西亚 1。
曲风分布：流行 856 / 摇滚 330 / 民谣 240 / R&B 60。

**为什么从 5000 首降到 1486 首**：真实的 1486 首比虚构的 5000 首有用。而且抓取受 MusicBrainz 限速约束，50 位歌手 × 30 首已覆盖主流华语歌手。真要扩，加歌手名单即可，脚本支持 `--append` 增量补跑。

---

## 八、下一步（2026-11-01 更新）

1. **HBase 部署（已完成）**：162 内存已扩容到 6G，单节点安装并验证通过
2. **维表入 HBase（待执行）**：`sql/dim/hbase_dim_load.sql`，Flink SQL 的 `hbase-2.2` sink
3. **写 UDF 点查（方案变更）** → 改为纯 SQL `LOOKUP JOIN`：解包 connector 确认已实现
   `LookupTableSource`，无需 Java UDF（证据与决策见 `docs/09` 第一节、ADR-014）
4. **作业 B 接入（待执行）**：`sql/realtime/job_b_dwd_dim.sql`，`dwd_play_end` 增加
   song_name / artist_name / genre / album_name，待集群执行

做完第 4 步，大屏正常路径下不再需要查询时 join 维表——DWD 层已经把维度退化进去，
这正是分层设计的本意。`dashboard/app.py` 已改成「优先读 DWD 维度列、回退镜像表」，
因此在作业 B 重启前后都能显示真实歌名。
