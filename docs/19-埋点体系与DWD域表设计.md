# 19 · 埋点体系与 DWD 域表设计

> 目标：把现有 7 类事件扩成一套**企业级音乐 App 埋点体系**，让项目在「数据开发 / AI 数据工程 / 算法」三个叙事下都有素材
> 原则：**每个事件必须至少支撑一个指标或一个特征，否则不加**（死事件是答辩硬伤）
> 上游：`docs/17-项目升级路线图.md` §四；下游：W1 造数改造、W2 指标字典

---

## 一、为什么按「域」组织，而不是按事件名堆表

现有 5 张 DWD 是「一事件一表」（`dwd_collect` / `dwd_share` / `dwd_skip`）。事件从 7 类扩到 25 类后，
如果继续一事件一表，会变成 **25 张窄表**，后果：

- 表数量爆炸，血缘图根本看不清
- 每张表只有一个 `event_name` 的差别，元数据冗余
- 新增一个事件就要建一张表 + 一套 DWS + 一套 ADS，维护成本线性增长

**企业里的通行做法是按业务域分表**（播放域 / 互动域 / 曝光域……），域内用 `event_name` 区分。
这仍然是「解耦」——分离的是**分析主题**，不是事件名。

> 之前那条「不能把所有事件堆在一张 dwd 表」的原则仍然成立：
> 播放和互动不能混表，因为它们的时间语义、指标口径、下游消费者都不同。
> 但「收藏」和「点赞」放一张互动表是合理的，它们口径同构。

---

## 二、现有 vs 新增：先把账对清

核对代码后的事实（2026-11-06）：

- **实时侧** `code/pipeline/ods/gen_music_data.py`：`EVENT_TYPES` 已有 **11 类**
- **离线侧** `code/pipeline/ods/gen_offline_ods.py`：只有 **7 类**（`seg` 分层 + `pick` 随机选）
- 两边都有的 **7 类**，只在实时侧有的 **4 类**，两边都没有的 **15 类**

### 2.1 完整对照

| 事件 | 实时侧 | 离线侧 | 处理 |
|---|---|---|---|
| `play_start` | ✅ | ✅ | 保留 |
| `play_end` | ✅ | ✅ | 保留 |
| `skip` | ✅ | ✅ | 保留 |
| `collect` | ✅ | ✅ | 合并进 `dwd_interaction` |
| `share` | ✅ | ✅ | 合并进 `dwd_interaction` |
| `search` | ✅ | ✅ | 进 `dwd_search` |
| `page_view` | ✅ | ✅ | 进 `dwd_page_view` |
| `vip_subscribe` | ✅ | ❌ | **离线补上**（权重沿用实时） |
| `order_pay` | ✅ | ❌ | **离线补上**（权重沿用实时） |
| `order_refund` | ✅ | ❌ | **离线补上**（权重沿用实时） |
| `play_error` | ✅ | ❌ | **离线补上**，归播放域 |
| `app_launch` | ❌ | ❌ | 新增 |
| `app_exit` | ❌ | ❌ | 新增 |
| `impression` | ❌ | ❌ | 新增（最关键） |
| `click` | ❌ | ❌ | 新增 |
| `pause` | ❌ | ❌ | 新增 |
| `resume` | ❌ | ❌ | 新增 |
| `seek` | ❌ | ❌ | 新增 |
| `like` | ❌ | ❌ | 新增 |
| `comment` | ❌ | ❌ | 新增 |
| `download` | ❌ | ❌ | 新增 |
| `follow_artist` | ❌ | ❌ | 新增 |
| `playlist_add` | ❌ | ❌ | 新增 |
| `search_click` | ❌ | ❌ | 新增 |
| `ad_impression` | ❌ | ❌ | 新增 |
| `ad_click` | ❌ | ❌ | 新增 |
| `vip_expose` | ❌ | ❌ | 新增（可选，做会员漏斗用） |
| `vip_click` | ❌ | ❌ | 新增（可选） |

合计 **26 类**：已有 7（两边都有）+ 4（仅实时）+ 15（全新）。

### 2.2 两个必须复用的，不要新造

原来我写的 `pay_success` 是多余的 —— 实时侧已有 `order_pay`，语义完全一样。
**造两个同义事件是最糟的设计**：报表里会出现「付费用户数」和「支付成功数」两个指标，
数字还不一样，答辩被问一句就崩。

同理：
- 不新造 `vip_purchase`，用已有的 `vip_subscribe`
- 不新造 `play_fail`，用已有的 `play_error`

### 2.3 权重表抽成共享配置（顺带解决分布不一致）

`gen_music_data.py` 里的 `EVENT_TYPES` 权重表是刻意设计的（例如商业化权重压到千分之几，
「付费率」才落在合理区间，不至于出现「付费率 40%」这种一眼假的数字）。

**做法：把这张权重表抽到 `config/event_weights.json`，两侧造数共读同一个文件。**
这样「实时与离线分布一致」就不是靠人工对齐，而是结构上不可能不一致。
《`docs/17` §3.1 那个「两边 Zipf 不同」的问题，用同一个办法解决 —— 参数抽公共配置。》

---

## 三、事件矩阵（26 类，按域分组）

频率是「每会话期望条数」，用于估算总量。50000 会话/天。

> **落地状态（2026-11-07 v9）**：下面矩阵里的 `properties` 字段已由
> `code/pipeline/ods/gen_events.py` 全部生成，键名与本表一致，26 类事件无 `{}`、无恒值。
> 改造前只有播放/曝光/搜索/订单等少数事件带两三个 key，其余为 `{}`，
> 当时 DWD 的私有列多为 NULL；补齐属性后表结构一行未改，私有列全部有值。
> 详细诊断判据见 `sql/offline/13_gen_quality_check.sql`，推导见 `docs/16` §十五。

### 2.1 会话域（2 类，2 条/会话）

| 事件 | 频率 | properties | 支撑的指标 |
|---|---|---|---|
| `app_launch` | 1 | `launch_type`(cold/hot), `source`(icon/push/deeplink), `app_version` | 启动次数、冷热启动比、来源分布 |
| `app_exit` | 1 | `stay_duration`, `exit_type`(back/home/kill) | 会话时长、退出方式分布、崩溃率（kill） |

### 2.2 曝光域（1 类，25 条/会话）

| 事件 | 频率 | properties | 支撑的指标 |
|---|---|---|---|
| `impression` | 25 | `song_id`, `position`(0~24), `scene`(roam/recommend/search/playlist), `is_click`(0/1) | **CTR**、坑位效率、推荐位衰减曲线、**负样本来源** |

> 25 条曝光里 5 条会被点击（CTR = 20%，音乐 App 合理值），这 5 条对应本会话的 5 首 `play_start`。

### 2.3 点击域（1 类，4 条/会话）

| 事件 | 频率 | properties | 支撑的指标 |
|---|---|---|---|
| `click` | 4 | `target_type`(song/playlist/artist/banner), `target_id`, `position`, `page` | CTR 分子、点击分布、页内位置衰减 |

### 2.4 播放域（6 类，12.5 条/会话）

| 事件 | 频率 | properties | 支撑的指标 |
|---|---|---|---|
| `play_start` | 5 | `song_id`, `auto`(0/1), `source`, `quality` | 起播量（完播率分母）、主动播放占比、音质分布 |
| `play_end` | 3.5 | `song_id`, `position`, `duration`, `end_reason`(natural/user_exit/error) | **完播率**、异常中断率 |
| `skip` | 1.5 | `song_id`, `position`, `duration`, `skip_type`(manual/auto) | 跳过率、**用户耐心曲线** |
| `pause` | 1 | `song_id`, `position` | 暂停率 |
| `resume` | 0.9 | `song_id`, `position`, `pause_duration` | 恢复率、暂停时长分布 |
| `seek` | 0.6 | `song_id`, `from`, `to`, `direction` | 拖动率、**内容吸引力**（seek 到末尾 = 想快进听完） |
| `play_error` | 0.01 | `song_id`, `error_type`(timeout/decode/copyright/cdn404) | **播放失败率**（质量监控，实时侧已有） |

> `seek` 这一条在算法叙事里很有用：**拖动到 90% 以上再播完，是比「自然播完」更强的正样本**。

### 2.5 互动域（7 类，3.85 条/会话）

| 事件 | 频率 | properties | 支撑的指标 |
|---|---|---|---|
| `collect` | 0.8 | `song_id`, `action`(add/remove) | 收藏率、**收藏是强正样本** |
| `like` | 1.2 | `song_id`, `action` | 点赞率 |
| `share` | 0.5 | `song_id`, `channel`(wechat/qq/weibo/link) | 分享率、渠道分布 |
| `comment` | 0.2 | `song_id`, `comment_len` | 评论率、评论长度分布 |
| `download` | 0.4 | `song_id`, `quality` | 下载率（**强意图信号**） |
| `follow_artist` | 0.15 | `artist_id`, `action` | 歌手关注转化 |
| `playlist_add` | 0.6 | `song_id`, `playlist_id` | 歌单添加率 |

### 2.6 搜索域（2 类，0.85 条/会话）

| 事件 | 频率 | properties | 支撑的指标 |
|---|---|---|---|
| `search` | 0.5 | `keyword`, `search_type`(hot/suggest/input), `result_cnt` | 搜索量、**零结果率**、热搜词 |
| `search_click` | 0.35 | `keyword`, `result_type`, `result_id`, `position` | **搜索点击率**、搜索结果满意度 |

### 2.7 商业化域（6 类）

**前三个是实时侧已有的，离线补齐即可，权重直接沿用，不要重新设计**：

| 事件 | 权重（沿用实时） | properties | 支撑的指标 |
|---|---|---|---|
| `vip_subscribe` | 0.8% | `sku_id`, `amount`, `pay_channel` | 会员订阅数、ARPU |
| `order_pay` | 1.2% | `order_id`, `sku_id`, `amount`, `pay_channel` | **付费转化率、收入** |
| `order_refund` | 0.06% | `order_id`, `amount`, `reason` | **退款率**（异常监控） |

下面两个是新增的（广告域），可选用：

| 事件 | 频率 | properties | 支撑的指标 |
|---|---|---|---|
| `ad_impression` | 3 | `ad_id`, `ad_type`(banner/splash/feed), `position` | 广告曝光量 |
| `ad_click` | 0.09 | `ad_id`, `ad_type` | **广告 CTR（3%）**、eCPM 估算 |

> **实时侧权重为什么压到千分之几**：这是刻意设计的 —— 权重放大就会出现「付费率 40%」
> 这种一眼假的数字。离线必须沿用同一组权重，否则两条链路的付费率会对不上。
>
> 商业化域是「企业级」最直接的证据 —— 有收入链路，才谈得上 ROI 和增长。

### 2.8 页面域（1 类，3 条/会话）

| 事件 | 频率 | properties | 支撑的指标 |
|---|---|---|---|
| `page_view` | 3 | `page`, `from_page`, `stay_duration` | 页面 PV/UV、**路径转化漏斗**、停留时长 |

### 2.9 总量估算

```
每会话 ≈ 会话2 + 曝光25 + 点击4 + 播放12.5 + 互动3.85 + 搜索0.85 + 商业化5.23 + 页面3
       = 56.43 条
每天   ≈ 50000 × 56.43 = 282 万条
30 天  ≈ 8460 万条（约 8500 万）
```

对比现状（3000 万行）→ **2.8 倍**（8500 / 3000）。ORC 压缩后约 2.1 GB，HDFS 现在的 28.9 GB 够用。
加完内存后重跑约 **30~35 分钟**（现在是 12 分钟）。

> 开发调试时用 `--profile mini`（只生成会话/曝光/点击/播放/互动核心 12 类，约 25 条/会话），
> 全量验证再用 `--profile full`。否则每次改代码都等半小时，迭代不动。

---

## 四、DWD 域表设计（12 张）

现有 5 张 + 新增 7 张，同时把 `dwd_collect` / `dwd_share` 合并进 `dwd_interaction`。

| # | 表名 | 事件 | 状态 | 说明 |
|---|---|---|---|---|
| 1 | `dwd_session` | app_launch, app_exit | **新增** | 会话边界，算出会话时长 |
| 2 | `dwd_impression` | impression | **新增** | CTR 分母、样本负例 |
| 3 | `dwd_click` | click | **新增** | CTR 分子 |
| 4 | `dwd_play_start` | play_start | 已有 | 保留 |
| 5 | `dwd_play_end` | play_end | 已有 | 保留 |
| 6 | `dwd_skip` | skip | 已有 | 保留 |
| 7 | `dwd_play_control` | pause, resume, seek | **新增** | 播放控制，算体验指标 |
| 8 | `dwd_interaction` | collect, like, share, comment, download, follow_artist, playlist_add | **新增（合并）** | 互动域统一表 |
| 9 | `dwd_search` | search, search_click | **新增** | 搜索域 |
| 10 | `dwd_ad` | ad_impression, ad_click | **新增** | 广告域 |
| 11 | `dwd_pay` | `vip_subscribe`, `order_pay`, `order_refund` | **新增** | 商业化域（**勘误**：初稿写成 vip_expose/vip_click/pay_success，与事件矩阵及 `config/event_weights.json` 不符，2026-11-07 按生成器实际事件名落地） |
| 12 | `dwd_page_view` | page_view | **新增** | 页面域 |

### 3.1 为什么合并 collect / share

它们和 `like` / `download` / `playlist_add` 是**同构事件**：都是「用户对某首歌的一次正向动作」，
字段结构一样（`song_id` + `action` + 可选附加属性），口径算法一样（事件数 / 起播数）。
拆开的话，加一个 `like` 就要新建一张表、一套 DWS、一套 ADS —— 这是维护负担，不是解耦。

**保留独立表的理由应该是「口径不同」，不是「事件名不同」**：
- `dwd_play_start` / `dwd_play_end` / `dwd_skip` 保留 → 它们是完播率的分子分母，口径互相关联
- `dwd_impression` / `dwd_click` 独立 → CTR 的一对分子分母，且量级最大（25 vs 4 条/会话）
- 其余互动事件 → 合并

### 3.2 统一 schema 约定

所有 DWD 表的前 8 列固定（便于 union 和血缘分析）：

```
event_id       STRING   事件ID（**不是唯一键**，见下）
dt             STRING   分区（yyyy-MM-dd）
event_time     STRING   毫秒时间戳
user_id        STRING
device_id      STRING
session_id     STRING
event_name     STRING   区分域内事件
song_id        STRING   可空
```

> ⚠️ **`event_id` 不是唯一键，真正的去重键是 `(event_id, event_time)`。**
>
> 2026-11-08 实测：11-07 的 `dwd_play_start` 有 37,598 行，`COUNT(DISTINCT event_id)` 只有 19,613——差的不是重复，是**撞号**。原因是早期 `event_id` 用 `e_{dt_idx}{sess:08d}{type_idx}{_i:04d}` 构造，`sess` 从 0 连续编号，同一天跑第二次会重走会话号。
>
> 加 6 位运行批次码后（26 位，见 `gen_events.py` 的 `RUN_TAG`）撞号归零，但**已经落库的 20 位旧格式数据无法追溯**。所以计数一律用二元组，详见 `24-事件主键与去重键修正.md`。

之后是各域特有列。这样「跨域分析」时可以用 `SELECT ... FROM dwd_impression UNION ALL SELECT ... FROM dwd_click`
而不必对齐一堆字段。

---

## 五、指标矩阵（事件 → 指标 → 用途）

这是证明「事件不是白加」的表，也是 W2 指标字典的输入。

| 指标 | 口径 | 来源 | 叙事 |
|---|---|---|---|
| `dau` | `COUNT(DISTINCT user_id)` where `app_launch` | dwd_session | 数据开发 / 算法 |
| `session_duration_avg` | `AVG(stay_duration)` | dwd_session | 数据开发 |
| `ctr` | `click_cnt / impression_cnt` | dwd_impression + dwd_click | **AI 数据工程 / 算法** |
| `complete_rate` | `natural_play / play_start` | dwd_play_end + dwd_play_start | 全部 |
| `skip_rate` | `skip / play_start` | dwd_skip | 全部 |
| `seek_rate` | `seek / play_start` | dwd_play_control | 算法（内容吸引力） |
| `interact_rate` | `SUM(互动事件) / play_start` | dwd_interaction | 数据开发 |
| `collect_rate` / `like_rate` / `share_rate` | 各事件 / play_start | dwd_interaction | 全部 |
| `search_pv` / `search_zero_rate` | 搜索量 / 零结果占比 | dwd_search | 数据开发 |
| `search_click_rate` | `search_click / search` | dwd_search | 算法 |
| `ad_ctr` | `ad_click / ad_impression` | dwd_ad | 商业化 |
| `pay_conv_rate` | `order_pay / impression`（或按 SKU 曝光） | dwd_pay | 商业化 |
| `arpu` | `SUM(amount) / COUNT(DISTINCT user_id)` | dwd_pay | 商业化 |
| `refund_rate` | `order_refund / order_pay` | dwd_pay | 商业化（异常监控） |
| `pv` / `uv` / `avg_stay` | 页面维度 | dwd_page_view | 数据开发 |

**18 个核心指标 → 对齐 `docs/12` §6 的指标字典规模**，且比原来多了 CTR、ARPU、搜索转化、广告转化四类。

---

## 六、对下游的连带影响

### 5.1 DWS 需要扩（4 → 7 张）

| 表 | 新增内容 |
|---|---|
| `dws_user_daily` | 加 `session_cnt`、`avg_session_duration`、`ctr` |
| `dws_song_play_daily` | 加 `impression_cnt`、`click_cnt`、`interact_cnt` |
| `dws_genre_daily` | 不变 |
| `dws_province_daily` | 不变 |
| `dws_funnel_daily` | **新增**：曝光 → 点击 → 起播 → 完播 → 互动 → 付费 的六层漏斗 |
| `dws_search_daily` | **新增**：搜索词、零结果率、点击率 |
| `dws_revenue_daily` | **新增**：广告 + 会员收入、ARPU |

### 5.2 ADS 需要扩（5 → 7 张）

新增 `ads_funnel`（转化漏斗）、`ads_revenue`（收入报表）。
DataArt 那边可以多做一个「商业化看板」。

### 5.3 实时链路要保持兼容

新事件是**增量**，不修改现有事件名和字段，所以 `job_a` / `job_b` 不用改。
但如果实时大屏也想展示 CTR，需要在 job_b 里加一条 `impression` 分支 —— 这是 W2 之后的事。

---

## 七、实施顺序（W1 内完成）

| 步骤 | 内容 | 估时 |
|---|---|---|
| 1 | `gen_offline_ods.py` 加 25 类事件 + `--profile` 参数 | 半天 |
| 2 | 本地纯 Python 复算验证（复用 `verify_gen_logic.py` 思路）：事件比例、CTR、漏斗各层转化率 | 1 小时 |
| 3 | 用 `--profile mini` 跑 1 天，验证总量和分布 | 30 分钟 |
| 4 | 12 张 DWD 的建表 + 写入 SQL | 半天 |
| 5 | `--profile full` 跑 30 天，全链路验证 | 40 分钟 |
| 6 | 7 张 DWS + 7 张 ADS | 1 天（W2） |

**第 2 步不能省**：今天已经证明过 10 次「不报错但结果错」，加事件后比例错了（比如 CTR 变成 2%）
肉眼看不出来，但会毁掉后面所有样本。

---

## 八、验收判据

| 项 | 期望 |
|---|---|
| 事件总量 | 8460 万 ± 5% |
| 每会话事件数 | 56.4 ± 2 |
| CTR | 0.20 ± 0.01 |
| 完播率 | 0.5136（与现有值一致，因为播放域逻辑没变） |
| 付费转化 | 0.01（2% 曝光 × 6% 点击 × 8% 支付） |
| 广告 CTR | 0.03 ± 0.005 |
| 各事件占比 | 与 §二 的频率表逐项吻合（误差 < 5%） |
| DWD 表数 | 12 张，行数与事件频率成正比 |

---

## 九、一个必须提前想清楚的取舍

事件从 7 类扩到 25 类，**项目复杂度上升 2.8 倍**，而时间是固定的（W1 一周）。

三个控制手段：

1. **`--profile mini` 用于日常迭代**，只有全量验证才跑 full
2. **DWS/ADS 分两周做**：W1 只做 DWD，W2 做 DWS + ADS + 指标字典
3. **不做的事件坚决不做**：`comment` 的 `comment_len`、`ad` 的 `bid` 这类字段先留空，
   等真要用再填 —— 避免为了「看起来完整」造一堆用不上的字段

**如果时间不够，砍掉商业化域（5 类事件）和搜索域（2 类），保留另外 18 类。**
理由是：CTR + 完播 + 互动 + 会话已经能支撑三个叙事；商业化是加分项，不是必需。

---

## 十、实时 vs 离线：不是按事件分，是按指标分

### 9.1 先纠正框架

**同一份 Kafka 数据，两路消费。** 所以「这个事件做实时的还是离线的」这个问法本身不成立 ——
两条链路都拿得到全部事件。真正要决定的是：**哪些指标值得实时算**。

一个事件可以只做离线（实时算了没人看），也可以实时+离线双算（实时看趋势，离线出准确值）。

### 9.2 容量不是约束（先算清楚）

```
每会话 56.43 条 → 日均 282 万条
平均 QPS 32.7   峰值(5×) 163 条/s
实时链路容量 268 条/s → 余量 1.6 倍
```

| 事件 | QPS | 占比 |
|---|---|---|
| impression | 14.47 | 44.3% |
| play_start | 2.89 | 8.9% |
| click | 2.31 | 7.1% |
| play_end | 2.03 | 6.2% |
| ad_impression | 1.74 | 5.3% |
| page_view | 1.74 | 5.3% |
| 其余 19 类合计 | 7.5 | 23% |

**结论：全部事件都进实时链路也装得下。** 所以选择依据不是量，是价值与复杂度。

### 9.3 四条判据

1. **有没有「现在就要知道」的动作？**
   收入异常要立刻停投 → 实时；「用户喜欢什么曲风」→ 离线。
2. **是否需要跨天/全量历史状态？**
   留存、LTV 需要 → 只能离线。单窗口内可算的 UV → 实时。
3. **是否需要多流 join？**
   曝光→点击的转化延迟要 join，有状态、成本高 → 离线。
4. **迟到数据是否影响正确性？**
   计费、结算类必须离线修正 → 离线。

### 9.4 三级分类

#### A. 实时必做（有秒级决策场景）

| 指标 | 来源事件 | 为什么必须实时 |
|---|---|---|
| 实时收入 / 支付异常 | `order_pay`, `order_refund` | 金额突降、退款潮要分钟级发现，慢了就是钱 |
| 实时广告 CTR / 消耗速率 | `ad_impression`, `ad_click` | 超投浪费预算、欠投影响收入，都要实时调 |
| 实时在线用户 | `app_launch` | 大屏核心，也用于容量与告警 |
| 实时完播率 / 跳过率 | `play_start/end`, `skip` | 已有 |
| **实时 CTR** | `impression`, `click` | 推荐位效果出问题要立刻知道（**新增亮点**） |
| 实时热搜词 | `search` | 大屏滚动展示，运营会看 |

#### B. 实时 + 离线双算（实时看趋势，离线出准确值）

| 指标 | 实时口径 | 离线口径 | 差异来源 |
|---|---|---|---|
| `ctr` | 窗口内 `click/impression` | T+1 全量精确 | 迟到数据 |
| `dau` | 按 session 去重（近似） | `COUNT(DISTINCT user_id)` | 跨天重复、多设备 |
| 播放时长 P99 | 分钟窗内估算 | 全量精确分位 | 采样与窗口截断 |
| 会话时长 | 需配对 launch/exit | 直接 join 两表 | 未正常退出的会话 |

#### C. 只做离线（实时无决策价值或复杂度不划算）

| 事件 | 为什么不做实时 |
|---|---|
| `pause` / `resume` / `seek` | 体验指标是**事后分析**，没人会盯着实时拖动率做决策 |
| `comment` / `download` / `follow_artist` / `playlist_add` | 量小（0.15~0.6 条/会话），且没有实时动作依赖 |
| `vip_expose` / `vip_click` | 会员转化周期是天级的，实时看单点曝光没有意义 |
| `app_exit` | 要与 `launch` 配对算时长，流处理要维护 session 状态，收益不匹配成本 |
| `page_view` | 实时 PV 价值低；**路径漏斗必须离线**（要按 session 排序还原） |
| 留存 / 漏斗 / ARPU / LTV | 指标性质决定，必须全量历史 + 跨天状态 |

### 9.5 一个具体的坑：实时 CTR 不要做曝光-点击 join

**正确做法**（无状态，两条独立流各自聚合后相除）：

```
impression 流 → 1min 窗 COUNT → 分子分母分别存 Doris
click      流 → 1min 窗 COUNT
CTR = click_cnt / impression_cnt
```

**错误做法**：按 `(session_id, song_id)` 把 impression 和 click join 起来 ——
要维护 25 条曝光的 state 等点击到来，还要设超时清理，state 会膨胀，
而且迟到一秒的点击就被判成「未点击」。

**如果确实要「曝光到点击的延迟」**，那属于离线分析范畴，用 Hive 按 session 排序算，
实时不做。

### 9.6 落地分工

| 层 | 实时链路 | 离线链路 |
|---|---|---|
| DWD | 现有 10 张 + 新增 4 张（impression+click 合并、ad、pay、search） | **12 张全量** |
| DWS | 现有 3 张 + 新增 2 张（实时 CTR、实时收入） | **7 张全量** |
| ADS | 现有 6 张 + 新增 1 张（实时商业看板） | **7 张全量** |

**工作量**：实时扩展 1~2 天，离线 2~3 天。

### 9.7 这么做在答辩上的价值

大多数人的实时数仓只有 UV / PV / GMV 三个指标。加上**实时 CTR** 和**实时收入**之后，
可以讲的话变成：

> 「实时链路服务的是**决策**，不是看板。收入异常要分钟级停投，广告 CTR 掉了要立刻换素材，
> 推荐位点击率暴跌要马上回滚模型。这些都不能等 T+1。
> 而留存、漏斗、ARPU 这些指标再实时也没有动作可做，所以留在离线。」

这段话把「为什么这么分工」讲清楚了，比罗列技术栈有说服力。

---

## 十一、两侧具体要新增哪些表（清单）

### 11.1 实时侧（Doris `music_dw`）

**现状**（核对 `sql/realtime/*.sql`）：

| 层 | 数量 | 表 |
|---|---|---|
| ODS | 1 | `ods_music_event` |
| DWD | 9 | `dwd_play_start` `dwd_play_end` `dwd_skip` `dwd_search` `dwd_collect` `dwd_share` `dwd_page_view` `dwd_order` `dwd_play_error` |
| DWS | 3 | `dws_overview` `dws_song_play_*` `dws_province_play_*` |
| ADS | 6 | `ads_realtime_overview` `ads_song_rank` `ads_province` 等 |
| 异常 | 1 | `err_music_event`（脏数据分流） |

**新增 6 张（+1 可选）**：

| # | 表 | 层 | 来源事件 | 为什么加 |
|---|---|---|---|---|
| 1 | `dwd_impression` | DWD | `impression` | 实时 CTR 的分母，**最关键的一张** |
| 2 | `dwd_click` | DWD | `click` | 实时 CTR 的分子 |
| 3 | `dwd_ad` | DWD | `ad_impression`, `ad_click` | 实时广告 CTR / 消耗速率 |
| 4 | `dws_ctr_1m` | DWS | 上面两表 | 1 分钟窗口 CTR，喂大屏 |
| 5 | `dws_revenue_1m` | DWS | `dwd_order`（已有） | 1 分钟窗口收入，支付异常告警 |
| 6 | `ads_realtime_commerce` | ADS | 4+5 | 实时商业看板（收入 + 广告 CTR） |
| 7 | `dwd_session`（可选） | DWD | `app_launch`, `app_exit` | 实时在线用户；不做也能用 `dwd_play_start` 近似 |

**实时侧不需要新增的**：
- `dwd_pay` —— 已有 `dwd_order` 覆盖 `order_pay` / `order_refund` / `vip_subscribe`
- `dwd_interaction` —— 已有 `dwd_collect` / `dwd_share`，实时侧不必重构
- `dwd_play_control` —— `pause/resume/seek` 已判定只做离线

**总量**：20 → **26 张**（不含可选项则 25）。

### 11.2 离线侧（Hive `music_dw`）

**现状 19 张**：ODS 2 + DWD 5 + DIM 3 + DWS 4 + ADS 5

**新增 15 张、删除 2 张 → 净 32 张**：

| 层 | 动作 | 表 |
|---|---|---|
| ODS | **+1** | `ods_music_event_landing`（Flume 落的 text.gz 外部表，去重转 ORC 的源） |
| DWD | **+9** | `dwd_session` `dwd_impression` `dwd_click` `dwd_play_control` `dwd_interaction` `dwd_search` `dwd_ad` `dwd_pay` `dwd_page_view` |
| DWD | **−2** | 删 `dwd_collect`、`dwd_share`（合并进 `dwd_interaction`） |
| DWD | 保留 3 | `dwd_play_start` `dwd_play_end` `dwd_skip` |
| DIM | 不变 3 | `dim_user` `dim_song` `dim_date`（只统数据源，不新增表） |
| DWS | **+3** | `dws_funnel_daily` `dws_search_daily` `dws_revenue_daily` |
| DWS | 保留 4 | `dws_song_play_daily` `dws_user_daily` `dws_genre_daily` `dws_province_daily` |
| ADS | **+2** | `ads_funnel` `ads_revenue` |
| ADS | 保留 5 | `ads_daily_overview` `ads_song_ranking` `ads_genre_dist` `ads_province_dist` `ads_user_retention` |

**核对**：ODS 2+1=3 / DWD 12 / DIM 3 / DWS 7 / ADS 7 = **32 张**。

> **落地状态注记（2026-11-07，W1 结束时）**
>
> - 上表是**目标态**；**DWD 12 张 + DWS/ADS 扩表 5 张均已于 2026-11-07 落地**：
>   DWD 见 `sql/offline/11_dwd_domain_tables.sql`（由 `code/pipeline/dwd/gen_dwd_domain_sql.py` 生成），
>   `dwd_collect` / `dwd_share` 已合并删除；扩表见 `sql/offline/12_dws_ads_ext.sql`
>   （`dws_funnel_daily` / `dws_search_daily` / `dws_revenue_daily` / `ads_funnel` / `ads_revenue`）。
>   当前 Hive 实际 **31 张**（ODS 2 + DWD 12 + DIM 3 + DWS 7 + ADS 7），
>   距目标 32 张只差 `ods_music_event_landing` 外部表（见下条，有意不建）。
>   Doris 侧同步扩到 7 张 ADS，另加 `meta_metric`（55 条口径）。
> - **26 类事件已全部进入 ODS 且全部落到 DWD**：11-04 分区实测
>   `count(distinct event_name) = 26`；12 张 DWD 表行数合计 **30,997,836**，
>   与 ODS 总行数**逐行相等** —— 零丢失、零重复。事件矩阵（§三）不是纸面设计。
> - 上表 ODS `+1` 的 `ods_music_event_landing` 外部表**实际未建**：W1 里 Flume 落的是
>   `/landing/music_event/dt=yyyymmdd/*.gz`，`spark_landing_to_ods.py` 直接按路径读
>   text.gz、按 `event_id` 去重后写 ODS ORC，没有经过 Hive 外部表中转。
>   这样少一层元数据、也不必处理外部表分区刷新；若后续要在 Hive 里直接查原始报文，
>   再补建该外部表即可，**不影响链路口径**。
> - **生成器已在 v9 补齐全部 26 类事件的私有属性**（`gen_events.py` 的
>   `jobj()` / `hidx()`，见 `docs/16` §十五）：11-04 分区诊断实测
>   26 类 `properties` 的 `empty_cnt` 全部为 0，`keyword` 10 词、
>   `result_cnt` 含零结果、`amount` 按 SKU 单价、`bid_price` 四档，
>   不再有 `{}` 与恒值。v9 之前确实有多数事件只写 `{}` 或少数 key，
>   那时私有列多为 NULL；**补齐属性时表结构一行未改**，
>   11 号脚本按设计口径 `get_json_object` 提取的私有列现在都有值，
>   同时保留 `properties_raw` JSON 原文（保真不丢）。
>   这段「表结构按设计、数据按现实」的演进，答辩要主动讲清楚。
> - 12 张表中 `dwd_play_start` / `dwd_play_end` 仍由 03/04 号脚本写入（含 `play_progress`、
>   `end_reason` 派生列，下游指标依赖），其余 10 张由 11 号脚本写入。
>   07 号脚本（旧 dwd_skip/collect/share）自此**不再进调度**，保留为历史记录。

### 11.3 两侧的差异（为什么不是一一对应）

| 项 | 实时 | 离线 | 原因 |
|---|---|---|---|
| DWD 表数 | 13（含新增 3） | 12 | 实时不重构 collect/share，离线合并成 interaction |
| 商业化表 | `dwd_order`（1 张） | `dwd_pay`（1 张） | 名字不同，语义相同 |
| 播放控制 | 无 | `dwd_play_control` | `pause/resume/seek` 只做离线 |
| 会话表 | 可选 | 必需 | 离线要算会话时长；实时只用 `app_launch` 算在线数 |
| 异常表 | `err_music_event` | 无（用 DQC 规则替代） | 实时需要即时分流，离线跑完再校验 |

> **表名可以重名但不会冲突**：实时在 Doris、离线在 Hive，是两个引擎。
> 但为了讲清楚，建议文档里始终带引擎前缀：「Doris 的 `dwd_impression`」/「Hive 的 `dwd_impression`」。
