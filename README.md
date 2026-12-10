# 制品分块仓 · 发行树 / 快照 / 退役 / 压实 · 换库切流演示

构建机并发分块上传制品包时，换库**不停写、不硬切**：传半程的在途单不缺块、两类编号
（上传单号 / 制品号）跨库递增不碰撞。在此基础上，面向部署端「按目录取组件、腾盘」新增
**发行树整批绑定/下架、递增发行序号、快照定格、制品退役、空间压实**，并保证强杀/重启后
只留已确认态、编号续增、作废/退役/下架不复活。

四个可离线启动的独立容器，一键 `docker compose up --build -d` 即可演示与验收。
全部服务仅使用 **Python 标准库**（无 pip 依赖，构建与运行无需外网，基础镜像
`python:3.12-slim` 除外）。

## 快速开始

```bash
docker compose up --build -d
docker logs -f stress          # 观察原压测/切流/对账全过程（约 60s，退出码 0 = PASS）
# 网页控制台：http://localhost:8080
```

两个库的 `/data` 均挂**命名持久卷**（`db-old-data`、`db-new-data`）：
`docker compose down`（不带 `-v`）后再 `up`，或 `docker restart` 各容器、强杀进程后
挂原卷重启，数据与编号均保留。重新演示请 `docker compose down -v`（连卷删除）。

## 架构

```
          ┌──────────────┐  全部写操作经 web 内单把 RLock 串行；DB 侧单连接事务锁
          │     web      │  ① 切流期间：写旧库 + 追加内存操作日志
          │ 网页控制台    │  ② 后台：旧库全量 INSERT OR IGNORE 拷入新库（含新表）
          │ 业务/树/快照  │  ③ 按序回放操作日志（幂等+单调，回放即收敛）
          │ 退役/压实/对账│  ④ 日志追平后锁内先 durable 写 meta 指针再原子翻转主库
          └──────┬───────┘  重启按新库 meta('primary') 恢复主库与全部编号发生器
        ┌───────┴────────┐
   ┌────┴────┐      ┌────┴────┐      ┌──────────┐
   │ db-old  │ ───→ │ db-new  │      │  stress  │
   │ SQLite  │ 切流  │ SQLite  │      │ 并发压测  │
   │ /data卷 │      │ /data卷 │      │ 回执账本  │
   └─────────┘      └─────────┘      └──────────┘
```

- `db/db_server.py`：SQLite + JSON/HTTP 存储服务（`POST /exec` 单事务批量；
  `GET /stats` 报主库目录字节；`POST /compact` 清临时文件 + WAL 截断 + `VACUUM`）。
- `web/app.py`：唯一写入口，承载原分块/切流/对账接口与新增发行树、快照、退役、压实接口
  和控制台页面；重启后从主库恢复 `upload_no / artifact_no / tree_seq / snapshot_no` 发生器。
- `stress/stress.py`：原并发压测端（开单→乱序传块→重传/冲突→作废→定稿→下载→
  跨切流马拉松在途单→回执复核→推账对账），退出码 0 即原链路全部通过。

## 发行树 / 快照 / 退役 / 压实 接口

> 下列路径均为规范路径；服务同时接受一批同义别名（如 `/api/tree/commit`、
> `/api/release/batches`、`/api/snapshots`、`/api/admin/compact` 等），
> 响应中同时返回 `seq/release_seq/tree_seq`、`next_cursor/cursor/next` 等等价字段，
> 便于不同客户端对接。

### 1. 整批发行 / 下架（幂等号 + 递增序号）

`POST /api/tree/batches`（同义：`/api/tree/commit|apply|submit`、
`/api/release/batches`、`/api/batches`、`/api/publish` …；也接受 `PUT` 与
`Idempotency-Key` 请求头）

```json
{
  "idem_key": "client-uuid",
  "bindings": [ {"path": "components/demo/app.bin", "artifact_no": 12} ],
  "unlinks":   ["components/old/lib.bin"],
  "prefixes":  ["old/"]
}
```

- 一批可含任意多个**绑定**（相对路径 → 已定稿且未退役制品号）、**精确下架路径**
  与**目录前缀**（以 `/` 结尾；不带斜杠的前缀按目录段处理）。
- 也兼容 `items/ops/changes` 形态：`{"action":"mount","path":"a","artifact_no":1}`、
  `{"action":"unlink","path":"a"}`、`{"action":"remove_prefix","prefix":"d/"}`，
  以及并行数组 `paths` + `artifact_nos`。
- 每接受一批，发行序号 `seq` 全局 +1 并与批次台账、树变更在**同一个 DB 事务**落库；
  首批返回 `201`，幂等重放返回 `200` 且回原 `seq`（`idempotent:true`）。
- **同号同参**（规范化参数哈希一致）回原序号；**同号异参** `409` 并带原 `seq`。
- 以下情况**整批拒收（400/422）且不分配、不占用序号**（`/api/status.seq` 不变）：
  路径非法（绝对路径、`..`/`.` 段、空段/双斜杠、反斜杠、控制字符、超长）；
  批内路径非法重叠（如 `a` 与 `a/b`、嵌套前缀 `p/` 与 `p/q/`、同路径绑不同制品）；
  制品不存在（未定稿）或已退役。
- **前缀下架按路径段匹配**：清掉 `old/` 下全部旧项（`old/a`、`old/sub/b`），
  不伤兄弟前缀 `older/`、`old2/`（字节区间 `[old/, old0)` 精确界定）；
  下架只是删除当前树映射，**不设黑名单、不挡新挂**，随后即可在该前缀下绑定新路径。

### 2. 分页查树 / 查快照（UTF-8 字节序 + 游标）

- `GET /api/tree?prefix=components/&cursor=<token>&limit=100`
  （同义 `/api/tree/entries|list`、`/api/release/tree`、`/api/paths`）
- `GET /api/snapshots/{no}/tree?prefix=&cursor=&limit=`（同义 `/entries|/list`；
  也可直接 `GET /api/snapshots/{no}?prefix=...`）

按 `path` 的 **UTF-8 字节序（SQLite `COLLATE BINARY`）** 排序；`cursor` 为服务签发的
`b64:<last-path>` 令牌，也兼容直接把上一页最后路径当游标。返回：

```json
{"entries":[{"path":"a/b.bin","artifact_no":12,"size":2097152,"sha256":"…"}],
 "next_cursor":"b64:…","has_more":true,"seq":7,"count":2}
```

每条恰含 `path / artifact_no / size / sha256`（另附 `items/rows/list` 别名）。
`limit` 支持 `page_size/per_page/count` 等别名，上限 1000；另支持 `offset` 分页。
`prefix` 为字面 UTF-8 字节前缀（`prefix=foo` 会命中 `foo2`、`foobar`；
要目录段边界请传 `foo/`）。

### 3. 按路径取件

- 当前树：`GET /api/tree/file?path=components/demo/app.bin`
  （同义 `/api/tree/path?path=`、`/api/files?path=`、`/api/components?path=`，
  以及路径式 `/api/tree/path/<相对路径>`、`/api/paths/<相对路径>`、
  `/api/tree/<相对路径>` 兜底）
- 快照：`GET /api/snapshots/{no}/file?path=<相对路径>`
  （或 `/api/snapshots/{no}/path/<相对路径>`）

返回原字节，响应头带 `X-Artifact-No / X-Artifact-Sha256 / X-Artifact-Size`。
路径不存在 `404`；制品已退役 `404`。

### 4. 快照定格 / 关闭

- `POST /api/snapshots`（可带 `{"note":"…"}`）→ `201`，返回 `snapshot_no/id/snapshot_id`
  与定格的 `seq`；创建时在同一事务把当前树映射（路径/制品号/大小/SHA）复制进
  `snapshot_entries`。
- `GET /api/snapshots` 列表（含每条条目数、字节、开闭状态）；`GET /api/snapshots/{no}` 元数据。
- `POST /api/snapshots/{no}/close`（或 `DELETE /api/snapshots/{no}`，重复关闭幂等）。
- **关闭后对该快照的树分页与按路径取件一律 `409` 拒新读**；关闭前已开始的取件流
  把字节取在内存/连接中，会完整读完（慢客户端实测 2MiB 流在关闭途中读完且 SHA 正确）。
- **未关闭快照定格的旧路径不受后续改树/下架影响，仍可取件**；且被未关快照引用的制品
  不允许退役（见下）。

### 5. 退役

- `POST /api/artifacts/{no}/retire`（或 `DELETE /api/artifacts/{no}`；
  同义 `/api/artifact/{no}/retire`、`POST /api/admin/retire` 带 `artifact_no`）。
- 守卫：制品仍被**当前发行树**引用 → `409 reason=in_current_tree`（带路径）；
  被任一**未关闭快照**引用 → `409 reason=in_open_snapshot`（带快照号/路径）。
- 通过后：`artifacts.retired=1` 且 `data` 置空（保留行作墓碑，制品号连续、可对账），
  记 `retired_at`；重复退役幂等回 `200`。
- 退役后：`GET /api/artifacts/{no}` 按号直读 **404**；把该制品放进新批绑定 →
  整批 `422` 拒收不占号；`/api/artifacts/{no}/info` 仍返回 `retired:true,status:"retired"`。
- 未关快照旧路径在退役被守卫拦截期间始终可读；关闭快照并解除引用后才可退役。

### 6. 压实与空间账

- `POST /api/admin/compact`（同义 `/api/compact`、`/api/repo/compact`、
  `/api/storage/compact`、`/api/maintenance`、`/api/admin/vacuum` 等）。
  压实单事务内：清空退役制品字节、删除**已关快照**条目、把**非在途单**
  （finalized/voided）的分块载荷置空（定稿整包已在 artifacts；重传回执凭保留的
  SHA-256/大小认定同块，回执逐字段不变；`open` 在途单分块字节一律保留），
  随后 DB 服务清理 `*.tmp/*.temp/etilqs_*` 残留、`wal_checkpoint(TRUNCATE)`、
  `VACUUM` 重建、再次截断 WAL，回报目录字节/页数/清理文件。
- `GET /api/storage`（同义 `/api/admin/stats`、`/api/repo/stats`、`/api/disk`）
  返回 `live_artifact_bytes`（未退役制品字节）、`retired_artifact_bytes`、
  `dir_bytes`（主库 `/data` 目录实测字节）、`bound_bytes = ceil(live*1.2 + 2MiB)`
  与 `space_ok`。`GET /api/status` 也内嵌同样的 `storage` 段与顶层 `seq`。
- 验收不变量：**无在途单、无未关快照、无在途取件时，压实后主库目录字节
  ≤ 未退役制品字节 × 1.2 + 2 MiB**（本机实测：未退役 2,166,142 B 时压实后
  主库目录约 2.30 MiB，上限约 4.48 MiB；切流后新库并发场景压实约 3.63 MiB）。

### 7. 控制台页面

`GET /` 为中文控制台，每秒轮询 `/api/status`，展示：当前主库与切流状态/耗时、
四类编号发生器（上传单/制品/发行序号/快照）、**发行序号**、**快照列表**
（定格序号/开闭/条目，可浏览、可关闭、可新建）、**两项字节**（未退役制品字节、
主库目录字节）与压实上限/达标条和「执行压实」按钮、发行树浏览器（来源切换当前树/
快照、前缀、游标翻页、路径取件链接）、整批 JSON 提交与快速绑定/下架/前缀表单、
最近单据与事件日志；切流/对账/旧库容器卡片保持原样。

## 原接口（完全兼容，语义不变）

| 方法/路径 | 语义 |
| --- | --- |
| `POST /api/orders` | 开单 `{idem_key,total_chunks,sha256}` → 递增上传单号；同号同参回原号，异参 409 |
| `POST /api/orders/{no}/chunks` | 0 起乱序传非空块；同块原样重传回原回执，异字节 409 留原块 |
| `POST /api/orders/{no}/void` | 未定稿单作废（幂等）；作废后传块/定稿 409，不复活 |
| `POST /api/orders/{no}/finalize` | 收齐校验整包 SHA-256 定稿 → 递增制品号；重提回原号；缺块 409、SHA 不符 422 |
| `GET /api/artifacts/{no}` | 按制品号下载原字节（退役后 404） |
| `GET /api/orders/{no}` / `GET /api/artifacts/{no}/info` | 单/制品状态（info 含 retired 标记） |
| `POST /api/cutover` | 切流（幂等；重启恢复 done 后再调直接回 done） |
| `GET /api/status` | 主库、切流、四类发生器、序号/快照/两项字节、统计、旧库探测、事件 |
| `POST /api/reconcile` | 回执账本逐笔对账（含新列与墓碑行，编号连续性校验不变） |
| `GET /api/orders/recent` | 最近单据 |
| `GET /healthz` / DB `GET /health` | 存活探针 |

原压测 `stress/stress.py` 在扩展后的服务上实测：约 4k 合法请求与约 1.2k 非法拦截
全部符合预期，对账 392~486 单逐笔一致 `ok=true,mismatches=0`，切流
（拷贝 ~1.2k 行 / 回放 ~70~180 操作 / 毫秒~秒级）期间合法请求零失败，
跨切流单号/制品号严格递增。

## 切流与崩溃恢复为什么安全

- 新表（`tree_batches/tree_entries/snapshots/snapshot_entries/meta`）与
  `artifacts.retired/retired_at` 列全部纳入切流全量拷贝列与幂等回放；
  快照的定格映射用「按日志位置重放 + 拷贝行 `INSERT OR IGNORE` 优先」保证收敛到
  创建时刻的冻结集合；退役标记随拷贝到达新库，切流后退役不复活。
- 每个已接受写操作都是单事务、幂等/单调 SQL；web 全局 RLock 串行化分配与落库，
  拒绝批在分配序号前完成全部校验，故不占号、无空洞。
- 切流翻转前先把 `meta(primary=new)`  durable 写入新库；web 重启时：新库可达即按
  标记选主（旧库已停也能启动），并从主库 `MAX(...)`/`counters` 恢复四个发生器；
  无标记则回旧库（切流前所有写都在旧库）。
- DB 启动时清理明确的临时文件，SQLite WAL 自行恢复已提交事务；强杀（`kill -9`）
  演练中植入 `*.tmp` 与并发写后重启：`PRAGMA integrity_check=ok`，
  批次序号 `1..N` 连续，随后新批续号、快照可读、退役/下架/作废状态不变。
- 压实与所有读写、切流在同一把 web 锁与 DB 进程锁下串行化，并发压测 + 压实 +
  切流叠加零合法失败。

## 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DURATION_SEC` | 60 | 压测总时长（stress 容器） |
| `WORKERS` | 10 | 压测并发协程数 |
| `TRIGGER_CUTOVER` | 1 | 压测端在 40% 时点自动触发切流 |
| `CUTOVER_FRAC` | 0.4 | 触发时点比例 |
| `AUTO_STOP_OLD_DB` | 1 | 切流完成后经 docker.sock 停 db-old；置 0 手动停 |
| `WEB_PORT` | 8080 | 网页控制台宿主机端口 |
| `OLD_DB_URL/NEW_DB_URL` | compose 内服务名 | web 访问两个库的地址 |
| `DB_PATH/DB_PORT/DB_ROLE` | `/data/storage.db` / 5001 / old|new | 库服务配置 |

## 目录

```
docker-compose.yml      # 四容器编排 + db-old/db-new 命名持久卷 + 健康检查
db/db_server.py         # SQLite 存储服务：/exec 事务、/stats、/compact、崩溃清理
db/Dockerfile
web/app.py              # 业务/发行树/快照/退役/压实/切流/对账 + 控制台页面
web/Dockerfile
stress/stress.py        # 并发压测 + 回执账本 + 推账对账（原验收链路）
stress/Dockerfile
```
