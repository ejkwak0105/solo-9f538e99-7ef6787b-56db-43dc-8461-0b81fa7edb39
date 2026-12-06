# 地图瓦片缓存预热面板

旧 Redis 节点换机后，值班员用**旧库快照**为新库补热。Flask 网页内置快照（瓦片编号 / 源站路径 / 原到期时刻），预热期间仍可在网页查缓存、写入新版路径、让某块瓦片失效。

一套代码可起多个面板共用同一个 Redis：每个面板用不同的 `TILE_KEY_PREFIX` 区分瓦片缓存键，标记 / 记录 / 锁按前缀作用域隔离。

## 启动（两个面板 + 共用 Redis）

```bash
docker compose up --build -d
# 面板 A（TILE_KEY_PREFIX=tile:a:）: http://127.0.0.1:8080
# 面板 B（TILE_KEY_PREFIX=tile:b:）: http://127.0.0.1:8081
# Redis 仅在 127.0.0.1:6379 暴露给宿主机，容器内通过 redis://redis:6379/0 互联
```

* `panel-a` / `panel-b`：同一镜像、同一份内置 `app/data/snapshot.json`，仅 `TILE_KEY_PREFIX` 与 `PANEL_NAME` 不同；各跑一个 gunicorn（单 worker + 8 线程，预热在后台线程）
* `redis`：`redis:7.2-alpine`，开启 AOF 并挂命名卷 `tile-prewarm-redis-data`（`/data`）。重建 / 重启 / 升级面板不会清空数据；**前缀隔离升级时原 Redis 数据（含旧版全局键）全部保留**

停止：`docker compose down`（保留 Redis 卷）；连同数据清空：`docker compose down -v`。

### 键隔离约定（沿用现有瓦片缓存键）

| 数据 | 键形态 | 隔离方式 |
| --- | --- | --- |
| 瓦片缓存值（业务读路径用） | `{TILE_KEY_PREFIX}{tile_id}`，如 `tile:a:10/1023/512` | 沿用既有方案，不改键名 |
| 瓦片元数据 / `touched` 标记 | `tile-meta:{scope}:{tile_id}` | `scope` 由 `TILE_KEY_PREFIX` 派生（可读 slug + 前缀哈希） |
| 预热任务 / 逐项结果 | `prewarm:run:{scope}:<run_id>`、`...:items` | 每前缀独立 |
| 预热记录索引 | `prewarm:runs:{scope}` | 每前缀独立 |
| 单飞任务锁 | `prewarm:lock:{scope}` | 不同前缀可**同时预热**；相同前缀仍共用一把锁（含心跳 / 接管） |

因此：A 面板对 `10/1/1` 写入或失效，只动 `tile:a:10/1/1` 与 A 作用域元数据；B 面板的同编号瓦片（`tile:b:10/1/1`）状态与预热判定不受影响。新任务只出现在同前缀面板的 `/runs` 与 `/runs/<id>`；跨前缀打开他面板新任务链接返回 404。

### 升级兼容：前缀未知的旧标记与旧记录

升级前的版本没有作用域概念，元数据与任务都写在全局键上：

* 旧更新 / 失效标记位于 `tile-meta:<tile_id>`（hash 内 `touched=1`），**不记录所属前缀**。升级后预热仍把它作为安全拦截：同编号瓦片即使在新前缀键下未命中，也不会回写快照旧路径；逐项结果状态仍为“快照后已更新/失效，跳过”，说明文字注明**旧库标记未标明前缀（前缀未知）**，任务详情行与面板明细行带“旧标记 · 前缀未知”徽标。
* 旧预热记录位于 `prewarm:run:<run_id>` 与索引 `prewarm:runs`。升级后**原链接 `/runs/<run_id>` 仍可打开**，页面标注“前缀未知 · 升级前旧记录”；`/runs` 列表也会把旧记录列在各面板下并带“前缀未知”徽标。
* 新代码只读取这些旧键，从不改写或删除它们；新的写入 / 失效 / 预热一律落在作用域键下，不会制造新的“无前缀”标记。

可在启动后手工播种一份旧库数据验证（示例）：

```bash
docker compose exec redis redis-cli HSET tile-meta:11/2047/1024 touched 1 last_action invalidate last_action_at $(date +%s)
docker compose exec redis redis-cli LPUSH prewarm:runs legacy-demo-run
docker compose exec redis redis-cli HSET prewarm:run:legacy-demo-run run_id legacy-demo-run status completed total 1 processed 1 recovered 1 started_at $(date +%s) finished_at $(date +%s)
# 然后在任一面板对 11/2047/1024 点预热：该瓦片以“前缀未知”原因跳过；
# 浏览器打开 http://127.0.0.1:8080/runs/legacy-demo-run 可见旧记录与徽标。
```

## 单面板启动（旧用法）

```bash
docker compose up --build -d panel-a redis
# 网页 http://127.0.0.1:8080（TILE_KEY_PREFIX 默认 tile:，作用域由 tile: 派生）
```

也可以直接 `docker compose up --build -d` 起全部三个服务。

## 规则（与服务实现一致）

| 场景 | 预热动作 |
| --- | --- |
| 新库无该键，且原到期时刻未到 | 写入源站路径，`EXPIREAT` 到**原到期时刻**（不按预热时间重算） |
| 新库已有该键 | 跳过，显示“已存在”；若当前路径与快照不同会标出 |
| 原到期时刻已过 | 跳过，不补写 |
| 快照后网页写入/失效过 | **永不回写旧路径**，即使之后未命中 |

“快照后操作过”用 Redis 元数据里的 `touched` 标记实现，由页面写入/失效的 Lua 脚本原子设置；预热脚本先看标记再看键值，所以并发写入不会被旧值覆盖，键过期或被淘汰后也不会“复活”旧路径。

## 页面

* `/` 瓦片面板：状态、当前值、剩余 TTL、最近操作；每行可“写入新版路径 / 失效”
* `/runs` 预热记录、`/runs/<id>` 逐项结果（已恢复 / 已存在 / 已过期 / 快照后操作 / 写入失败）与跳过原因
* 预热在后台线程执行，逐项**即时落盘**到 Redis；中断/回包丢失后，记录页仍能看到已处理的项，直接再点一次“开始预热（或重试）”即可
* `/healthz`、`/tiles/<id>/status` 供健康检查与轮询

单飞（single-flight）：Redis 锁 + 心跳防重入，锁超时后可由新任务接管，旧任务发现锁被接管会立即停写。

## 测试

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
REDIS_SERVER_BIN=$(command -v redis-server) pytest -q
```

测试会拉起真实 Redis 实例（非 mock），覆盖恢复/跳过规则、TTL 栈锚定原到期时刻、失效后重试、部分中断后重试、并发写不覆盖、单飞锁，以及 `tests/test_isolation.py` 的双前缀同编号隔离、跨前缀记录不可查、不同前缀并行预热 / 同前缀共用锁、旧前缀未知标记拦截与旧记录原链接打开。

## 配置项（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | 共用 Redis 地址 |
| `SNAPSHOT_PATH` | 内置 `app/data/snapshot.json` | 换成真快照时挂载文件 |
| `TILE_KEY_PREFIX` | `tile:` | 瓦片缓存键前缀，与业务读缓存键保持一致；**同时派生元数据 / 记录 / 锁的隔离作用域**，两套面板必须不同 |
| `PANEL_NAME` | `地图瓦片缓存预热` | 页头显示的面板名称，双面板部署时用于区分 A/B |
| `DEFAULT_WRITE_TTL_SECONDS` | `3600` | 页面写入默认 TTL |
| `SECRET_KEY` | `change-me`（compose 内） | Flash 会话签名，生产必改 |

快照格式见 `app/data/snapshot.json`：`snapshot_id`、`snapshot_at`（带时区）、`tiles[]`（`tile_id` / `source_path` / `original_expiry`）。启动时严格校验，坏快照直接拒绝启动。
