# 门店公告屏 · 源站缓存代理

单进程 aiohttp HTTP 缓存代理，位于门店公告屏与总部源站之间。总部响应慢或暂时不可用时，公告屏可以先展示旧公告，后台继续回源核验。

## 启动

```bash
docker compose up --build
```

打开 http://localhost:8000 。

- `proxy`：缓存代理，监听 8000，缓存写入持久卷 `announcement-cache`
- `origin`：本地模拟源站，监听 8001（仅容器网络内暴露）

不使用 Docker 时：

```bash
pip install -r requirements.txt
python -m app.origin &            # 终端 1
ORIGIN_URL=http://127.0.0.1:8001 python -m app.main   # 终端 2
```

不使用 Docker 时，`CACHE_DIR` 默认也是 `/var/lib/announcement-cache`；本地调试可显式指定可写目录：

```bash
ORIGIN_URL=http://127.0.0.1:8001 CACHE_DIR=./.announcement-cache python -m app.main
```

## 缓存规则

所有时间都从「源站上一次确认」起算。

| 距上次确认 | 试读行为 | 核验行为 |
| --- | --- | --- |
| < 5 秒 | 直接返回缓存，不访问源站 | 仍然等待源站答复 |
| 5–30 秒 | 立即返回旧公告，标记「已过期」，后台回源 | 等待源站答复 |
| ≥ 30 秒，或从未缓存 | 等待源站回源 | 等待源站答复 |

- 「试读」和「核验」共用同一次在途回源：并发时只会发出一个源站请求。
- 有缓存副本时回源携带 `If-None-Match`；收到 `304` 时沿用正文、只重置计时。
- 回源失败时缓存期限保持不变（`checked_at` 不动）。此时：
  - 在 5–30 秒窗口内的试读仍返回旧公告；
  - 等待回源的操作（核验、无可用副本的试读、超过 30 秒的试读）返回错误。
- 收到 `200` 或 `304` 后，正文、ETag 和本次确认时间作为**一份完整记录**写入磁盘；只有写盘成功后代理才换用这份记录并报告成功。写盘期间，处于 5–30 秒窗口的试读仍立即返回旧公告。
- 写盘失败时，等待这次回源的操作报错（`cache_write_failed`），上一份公告和期限保持不变。

## 重启与持久化

缓存记录存放在 `CACHE_DIR`（Compose 中为持久卷 `announcement-cache`，默认 `/var/lib/announcement-cache`），容器重启或重新创建后仍然保留。

- 确认时间使用墙上时钟，因此**停机时间也计入** 5 秒 / 30 秒窗口。
- 重启后按上次保存的确认时间重新判断窗口：
  - 未满 5 秒：仍可直接试读；
  - 5–30 秒：仍可先展示旧公告，后台回源；
  - 满 30 秒：副本不再直接展示，但仍是完整记录，继续用于 `If-None-Match` 核验；
  - 试读需要等待源站答复，核验始终等待源站。
- 写盘采用「临时文件 + fsync + 原子替换」，并在两个槽位间交替写入。写盘中途退出时，上一个槽位的完整记录不受影响；重启只接回最近一份完整记录。记录缺失、截断或校验失败时按无缓存处理。

```bash
docker compose down       # 保留卷，重启后继续用旧记录
docker compose down -v    # 同时删除卷，下次启动按无缓存处理
```

阈值可通过环境变量调整：`SOFT_TTL_SECONDS`、`HARD_TTL_SECONDS`、`UPSTREAM_TIMEOUT_SECONDS`、`CACHE_DIR`。

## 网页功能

- **试读**：按上表返回公告，并显示结果来源、缓存年龄与 ETag。
- **核验更新**：强制等待源站答复，显示「已更新公告」或「源站未变化 · 重新计时」。
- **源站控制**：修改公告内容、拖动滑块模拟慢应答（0–10 秒）、勾选模拟 503 故障。
- **缓存状态面板**：每秒刷新缓存年龄、所处窗口、是否有在途回源、回源次数与 304 次数、持久化副本状态。

这些控制通过代理转发到源站的管理接口（`/admin/*`），所以只需访问 8000 端口。

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/announcement` | 试读，返回 JSON（含 `result`、`stale`、`age_seconds`、`etag`、`checked_at`） |
| GET | `/verify` | 核验，始终等待源站 |
| GET | `/api/state` | 缓存状态 + 源站状态 |
| POST | `/api/origin/announcement` | `{"announcement": "..."}` |
| POST | `/api/origin/delay` | `{"delay": 2.5}` |
| POST | `/api/origin/fail` | `{"fail": true}` |

源站不可用且无法满足请求时返回 `502`，正文为 `{"error": "origin_unavailable", ...}`。
源站已应答但缓存写盘失败时同样返回 `502`，`error` 为 `cache_write_failed`，上一份公告继续有效。

## 测试

```bash
pip install -r requirements.txt -r requirements-dev.txt
python -m pytest -q
```

测试直接用 aiohttp 的 AppRunner 启动源站与代理，覆盖 5 秒/30 秒边界、后台刷新、在途请求合并、304 复用正文、回源失败保留期限，以及重启恢复、停机计时、写盘失败与写盘中途退出的持久化场景。
