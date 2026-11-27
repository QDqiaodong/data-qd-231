# WSGI 服务摘流

部署控制器用 `gate = Drain()` 创建进程内入场边界，把 `gate.wrap(app)`
装在工作服务外层。调用 `begin()` 后，新工作收到 HTTP 503；已入场请求
继续执行，许可直到响应迭代耗尽或服务器关闭它才归还。
`wait(timeout)` 区分等待超时和真正排空；先等待再结束工作进程。

自制场景通过真实回环 HTTP 启动一个慢请求，再摘流、检查新旧请求：

## RollingDrain

`RollingDrain(floors, workers)` 在多个异构实例之间按配置顺序选路，同时保住
每类请求的最低在途并发。`workers` 依次提供
`(worker_id, capacity, lanes, app)`；WSGI 入口从 `environ["drain.lane"]`
读取预标记类别，不解析 URL 或请求体。

```python
gate = RollingDrain(
    {"api": 2, "batch": 0},
    [
        ("web-1", 4, {"api", "batch"}, app_one),
        ("web-2", 2, {"api"}, app_two),
    ],
)
server = make_server("127.0.0.1", 8000, gate)

if gate.begin("web-1"):
    gate.wait("web-1", timeout=30)
```

选路会原子预留第一个“放入该请求后，所有类别缺口仍能由剩余空闲兼容槽同时
补齐”的实例；不安全的空位会被跳过。无法安全放行时返回 `503 no safe slot`，
未知类别返回 `400 unknown lane`。响应槽位一直持有到响应耗尽或提前关闭后的
底层清理完成。

## ExportSpool

`ExportSpool(app, directory, byte_budget)` 应包在 `RollingDrain` 外层。
可信服务端用整数 `environ["export.length"]`（1 到 64 MiB，不含布尔值）标记
准确的导出长度；未标记请求原样透传。对于带匹配 `Content-Length` 的 HTTP 200，
中间件在提交响应头前读完整源响应、核对长度并完成源响应清理，然后从
`directory` 中的临时文件分块下发。若无法立即为整个声明长度取得预算，则不等待
慢客户端，也不预读验证，直接把同一源迭代器的响应流式返回。暂存文件和预算在
暂存响应真正耗尽或被提前关闭时归还。

## ReadCache

`ReadCache(app, byte_budget, ttl, clock)` 是公共只读查询的可失效条件缓存，
本身就是 WSGI 应用。可信前端只给可公开、无认证、无个性化的 GET 打上
`environ["readcache.key"]`（1–128 字符非空字符串，已区分语言等变体）；
未打标、键非法、非 GET、带 `HTTP_RANGE` 或 `export.length` 的请求一律原样透传。
所有回源仍走传入的 `app`，缓存不直接挑选工作实例，因此可包在 `RollingDrain`
或 `ExportSpool` 外层。

```python
import time
from read_cache import ReadCache
from export_spool import ExportSpool
from draining import RollingDrain

gate = RollingDrain(
    {"query": 1, "export": 0},
    [("web-1", 4, {"query", "export"}, worker_app)],
)
spool = ExportSpool(gate, spool_directory, byte_budget=64 * 1024 * 1024)
cache = ReadCache(spool, byte_budget=16 * 1024 * 1024, ttl=300, clock=time.monotonic)
# 部署：application = cache
```

源端对成功的 `200` 返回恰好一个强 ETag（形如 `"rev_1"`）、准确的
`Content-Length`（1–65536 字节）和公共响应头，并且不使用 WSGI `write()`。
表示在 `clock() < 确认时刻 + ttl` 期间新鲜，命中时不调用应用；过期后用本地仍持有的
旧表示发条件请求（仅带缓存自己的 ETag，绝不把客户端标签当作本地持有正文的证据），
源端 `304` 可延续新鲜度，新的 `200` 替换表示。**先确定本次可用的表示，再判断
客户端条件：标签相同回无正文的 `304`，否则回原状态、原响应头和完整正文。**

目录更正时，发布方先让源端能返回新表示，再调用运维入口 `cache.purge(key)`。
`purge` 不等任何在途源请求；尚未拍板下游表示的请求即使已经收到失效前发出的
`200/304`，也不能据此确认或填回该键，而是再发一次无条件请求；每次下游请求最多
两次回源，恢复尝试再遇失效则返回本层 `503 cache invalidated`（正文
`cache invalidated`）。受管正文（含移出索引但仍用于兑现条件查询的正文）合计
不超过 `byte_budget`，预算被在途确认占用或正文过大时照常交付但不留共享副本；
预算为 0–16 MiB，同时受管请求至多 64 个，进程内不保留临时文件、外部存储或随
历史键数增长的失效记录。

以下命令运行全部标准库测试（包括回环 HTTP、并发抢占和 WSGI 生命周期用例）：

Python 3.9+，仅标准库。从仓库根目录运行：

```sh
python3 -m venv .venv
.venv/bin/python -m pip install --no-index -r requirements.txt
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

应输出 `initially active=1; new request=503; existing response=200; drained=True`。
单进程、单向摘流；不关闭监听端口，不广播到其他进程，也不强制取消慢请求。
需要遵守 WSGI 的服务器在提前结束响应时调用 `close()`；
排空表示应用工作结束，不代表所有客户端已经消费到字节。
