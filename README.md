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

### 驻留游标交接

长时导入的多步任务可以把断点游标留在某个工作实例里。构造时用
`RollingDrain(floors, workers, residents=..., residency=...)` 声明固定键及其
初始归属，并用每实例的 `(limit, snapshot, restore, discard)` 回调读写游标：

```python
def cursor_callbacks(store):
    return (
        lambda key: store[key],                # snapshot -> bytes (<= 64 KiB)
        lambda key, data: store.__setitem__(key, data),  # restore
        lambda key: store.pop(key, None),      # discard (missing is fine)
    )

gate = RollingDrain(
    {"import": 1},
    [("web-1", 2, {"import"}, app_one), ("web-2", 2, {"import"}, app_two)],
    residents=[("job-42", "import", "web-1")],
    residency={
        "web-1": (1,) + cursor_callbacks(store_one),
        "web-2": (1,) + cursor_callbacks(store_two),
    },
)

# 部署：只有可信服务端给续跑请求写上 environ["drain.resident"] = "job-42"；
# 未标记请求照常按类别选路与保底。
if gate.begin("web-1"):
    # begin 同时保证游标都有安置方案，否则拒绝且不改变路由。
    while not all(gate.handoff(key) for key in ("job-42",)):
        ...  # 取快照/写入/清除失败或目标正在退场：保留原游标，稍后重试
    if gate.wait("web-1", timeout=30):   # 已退场、响应清理完、游标与副本
        stop_instance("web-1")            # 真正删除后，才可停实例
```

标记请求只会在该键当前持有者上占用普通请求槽，同键至多一个在途请求；键未知、
非法或类别不符返回 `400 unknown resident`，持有者退场、同键忙、交接未完成或
无安全槽返回 `503 resident unavailable`，这两类拒绝都不调用应用、不重放已放行
的请求。驻留名额与请求槽相互独立，且不占类别保底。`handoff(key)` 返回真表示
旧副本已清除、新持有者已完整安装；返回假时不会留下半成品，由部署方重试。
`wait(worker_id, 0)` 只有在上述清理全部完成后才为真。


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

## ProbeBatch

`ProbeBatch(app, max_parallel, reorder_bytes)` 对任意普通 WSGI 应用（可直接传
`RollingDrain`）执行一份带依赖的只读探测清单，只使用 Python 3.9+ 标准库的
进程内线程，不引入进程、外部服务或落盘。

```python
from probe_batch import ProbeBatch

probes = [
    # (probe_id, path, lane, needs, size)
    ("summary", "/summary", "query", {"shard-a", "shard-b"}, 64),
    ("shard-a", "/shard/a", "query", set(), 128),
    ("shard-b", "/shard/b", "query", set(), 128),
]
stream = ProbeBatch(gate, max_parallel=3, reorder_bytes=256).run(environ, probes)
for probe_id, outcome, status, body in stream:
    ...  # 严格按清单顺序交付
stream.close()  # 提前关闭会停止发起新探测并回收在途响应
```

`needs` 允许引用清单后方的标识；一个探测只有在所有前置的响应都被完整读尽
**并完成 WSGI 清理**后才会发起。前置失败（`http_error`/`source_error`）会让
依赖它的后继以 `blocked` 跳过且不发请求，无关分支照常执行。结果元组为
`(probe_id, outcome, status, body)`：成功是 `("ok", 200, 完整 bytes)`；非 200 是
`("http_error", 实际状态码, b"")`（不消费正文）；应用/迭代/清理异常或 200 正文
长度与声明不符是 `("source_error", None, b"")`；未调用的依赖失败项是
`("blocked", None, b"")`。

空间上，同时在途的应用调用/响应不超过 `max_parallel`（1–4）；交付游标处的探测
拥有自己的正文工作空间（至多 65536 字节），其余已取得、待交付的正文合计不超过
`reorder_bytes`。无法在该预算内保守保证逐前缀可交付的清单会在第一次应用调用前
抛 `ValueError`；重复标识、未知依赖、环以及任何不合法的清单或配置同样以
`ValueError` 拒绝且不调用应用。结果流可迭代、可 `close()`，提前关闭后不会再
发起新探测，已进入的应用调用允许自然返回后再清理。

## ArtifactRelay

`ArtifactRelay(block_bytes, length, digests, mirrors, max_opens, max_replay_blocks)`
是挂在独立下载路由上的 WSGI 应用，只服务一个固定版本的不可变制品；前端只把无请求
正文、无查询串、无 Range 或条件头的 GET 转给它。制品按 `block_bytes`（1–4096）切成
至多 256 块（末块可短），`digests` 是发布方给出的每块 SHA-256 原始 32 字节摘要。

```python
relay = ArtifactRelay(
    block_bytes=4096,
    length=len(image_bytes),
    digests=publisher_digests,          # 每块一个 32 字节摘要
    mirrors=[                           # 窗口为块号半开区间 [first, stop)
        ("primary", 0, n_blocks, gate_primary),
        ("replica", 0, n_blocks, gate_replica),
    ],
    max_opens=3,                        # 每次下载允许的镜像调用次数（失败也算）
    max_replay_blocks=2,                # 每次下载允许回读已交付块位置的块数
)
# 部署：application = relay（独立下载路由）
```

镜像是普通 WSGI 应用（可直接用 `RollingDrain` 包装，接力层不接触其内部槽位）。每次
调用都复制调用方 environ、保留 `drain.lane` 并写入 `environ["relay.window"] =
(first, stop)`；镜像只能从窗口起点顺序产出每块 bytes，成功为 200 且带覆盖整个窗口
的 `Content-Length`，不使用 `write()`。同一下载同时至多持有一个镜像响应，旧响应
关闭完成后才调用替代镜像；接力层可提前关闭镜像但不越过窗口读。

每块先核对摘要再按块序流式交付；第一个可交付块之前不发头，成功头是 200 加整份
`Content-Length`，不转发镜像头。产出一个非尾块后下游不再取数据就不继续读镜像；每
次下载至多暂持两个正文块，不保留已发出的前缀。**制品最后一块等它所在镜像关闭成功
才交付**；关闭失败时该块尚未交付，可换镜像重取（不算回读）。同长度块与摘要不符是
该镜像的内容损坏证据：丢弃坏块、本实例内立即隔离且不再接单；已准入的其他响应不
中止，仍逐块校验。非 200、头声明错误、提前结束、块类型或长度不符、应用/迭代/关闭
抛出的普通异常只是本次下载的镜像故障，不隔离；已发现的摘要不符不被随后的关闭错误
抹掉。

两个配额都按客户端下载计算：调用镜像消耗一次打开（失败也算）；对已交付块位置的
回读尝试先扣额度再读（无论是否取到），回读块只核验不重发。配置首项未被隔离且有整
份制品时首次必用它。只要从当前进度还有不超剩余配额的窗口组合就续接，不因首个可
衔接窗口会走进死路而中断；无可行续接且尚未开始输出时返回 503、正文
`artifact unavailable`，已开始输出则抛 `artifact_relay.TransferInterrupted`，不
伪造完整响应。响应可 `close()`；正常结束、失败或下游提前关闭都只清理一次、不泄漏
镜像槽，关闭不会启动新镜像，也不会为关闭去读取或重试。

## 以下命令运行全部标准库测试（包括回环 HTTP、并发抢占和 WSGI 生命周期用例）：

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
