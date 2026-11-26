# WSGI 服务摘流

部署控制器用 `gate = Drain()` 创建进程内入场边界，把 `gate.wrap(app)`
装在工作服务外层。调用 `begin()` 后，新工作收到 HTTP 503；已入场请求
继续执行，许可直到响应迭代耗尽或服务器关闭它才归还。
`wait(timeout)` 区分等待超时和真正排空；先等待再结束工作进程。

自制场景通过真实回环 HTTP 启动一个慢请求，再摘流、检查新旧请求：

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
