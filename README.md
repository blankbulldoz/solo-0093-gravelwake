# 砾汛 · Gravelwake

砾汛把有序键值存储的提交、固定视图、落盘归并和文件恢复放在同一工作台。管理页和示例都调用真实的 Python HTTP 服务，数据由应用自己的 WAL 与不可变排序段持久化。

## 启动

需要 Python 3.11 或更新版本，以及支持文件锁、原子重命名和目录同步的本地 POSIX 文件系统（例如 Linux、macOS）。后端仅用标准库，浏览器需要支持 ES modules。

```sh
python3 -m gravelwake --data .gravelwake --port 8043
```

打开 `http://127.0.0.1:8043`。默认只在本机监听。选定一个专用目录保存卷，再次启动时指定同一目录。每卷由一个进程独占，工作台内多个请求可以并发。

1. 填入并提交初始样本，记下序号，再固定当前视图。
2. 点击内存层落盘，随后提交更新样本和启动归并。对照固定视图与释放后看到的最新视图。
3. 在隔离恢复演练中对照正常退出、强制终止、尾帧截断、完整帧乱序和段缺尾。演练只使用自动清理的临时卷，当前工作卷不参与。

## HTTP 入口

| 操作 | 路径与输入 | 结果 |
| --- | --- | --- |
| 查看卷 | `GET /api/volume` | 当前提交、清单代次、落盘水位、WAL 字节、段与维护状态、固定视图、本次打开报告 |
| 提交批次 | `POST /api/commit`，`{"changes":[{"key":"ridge/k07","value":"基岩","if_seq":0}]}` | `sequence`、操作数、追加字节；冲突 409，整批未提交 |
| 获取视图 | `POST /api/views`，`{}` | `view`、序号、代次、剩余有效时间；容量满为 429 |
| 释放视图 | `DELETE /api/views/{view}` | 释放后使用原标识返回 410 |
| 扫描 | `GET /api/scan`，可带 `lower`、`upper`、`limit`、`view`、`after` | `rows` 按键排序，`next_after` 用于相同区间和固定视图的续页 |
| 维护 | `POST /api/maintenance`，`{"kind":"flush"}` 或 `{"kind":"compact"}` | 返回后台作业，通过卷状态观察结果；并行维护申请返回 409 |
| 恢复演练 | `POST /api/rehearsal`，`{"case":"torn-tail"}` | 中断前的回执、固定和最新视图，进程状态以及两次独立打开卷的结果；支持 `clean`、`killed`、`torn-tail`、`reordered`、`short-run` |
| 样本 | `GET /api/sample` | `fixtures/transect.json` 中的纯合成写入和读取区间 |

键接受 1–96 个 ASCII 字母、数字或 `/._-`，值最多 4096 个 UTF-8 字节。删除用 `delete: true`，无值字段。每批最多 256 个不同键。`if_seq` 缺省为无条件更新，0 代表当前不可见，正数代表要求当前可见修订等于该值。HTTP 请求体上限 8 MiB。

扫描区间左闭右开，`after` 排除相等的键。`limit` 为 1–200，默认 40。多页读取先固定视图，并沿用其标识、起始键和结束键。单卷最多 16 个视图，默认 120 秒到期，进程重启后旧标识也会失效。

```sh
curl -s http://127.0.0.1:8043/api/volume
curl -s -H 'Content-Type: application/json' \
  --data '{"changes":[{"key":"ridge/k07","value":"基岩","if_seq":0}]}' \
  http://127.0.0.1:8043/api/commit
curl -s 'http://127.0.0.1:8043/api/scan?lower=ridge/&upper=shoal/z'
```

## 值班交接：先检查、后应用

恢复把"只读检查"和"实际清理"拆成两个可以单独核对的入口。检查不会创建、截断或删除任何卷文件，适合先交给值班人核对，再决定是否清理；现有 `python3 -m gravelwake` 启动与恢复演练照常使用，内部按同样的检查→应用顺序挂载。

```sh
# 1. 只读检查：打印交接依据，可同时落盘一份给下一班
python3 -m gravelwake inspect --data .gravelwake --handoff /tmp/handoff.json
# 2. 值班人核对后，按交接依据应用（先复查再截断尾部、回收旧文件）
python3 -m gravelwake apply --data .gravelwake --handoff /tmp/handoff.json
# 经现有挂载入口打开一次并打印恢复报告（服务启动前的单机核对）
python3 -m gravelwake open --data .gravelwake
```

检查报告固定包含：清单代次与落盘水位、WAL 可确认的待处理尾部（`head`、帧数、有效字节、尾帧字节、水位后未落盘记录）、可回收文件清单，以及卷内每个项目文件的名称、字节数和 sha256 摘要。检查退出码始终为 0，卷无法通过打开校验时 `state` 为 `refused` 并附错误代码，证据照常交付，是否处理由值班人决定。

`apply` 在动盘前会重新检查并逐项比对交接依据：文件清单（名称、大小、摘要）、清单水位/WAL/段列表、可回收集合和 WAL 可重放边界。任一项漂移都返回退出码 2 和 `basis-stale`，不截断、不删除，替换后的日志与回收现场原样保留。卷当前处于拒绝态时同样按依据失效处理。

端到端值班场景（只读零改动、尾帧卷启动清理幂等、乱序卷两次拒绝保全现场、同长度替换日志导致依据失效）由 `verification/handoff_check.py` 覆盖：

```sh
python3 -I verification/handoff_check.py
```

## 运行示例

```sh
python3 -m compileall -q gravelwake examples
python3 examples/walkthrough.py atomic-commit
python3 examples/walkthrough.py stable-scan
python3 examples/walkthrough.py online-maintenance
python3 examples/walkthrough.py wal-rotate
python3 examples/walkthrough.py view-release
python3 examples/walkthrough.py clean
python3 examples/walkthrough.py killed
python3 examples/walkthrough.py torn-tail
python3 examples/walkthrough.py reordered
python3 examples/walkthrough.py short-run
```

示例使用隔离目录和临时端口。基线暂缓独立自动化测试套件，通过运行真实工作流验证。工作台是本地开发工具，适用进程中断及可控磁盘文件工况；参见 [项目规格](PROJECT_SPEC.md) 的模型边界。
