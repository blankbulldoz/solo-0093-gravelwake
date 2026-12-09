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
| 分轮归并 | `POST /api/maintenance`，`{"kind":"compact-start","limit":2}` 开启计划，`{"kind":"compact-step","runs":["run-….gws"]}` 推进一轮 | 每轮最多纳入 `limit` 个尚未处理的原始段；进度随清单持久，停服重开可接续 |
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

## 分轮增量归并与值班交接

一次性全量归并（`compact`）仍保留。需要跨多个维护窗口推进时，使用分轮归并：

1. `compact-start` 开启一份持久归并计划，记录每轮纳入上限（默认 2）和当前全部原始段。
2. 每个维护窗口调用一次 `compact-step`。带 `runs` 可显式指定本轮纳入哪些待处理段（用于让较新删除所在段先于携带旧值的段处理）；留空则自动取最前的若干个待处理段。
3. 每轮把上一轮的中间结果作为重用输入，与本轮原始段合并产出新中间段；计划未走完前保留墓碑，确保尚未处理段里的旧值不会复活。只有收尾轮（待处理段清空）才剔除墓碑并清除计划。
4. 计划进度（已处理段、中间段、逐轮记录）写入 `catalog.gwc`。服务退出后接班人重开同一卷，`GET /api/volume` 的 `compaction` 字段仍可查到进度，继续 `compact-step` 即可。
5. 计划进行中普通落盘请求返回 409；维护期间的前台提交会在下一轮开始时收进新的待处理段，按其序号保持可见。

每轮结果的 `metrics` 单独计量**重用中间段**与**本轮新纳入原始段**的记录数、字节和耗时；打开卷的装载耗时在 `recovery.mount_ms`。

```sh
python3 examples/incremental_compaction.py
```

该演示在一个连续落盘八次的卷上，安排较新删除所在段先完成、携带更旧值的段最后处理，中途插入同名更新与删除、停服重开核对交接，最终把八个原始段（含维护期落盘段）合成一份结果。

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
