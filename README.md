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
| 前缀交换 | `POST /api/swap`，`{"left":"day/","right":"night/"}` | 一个确认修订内对调两前缀下的存活键，返回序号、修订数与墓碑数 |
| 恢复演练 | `POST /api/rehearsal`，`{"case":"torn-tail"}` | 中断前的回执、固定和最新视图，进程状态以及两次独立打开卷的结果；支持 `clean`、`killed`、`torn-tail`、`reordered`、`short-run` |
| 样本 | `GET /api/sample` | `fixtures/transect.json` 中的纯合成写入和读取区间 |

键接受 1–96 个 ASCII 字母、数字或 `/._-`，值最多 4096 个 UTF-8 字节。删除用 `delete: true`，无值字段。每批最多 256 个不同键。`if_seq` 缺省为无条件更新，0 代表当前不可见，正数代表要求当前可见修订等于该值。HTTP 请求体上限 8 MiB。

扫描区间左闭右开，`after` 排除相等的键。`limit` 为 1–200，默认 40。多页读取先固定视图，并沿用其标识、起始键和结束键。单卷最多 16 个视图，默认 120 秒到期，进程重启后旧标识也会失效。

前缀交换在一个确认修订内对调两个前缀下的全部存活键，后缀原样保留：同后缀的键取到对侧原值，仅一侧有的后缀在原位写入墓碑，因此被删的旧值不会从更早的段里重新冒出来。交换与普通提交在同一写者栅栏内串行，两笔确认有严格先后，不相干的键仍可继续写入；开始前已固定的读视图继续读到原图像。交换走与落盘相同的崩溃安全发布路径（先写不可变段与空 WAL，再原子替换清单），确认后即使立即终止进程，重开也直接进入交换后的状态，读不到半套结果。两个前缀相同或存在包含关系（一个是另一个的前缀）时返回 400 且卷不发生变化；两前缀下均无存活键同样拒绝且不耗序号。

```sh
curl -s http://127.0.0.1:8043/api/volume
curl -s -H 'Content-Type: application/json' \
  --data '{"changes":[{"key":"ridge/k07","value":"基岩","if_seq":0}]}' \
  http://127.0.0.1:8043/api/commit
curl -s 'http://127.0.0.1:8043/api/scan?lower=ridge/&upper=shoal/z'
curl -s -H 'Content-Type: application/json' \
  --data '{"left":"day/","right":"night/"}' \
  http://127.0.0.1:8043/api/swap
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
python3 examples/prefix_swap.py acceptance
python3 examples/prefix_swap.py reject
python3 examples/prefix_swap.py concurrent
python3 examples/prefix_swap.py crash
```

`prefix_swap.py` 用真实文件卷验收换班交换：`acceptance` 用两前缀合计 1,024 个存活键（键不超过 32 字节、ASCII 值不超过 64 字节）核对单边墓碑、同后缀换值、固定视图与 256 KiB 新增上限；`reject` 验证相同或包含前缀被拒且卷不变；`concurrent` 覆盖交换与客户写入的两种确认顺序；`crash` 在确认后硬终止进程并两次独立重开，核对结果一致。

示例使用隔离目录和临时端口。基线暂缓独立自动化测试套件，通过运行真实工作流验证。工作台是本地开发工具，适用进程中断及可控磁盘文件工况；参见 [项目规格](PROJECT_SPEC.md) 的模型边界。
