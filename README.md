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
| 离线只读取证 | `POST /api/forensic`，`{"keys":[...]}`（最多 200）；拒开卷用 `python3 -m gravelwake.forensics` | 清单水位下一序号起、首个断点前连续完整日志的末笔结论与可回查修订；断点后的键显式 `unknown` |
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

## 离线只读取证

已发布段被截短或摘要不符时，照常启动会在核验段阶段拒绝打开（CLI 退出码 2，`[run-invalid]`；与 `short-run` 演练同一分类）。停服核对应针对离线副本使用只读取证入口。它全程以 `rb` 打开文件，不获取 `writer.lock`、不截断 WAL、不回收遗留文件；取证前后对卷内文件做 SHA-256 摘要即可证明内容未变。

```sh
# 一次性查询（三种键输入任选其一；单次 1–200 个键）
python3 -m gravelwake.forensics --volume /path/to/offline-copy --keys-file keys.json
python3 -m gravelwake.forensics --volume /path/to/offline-copy --keys 'ridge/k07,ridge/k09'
python3 -m gravelwake.forensics --volume /path/to/offline-copy --keys-json '["ridge/k07"]'

# 只读 HTTP 取证服务（默认 127.0.0.1:8044，--port 0 用临时端口）
python3 -m gravelwake.forensics --volume /path/to/offline-copy --serve
curl -s -H 'Content-Type: application/json' \
  --data '{"keys":["ridge/k07","ridge/k09"]}' \
  http://127.0.0.1:8044/api/forensic
```

结论规则：

- 起点是 `catalog.gwc` 的落盘水位 `covered` 的下一序号，即清单当前 `log-*.gwl` 的 `covered + 1`。
- 只采信第一个断点之前的记录：帧头与载荷完整、CRC 正确、帧序号与预期连续、批次结构有效。未写完尾帧（`torn-tail`）、帧头或校验损坏、完整帧跳号/倒置（`sequence-gap`）、批次结构无效都会在此停止，断点信息（种类、偏移、预期/实际序号）随报告返回。
- 同一键以采信区间内最后一笔更新或删除为准：`updated` 带 `value`，`deleted` 表示墓碑；`revision` 是该笔记录的帧序号（即可回查的可见修订），`evidence` 给出 WAL 文件名、帧起始偏移、帧长与批内下标，可按坐标重新解析帧核对。
- 未在采信区间出现的目标键一律 `unknown`：只出现在已发布数据段中的键、以及首次出现在断点处或其后的键（包括未写完尾帧里的键）都是如此；后者附带 `unknown_reason=first-seen-at-breakpoint` 与原始字节命中提示，但这些字节绝不参与结论。报告同时给出清单引用段的实际大小与 SHA-256 核对结果，作为正常启动拒开的证据。
- 库调用为 `gravelwake.forensics.query_forensics(root, keys)`（`gravelwake.forensic` 为别名模块）。正常可打开的卷也可经工作台 `POST /api/forensic` 调用同一实现。

端到端交接演练用同一已落盘起点复制两份样本，各自截短同一个发布段，保留逐字节相同、含更新/删除/再次写入且接近 2 MiB（不超过 2 MiB）的已验证日志；样本 A 接未写完尾帧，样本 B 跳过一个序号再放完整记录。脚本用 200 个键对照两份结论与构造预言，核对取证前后全部卷文件摘要，保留两份样本的 `run-invalid` 拒绝结果，并测量 CLI/HTTP 耗时（2 MiB 日志下实测端到端约 0.05 秒，上限 2 秒）：

```sh
python3 examples/forensic_compare.py                         # 自动临时卷，结束清理
python3 examples/forensic_compare.py --keep --dir /tmp/gw-forensic
python3 -m unittest discover -s tests                        # 取证语义单元测试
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

示例使用隔离目录和临时端口。既有十个工作流通过真实运行验证；只读取证能力另由 `tests/test_forensics.py`（标准库 `unittest`）与 `examples/forensic_compare.py`（双样本、200 键、摘要与 2 秒预算的端到端交接演练）覆盖。工作台是本地开发工具，适用进程中断及可控磁盘文件工况；参见 [项目规格](PROJECT_SPEC.md) 的模型边界。
