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
| 两视图差异 | `GET /api/diff`，必带 `left`、`right` 两个视图标识，可带 `after`、`limit`、`lower`、`upper`；另有 `POST /api/diff`（JSON 同参）与别名 `GET /api/view-diff`、`GET /api/views/diff` | 流式归并连接两个固定图像，逐键给出 `kind` 为 `added`（仅右侧）、`deleted`（仅左侧）、`revised`（两侧修订序号不同；把值改写回原值也列出）的行，每行带两侧 `left`/`right` 的 `key`、`sequence`、`value`；`next_after` 续页，`counts` 为整对读点的完整分类计数。任一视图已释放、到期或重启失效时返回 410，`side` 标明 `left`/`right`；调换两侧后新增与删除互换 |
| 差异会话 | `POST /api/diffs`，`{"left":…,"right":…}`；`GET /api/diffs/{id}` 带 `after`、`limit` 续页；`DELETE /api/diffs/{id}` | 为一对读点命名，会话不持有图像，每次翻页重新核验两侧；读第一批后继续提交与归并，后续页仍属于这对读点 |
| 维护 | `POST /api/maintenance`，`{"kind":"flush"}` 或 `{"kind":"compact"}` | 返回后台作业，通过卷状态观察结果；并行维护申请返回 409 |
| 恢复演练 | `POST /api/rehearsal`，`{"case":"torn-tail"}` | 中断前的回执、固定和最新视图，进程状态以及两次独立打开卷的结果；支持 `clean`、`killed`、`torn-tail`、`reordered`、`short-run` |
| 样本 | `GET /api/sample` | `fixtures/transect.json` 中的纯合成写入和读取区间 |

键接受 1–96 个 ASCII 字母、数字或 `/._-`，值最多 4096 个 UTF-8 字节。删除用 `delete: true`，无值字段。每批最多 256 个不同键。`if_seq` 缺省为无条件更新，0 代表当前不可见，正数代表要求当前可见修订等于该值。HTTP 请求体上限 8 MiB。

扫描区间左闭右开，`after` 排除相等的键。`limit` 为 1–200，默认 40。多页读取先固定视图，并沿用其标识、起始键和结束键。单卷最多 16 个视图，默认 120 秒到期，进程重启后旧标识也会失效。

两视图差异沿用同一套分页与固定视图语义：差异按 ASCII 键序归并两个图像，只流式保留页内结果，不把两侧全量键值载入内存；`after` 是上一页最后一个差异键，`next_after` 为空表示完整差异已取完。方向以 `left` → `right` 为准：仅右侧可见为新增，仅左侧可见为删除，两侧同键但修订序号不同为修订（值相同而序号前进，例如改后又写回原值，仍判为修订并带出两侧的值与修订）。两个视图中都已缺失的键本来就不出现在任一图像中，不会列出。核对途中对卷继续提交或落盘、归并都不影响这对视图；暂停后续页时若某一侧标识已失效，响应为 410 且 `side` 指出失效侧。工作台“视图差异”区从卷状态列出的活动视图中选择左右两侧，可一键调换并逐页核对。

```sh
curl -s http://127.0.0.1:8043/api/volume
curl -s -H 'Content-Type: application/json' \
  --data '{"changes":[{"key":"ridge/k07","value":"基岩","if_seq":0}]}' \
  http://127.0.0.1:8043/api/commit
curl -s 'http://127.0.0.1:8043/api/scan?lower=ridge/&upper=shoal/z'
# 交接留下的两个固定视图（先 POST /api/views 取得两个标识）
curl -s 'http://127.0.0.1:8043/api/diff?left=AAAAAAAA32位标识&right=BBBBBBBB32位标识&limit=25'
curl -s 'http://127.0.0.1:8043/api/diff?left=AAAAAAAA32位标识&right=BBBBBBBB32位标识&limit=25&after=上一页next_after'
```

## 两视图差异核对

同事交接留下两个固定视图后，在工作台导航进入“视图差异”：分别选择左侧基准视图与右侧对照视图（下拉来自 `GET /api/volume` 的活动视图，显示序号、代次和剩余时间），设定页条数后开始逐页核对。表格按键序展示每个变化的类别徽标（新增 / 删除 / 修订）以及两侧当时的值和修订序号，长值在单元格内滚动；“下一页”沿 `next_after` 续读，“回到开头”重新核对，“⇄ 调换两侧”立即交换方向并重读（新增与删除相应互换）。若某一侧视图已被释放或到期，错误条会明确说明是左侧还是右侧失效。

规模与内存契约由 `examples/diff_review.py` 真实复现：2,400 个 4,096 字节 ASCII 键、两视图间 24 个改动键（8 新增、8 删除、8 修订，含一个写回原值的键），逐页取完整差异、在第一批后提交并归并续读、释放单侧、调换方向，并采样服务进程 RSS 确认两视图固定后的额外峰值不超过 12 MiB。

## 运行示例

```sh
python3 -m compileall -q gravelwake examples
python3 examples/walkthrough.py atomic-commit
python3 examples/walkthrough.py stable-scan
python3 examples/walkthrough.py online-maintenance
python3 examples/walkthrough.py wal-rotate
python3 examples/walkthrough.py view-release
python3 examples/walkthrough.py diff-review
python3 examples/walkthrough.py clean
python3 examples/walkthrough.py killed
python3 examples/walkthrough.py torn-tail
python3 examples/walkthrough.py reordered
python3 examples/walkthrough.py short-run
python3 examples/diff_review.py
```

示例使用隔离目录和临时端口。基线暂缓独立自动化测试套件，通过运行真实工作流验证。工作台是本地开发工具，适用进程中断及可控磁盘文件工况；参见 [项目规格](PROJECT_SPEC.md) 的模型边界。
