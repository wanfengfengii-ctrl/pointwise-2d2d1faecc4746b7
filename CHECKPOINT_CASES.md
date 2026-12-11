# 检查点读回演练

从仓库根目录运行 `python3.11 -B checkpoint_lab.py demo`。演练先运行原有恢复示例，再在临时目录生成 4096 个键的检查点。每次首次点查单独启动解释器，输出查询键、累计读取字节数和值的前八个字节。`None` 表示缺失，空十六进制串表示空值。随后在检查点暂存期间并行提交和读取，输出关闭库后取得的快照值。另两份副本分别在活动文件替换前和替换后中断子进程，再从相同目录读回。退出码和读回均由父进程核对。

`python3.11 -B checkpoint_lab.py verify` 包含原 unittest 套件。未扩展的工程走默认模式，并用已知大小的 V1 文件校准全读字节数。有 `indexed` 参数时，演练和核验自动使用索引模式。可用 `python3.11 -B checkpoint_lab.py verify --indexed` 和 `python3.11 -B checkpoint_lab.py demo --indexed` 明确要求该模式。断言或子进程结果不符会使入口失败。根目录清单用 version 1、kind cli，setup 是准备命令的 argv 列表，verify 和 demo 各是一条命令的 argv。

`read_meter.py` 在底层文件读、描述符读以及映射的切片或 read 访问处取数。缓存命中仍计数。同一映射触及同一页只计一次，重新映射重新计。校准读同一片 17 字节两次，再在一个映射内重复取跨两页的两个字节，合计 8226 字节。测量窗口覆盖开库、取得快照和首次 get。使用缓冲区协议、原生扩展或不同 I/O 入口的实现，可用能观测相应实际访问的等价计量工具；应先校准覆盖范围。

## 闲置副本换页

下面的四条命令可在仓库根目录运行。前两条各接一个尚不存在的目录名。B 与 A 的修订、键和行长相同，仅 02048 的值不同。检查程序只修改自己建立的临时副本。

```sh
python3.11 -B checkpoint_lab.py seed A default
python3.11 -B checkpoint_lab.py seed B default --donor
python3.11 -B page_fault.py A default store.pages 8392704 3032303438 --donor B store.pages 8392704
python3.11 -B page_fault.py A default store.pages 4096 3032303438 --remote
```

`page_fault.py` 依次接收目录、打开模式、相对文件名、字节偏移和查询键的十六进制。默认翻转指定字节的一位。`--donor 目录 文件 字节偏移` 改为换入完整的 4096 字节页，源目录也可取 A 以交换来源槽位。`--remote` 表示损坏的是远离查询键的数据页，点查若先成功，随后会以完整遍历复核。索引模式可用 `seed A indexed` 及 `seed B indexed --donor` 生成一对镜像，按实际格式分别选取索引、取值页、判缺所经页和远端数据页的文件及偏移。上述数字是 V1 样例中 02048 和首个数据页的偏移。
