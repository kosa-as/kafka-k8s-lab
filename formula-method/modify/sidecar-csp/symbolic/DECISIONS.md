# 完整 M1 的单次探针响应验证

本次沿用 2026-12-14 修订后的九角色模型。E02′、D02′、R04′ 是论文对三个 Decision 入口第三条断言的简称，与旧回归中的 E02、D02、R04 分开计。旧公式及其 NOT valid 结果保留。

| 性质与原入口 | 需成立的响应 | 可达取值组合 | 带事件的转移 | 相应探针采样 | 已确认时采样 | 违规 |
|---|---|---:|---:|---:|---:|---:|
| [E02′](../checks/ExecutionDecision.csp) | 执行异常已确认时，Liveness 采样返回失败 | 5,572,836 | 35,711,886 | 1,596,195 | 358,020 | 0 |
| [D02′](../checks/StorageDecision.csp) | 追加异常已确认时，Readiness 采样返回失败 | 306,306 | 2,271,834 | 147,186 | 83,538 | 0 |
| [R04′](../checks/ReplicaDecision.csp) | ISR 不足已确认时，Readiness 采样返回失败 | 1,708,362 | 12,789,792 | 838,116 | 224,910 | 0 |

三者均成立。采样计数按可达源状态与采样事件计数，每种事件在一个状态上至多有一个后继。它们描述模型中的转移数，不代表实机试次、频率或检出率。状态数按共享变量的不同取值组合计，与 PAT 合成时序自动机后的搜索统计分开报告。

## 入口和判据

三个入口保持 COLD=0、KIND=1、HAS_DATA=0、RECOVER=0、ISSUE=1、BACKGROUND=1、N=2、R=2、LOSS=0，FAULT 依次为 3、4、5。全部从原稳态出发，包含故障注入、客户端、Broker、副本、采集、判定、双探针和 Kubelet 的交错。未预置异常确认，未添加任何公平性前提。执行和复制场景的原始 PAT 记录各保留两条可达性 VALID 和第三条直接搜索 300 秒超时，存储为已直接完成的对照。

```csp
#assert M1() |= [] ((lp_sample && ExecConfirmed) -> LpFailure);
#assert M1() |= [] ((rp_sample && StorageConfirmed) -> RpFailure);
#assert M1() |= [] ((rp_sample && ReplicaConfirmed) -> RpFailure);
```

每条均取自各自入口。确认标志在采样事件中不变，探针返回值读取此次采样更新后的结果槽。其他事件可能保留旧采样结果，因此不能把单独的“已确认且槽中为成功”直接判为违规。性质没有断言每个故障都必然确认，也不保证采样一定被调度或最终必然重启。

## 验证与复核

1. [decisions.py](decisions.py) 核对原入口及依赖模型与上级 results 中的归档哈希，复用 [S00/P01 的符号引擎](README.md) 求完整可达集。先检查两条可达性及确认后的采样确实可达，再在相应采样关系上寻找已确认且本次输出不为失败的转移。按后继正向检查，并按源状态反向统计。详见 [decisions.json](decisions.json)。
2. 依据确认、动作和失败命题分组，逐事件保留实际跨组边和自环。原入口的三条断言原样复制到抽象模型。PAT 3.5.1 的三组记录分别见 [E02′](ExecutionDecision.txt)、[D02′](StorageDecision.txt)、[R04′](ReplicaDecision.txt)。抽象可能增加路径，原系统中的两条可达性由具体符号集合独立确认。
3. [CheckSamples.cs](CheckSamples.cs) 另行调用 PAT 原生接口直接枚举原九角色入口，用 GetID 去重，逐条调用 MakeOneMove 后先检查边，再去重目标状态。与符号转换器独立的[枚举统计](native_samples.json)逐项核对总状态、总转移、探针采样、确认时采样和违规数。该过程没有调用 PAT 的 LTL 自动机搜索。执行入口原始计数为 5,572,863 个 PAT 标识和 35,711,994 条转移。[CheckRepetitions.cs](CheckRepetitions.cs) 核对出 27 个 life=0 的重复复位配置。它们与先前配置的变量取值及 108 条带事件名的后继一致，且无额外采样。上表按变量取值去重，原生遍历对每个 PAT 标识都检查了采样边。
4. 负对照只在临时副本中将相应探针确认后的返回值改为成功。三项均产生违规转移，抽象上的对应安全断言均返回 NOT valid。变异副本的可达集会变化，计数单列在 forced_success_control 中。

## 复跑

按 [环境说明](README.md) 安装依赖，在本目录执行。后一步依赖 Windows .NET Framework 4 和 PAT 3.5.1，逐个枚举完整模型需要数分钟。

```powershell
python decisions.py
python native_samples.py
```

可分别指定 `--pat <PAT3.Console.exe 路径>` 和 `--pat-dir <PAT 安装目录>`。复跑更新本目录的对应证据，不改写原检查入口及上级 results 的直接搜索记录。
