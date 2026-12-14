# M0 性质在 sidecar M1 中的回归结果

冷启动修订版于 2026-12-14 复跑。验证工具：PAT 3.5.1。脚本 `verify.py` 从 M0 的 `properties.json` 与原检查文件读取 43 条断言，保持场景、故障参数和命题含义，将组合入口换成当前 M1。原始输出、输入及模型哈希保存在 `results/<ID>.txt` 和 `results/<ID>.json`；全表见 [REPORT.md](REPORT.md)。

**43/43 条均有结论。** PAT 直接完成 41 条，另 2 条通过符号验证完成。33 条原 VALID 继续 VALID，8 条原 NOT valid 继续 NOT valid。两项有意改变：B02 从 NOT valid 变为 VALID；B01 从 VALID 变为 NOT valid，因为 B01 原本是“处理未启用就 Ready”的坏路径可达性见证。S00、P01 在原九角色模型上的 PAT 直接搜索各于 240 秒超时。随后从相同入口计算完整可达集合，检查原公式，并在保留所有事件及原子命题的抽象模型上用 PAT 复验。两项均成立。原始超时记录保留。详见[补验方法与边界](symbolic/README.md)。

| 类别 | 结果 | 代表性质 |
|---|---|---|
| 业务安全、提交和终态 | 已完成项保持原结果 | H01—H05、N06、F01—F07、M02 |
| 启动门控 | 原缺陷被消除 | B01 不可达；B02 VALID；B03 VALID |
| 故障路径与探针缓存 | 已完成项保持原结果 | E01、D01/D03、R01—R03、Q01—Q04 |
| 负对照与错误业务推断 | 保留原反例 | H06、N04、E02、D02、R04/R05、Q03、F06 |
| 组合性质 | 符号验证成立，事件抽象上 PAT 均为 VALID | [S00](symbolic/S00.txt)、[P01](symbolic/P01.txt) |

上表把 `reaches` 的结果按命题内容解释：一些原 VALID 证明正确路径存在，另一些证明缺陷路径存在。B01 的结果改变符合修复目标，不能被算作破坏了正确行为。E02、D02、R04 的**即时旧公式**仍被反驳；其对应的增强判定效果由 [DecisionContract.csp](checks/DecisionContract.csp)、[PersistentResponse.csp](checks/PersistentResponse.csp) 和三类完整模型检查另行验证，[三项重写公式的完整入口补验](symbolic/DECISIONS.md)均成立。它们检查异常已确认时的单次采样输出，单列在 43 条旧公式之外。

## 冷启动补充检查

原先在请求处理启用前，完整采样会给出有效的执行失败。若先完成两轮判定，再通过端口 Startup 检查，连续三次 Liveness 失败可使无故障实例达到重启阈值。修订仅在 Observation 提交快照时按生命周期设置执行和追加有效位，未改 M0、Kubelet 阈值、探针规则或旧断言。

将相同补充入口分别用于修订前的模型（37b7ee8）与本版，结果如下。六条补充断言单列，不计入旧 43 条或 PerMetric 的 40 条。

| 入口与检查 | 修订前 | 修订后 |
|---|---|---|
| ColdStartSafety，未重启且正常启用的 Ready 状态可达 | VALID | VALID |
| ColdStartSafety，Startup 通过后连续存活失败数小于 3 | NOT valid | VALID |
| ColdStartSafety，无故障启动过程中执行失败计数始终为 0 | NOT valid | VALID |
| ColdStartSafety，启用前执行、追加有效位和完整性标志均为 0 | NOT valid | VALID |
| ColdStartLoss，执行与追加缺失计数均达到 N 可达 | VALID | VALID |
| ColdStartLoss，启用前始终无有效执行及追加证据，不计故障也不放行就绪 | NOT valid | VALID |

[ColdStartSafety](checks/ColdStartSafety.csp) 与 B01—B03 采用相同入口参数。三条安全性检查各遍历 38,574 个状态，见 [PAT 记录](results/ColdStartSafety.txt)。正常就绪可达可排除永久禁止 Ready 的平凡修复，不能推出任意调度都最终就绪。

[ColdStartLoss](checks/ColdStartLoss.csp) 在 life=5、LOSS=1 下组合 Observation 与 Sidecar，检查正常提交和七种缺失分支。安全性检查遍历 61 个状态，见 [PAT 记录](results/ColdStartLoss.txt)。这项局部检查不覆盖任意缺失与全部业务角色的组合。

## 全故障组合与证据范围

S00/P01 使用 `FAULT=-1` 覆盖全部单故障。为保留原公式同时定位耗时来源，`decompose.py` 将 `FAULT` 分别固定为健康和七类单故障。历史版本30秒初筛中 `S00_F0`、`P01_F0` 为VALID，其余未完成；这些拆分结果未针对当前模型复跑，不作为当前版本结论。输入、输出和耗时位于 `checks/decomposed`、`results/decomposed`。

当前 M1 的可观测性仍属抽象：`Observation` 根据被测系统的执行、存储和 ISR 条件产生完成的探测结果；`Sidecar` 只读取探测结果。CSP 中得到的结论取决于探测能够反映相应服务能力，第五章必须验证真实 sidecar 是否具备这些观测能力。

分项缺失与确认保持机制另有15组40条当前检查，均VALID，见 [PER_METRIC.md](PER_METRIC.md) 与 `results/PerMetric*.run.json`。此组证据限定于所检查的输入序列和局部组合。
