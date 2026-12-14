# health-sidecar CSP 增强判定模型

本目录收录 Kafka 健康判定的 CSP# 模型、PAT 检查入口及验证记录。

本目录只有 CSP# 模型与 PAT 验证脚本，没有 Java/sidecar 运行时实现。B02 沿用原即时公式；E/D/R 使用用户确认的“异常持续并被 sidecar 确认后，下一次对应探针必须失败”的行为语义。实际 Pod Ready 的清除仍由 Kubelet 阈值处理。

## 当前机制：按项确认异常，完整健康恢复

2026-12-14 版本使用三个 `sc_*_valid` 和三个 `sc_*_unknown`。`sc_valid` 仅汇总观测完整性；某项未知不屏蔽其他项有效证据。执行有效失败独立累计，存储失败需要执行有效成功，ISR有效不足独立累计。未确认计数被本项缺失中断，已确认计数保持到取得有效恢复证据。三项完整健康连续R轮后恢复就绪。详细规则见 [PER_METRIC.md](PER_METRIC.md)。

- `Observation.csp`：原子提交每项结果与有效位；请求处理启用前，执行与追加均为 UNKNOWN，不累计执行或追加故障。LOSS=0 不额外注入缺失，LOSS=1 另允许 7 类缺失子集。
- `Sidecar.csp`：维护三个故障计数、三个缺失计数和恢复计数；饱和故障计数同时保存已确认事件。
- `ReadinessProbe.csp`：原生条件与sc_started/sc_ready的合取；`LivenessProbe.csp`：进程存在且没有保留的执行确认。LP不再依赖最新一轮sc_valid。
- `Kubelet.csp`：沿用原30/6/3阈值；重启清除本代所有观测、计数与确认。
- M0业务角色与原性质不变；采样、决策、探针、平台更新仍交错，Sidecar不直接写平台ready。

## 当前源码的验证结果

| 检查组 | 结果与范围 |
|---|---|
| 冷启动补验 | ColdStartSafety 4 条、ColdStartLoss 2 条均 VALID。前者沿用无故障启动入口，后者固定 life=5 检查全部观测分支 |
| 43条原性质，LOSS=0 | 43 条均有结论。PAT 直接完成 41 条，[符号验证](symbolic/README.md)补齐 S00、P01。33 条保持 VALID，8 条保持 NOT valid，B01 变为 NOT valid，B02 变为 VALID |
| PerMetric系列，15组40条 | 全部VALID。指定输入序列及实际Observation的局部组合；验证部分缺失下独立确认、确认保持、解除、恢复、交替缺失、LP边界和重启清理 |
| DecisionContract | 8条VALID，固定已确认状态下的实际Probe/Kubelet |
| ExecutionFocused / ReplicaFocused | 各5条正面VALID、3条负对照NOT valid，保留相应故障来源与检测链路 |
| PersistentResponse | 存储/ISR公平条件响应及执行重启可达共3条VALID，4条原生或非空性对照NOT valid |
| 完整M1 StorageDecision | 3条VALID；安全性质1,903,940状态，约179.01秒 |
| 完整M1 ExecutionDecision / ReplicaDecision | 每个入口的两条可达性均 VALID。第三条响应安全性在 PAT 直接搜索 300 秒内未完成，经[完整可达集符号检查与 PAT 复核](symbolic/DECISIONS.md)均成立 |

分项缺失的40条结果不等同于全部业务角色与LOSS=1任意缺失交错的全空间证明。原即时E02、D02、R04仍为NOT valid：执行旧公式约束每次采样，存储/ISR旧公式仍存在故障到平台更新的异步窗口。重启可达不表示故障必然修复。

所有现用结果都附当前模型与检查入口哈希。旧版源码/输出已归档于 `.planning/2026-11-18-m1-per-metric-observation-revision/baseline-m1/`，旧版拆分检查仅作历史记录。当前完整回归见 [REPORT.md](REPORT.md) 和 [REGRESSION.md](REGRESSION.md)。

## 复跑

下列命令保留原 PAT 搜索方式及超时记录。另按 [S00/P01 补验说明](symbolic/README.md)执行符号计算与 PAT 抽象复验。执行、存储、ISR 三项单次响应的完整入口检查另见[复跑说明](symbolic/DECISIONS.md)。

```powershell
python formula-method/modify/sidecar-csp/verify.py --all --timeout 240
python formula-method/modify/sidecar-csp/verify_additional.py --id ColdStartSafety --id ColdStartLoss --timeout 120
python formula-method/modify/sidecar-csp/verify_additional.py --timeout 120
python formula-method/modify/sidecar-csp/verify_additional.py --id DecisionContract --id ExecutionFocused --id ReplicaFocused --id PersistentResponse --timeout 120
python formula-method/modify/sidecar-csp/verify_additional.py --id StorageDecision --id ExecutionDecision --id ReplicaDecision --timeout 300
```

PAT版本为3.5.1。超时保留已完成断言，未完成断言没有结论；完整检查输出、输入及模型哈希在 `results/`。这里仍是CSP#模型，实际采集映射由第五章核验。
