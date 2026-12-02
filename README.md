# 小型集群自举流程（Bootstrap + 代次化正式 DNS）

实现题目要求的集群自举：**控制面必须先拉起自己的存储才能发布正式 DNS，而存储节点必须先通过引导地址互相发现**。
引导地址是带能力边界、带轮次 TTL 的临时地址，只对指定组件（存储成员、控制面引导）开放；
应用侧的 API 表面上只有正式 DNS 读取路径，永远拿不到引导地址。新节点加入 / 恢复切换时，
旧控制面（旧代次 + 旧进程身份）在宽限窗口内仍可应答，随后被 fence、临时地址精确失效。

全部逻辑为 Python 3.10+ 标准库实现，无第三方依赖；时间由可手动推进的虚拟时钟驱动，
因此"正式路由何时接管""临时地址何时失效"都可以在**精确到边界**的用例中断言（`now >= expiry` 即失效）。

## 运行

```bash
# 全部 22 个 unittest 用例（含三个题目用例的细粒度边界测试）
python3 -m unittest discover -s tests -v

# 三个规范化场景 + 完整事件时间线报告（84 项检查）
python3 -m cluster_bootstrap.demo

# 一条命令跑全部
./run_tests.sh
```

若环境装了 pytest，`pytest -q` 同样可运行（`conftest.py` 保证仓库根在 `sys.path`）。

## 核心模型

| 概念 | 实现 | 语义 |
| --- | --- | --- |
| 临时引导地址 | `addresses.BootstrapLease` + `BootstrapDirectory` | 属于一个引导轮次 `round_id`；带自然 TTL 与轮次关闭宽限截止；有效过期 = `min(issued+ttl, round_deadline)`；**过期时刻本身即不可用** |
| 引导凭证 | `BootstrapCredential(component, owner, secret)` | 只有 `storage-member` / `control-plane-bootstrap` / `bootstrap-supervisor` 三个指定角色能签发；`application` 角色在签发处即被拒绝 |
| 门禁 | `BootstrapDirectory.authorize(lease, credential, now)` | 校验凭证真实性 → 组件是否在租约 `allowed_components` → 是否过期；种子 RPC 服务端同样强制校验（伪造凭证返回 `BootstrapUnauthorized`） |
| 正式记录 | `dns.OfficialRecord` | 名称 + 单调路由代次 `generation` + 发布者 `NodeIdentity(node_id, instance_id, incarnation)` + 永久端点 + `committed_at/visible_at`（传播延迟） |
| 正式 DNS | `dns.OfficialDNS` / `AppResolver` / `AppRouter` | 权威库按代次版本化、按传播延迟可见；解析器带 TTL 缓存；`AppRouter` 只接受名字字符串或 `OfficialRecord`，传入 `BootstrapLease` 直接 `TypeError` |
| 应用侧 | `app.Application` | 构造参数只有 `AppResolver` + 传输层；没有任何引导句柄；每次调用记录实际路由到的正式端点/代次/发布者 |
| 存储成员 | `storage.StorageMemberAgent` / `MembershipBoard` | 经引导种子加入，获得完整成员视图后直连永久成员端点做 mesh；成员代次 `epoch` 随加入递增；`IdentityFence` 按稳定 `node_id` 的 `incarnation` 拒绝旧身份的迟到消息 |
| 引导进程 | `bootstrap.BootstrapSupervisor` | 拥有目录与种子监听器，状态机 `DISCOVERING → STORAGE_FORMED → OFFICIAL_PUBLISHED → DECOMMISSIONED`；每次迁移原子写 JSON 检查点；`kill()` 模拟中断（保留检查点、解绑临时监听器）；新实例以 `incarnation+1`、新 `instance_id` 用同一状态文件 `recover()`，重绑同一临时地址 |
| 控制面 | `controlplane.ControlPlane` | 存储未达法定人数时 `publish_official` 抛 `StorageNotReady`（可注入就绪探针）；每次发布一个新路由代次；旧实例在交接宽限期内继续以旧代次应答 |
| 代次交接 | `controlplane.HandoverManager` / `LegacyRoute` | 新代次可见后，旧端点登记为 legacy 路由，`expires_at = 新代次可见时刻 + drain grace`；到期 sweep 执行 fence 回调停止旧控制面 |
| 传输/时钟 | `transport.InMemoryTransport` / `clock.VirtualClock` | 地址→存活处理器的同步 RPC，支持 bind/unbind（进程 kill/恢复）；所有 TTL/传播/宽限都走同一时钟 |

传输层是协议无关的参考实现：`Message/Response` 与服务处理器就是真实协议消息，
把 `InMemoryTransport` 换成 TCP/UDP 传输并复用同样的消息类型即可落地为多进程版本，
场景与状态机代码不需要改动。

## 三个验证用例（题目指定）

规范化脚本在 `cluster_bootstrap/scenarios.py`，由 `tests/test_scenarios.py` 与
`tests/test_first_boot.py`、`tests/test_interrupted_recovery.py`、
`tests/test_two_address_sets.py` 覆盖；`python -m cluster_bootstrap.demo` 打印完整时间线。

### 用例 1 — 首次启动（`run_first_boot`，22 项检查）

虚拟时钟（传播延迟 2s，接管后引导宽限 5s，租约 TTL 600s）：

| t | 事件 | 断言 |
| --- | --- | --- |
| 0 | 打开引导轮次 R-A，签发指定组件凭证；存储 n1/n2、应用启动 | 应用解析正式名抛 `NoOfficialRecord`；应用调用被阻断；`application` 凭证签发被拒；`AppRouter.route(lease)` 抛 `TypeError` |
| 1–2 | n1、n2 仅用 `bootstrap://seed-1:7100` 加入；法定人数 2 达成；永久端点 mesh 互通 | 成员提交事件 @t=2；双向 ping 成功 |
| 3 | 控制面持 `control-plane-bootstrap` 凭证经同一引导集发现存储并直连 | 全部存储端点可达 |
| 4 | 控制面发布正式 gen=1（`control-plane.cluster.local → cp-a:8443`，`storage.cluster.local → s1/s2`） | `visible_at=6` |
| 5 | 传播窗口内 | 仍 `NoOfficialRecord` |
| **6** | **正式路由接管**：应用首次解析到 gen=1 并把流量发到 `cp-a:8443` | `observations[-1].t == 6`，调用记录 gen=1/`cp-a-inst` |
| 6 | 引导轮次关闭，截止 `6+5=11` | `bootstrap_expires_at == 11` |
| 10.999 | 宽限窗口内 | 门禁放行、种子 RPC 成功、监听器仍绑定 |
| **11** | **临时地址失效边界** | `authorize` 抛 `BootstrapExpired`；sweep 关闭监听器后 RPC 抛 `EndpointUnreachable` |
| 12 | 应用仍走正式 gen=1 | 所有应用调用端点均非 `bootstrap://` |

### 用例 2 — 引导进程中断及恢复（`run_interrupted_recovery`，28 项检查）

| t | 事件 | 断言 |
| --- | --- | --- |
| 1–3 | n1/n2 加入、法定人数形成、CP 发现存储 | 检查点文件落盘 `phase=STORAGE_FORMED`、2 名成员、incarnation=1 |
| **4** | 引导进程 `kill()`（中断点在存储已形成、正式 DNS 未发布之间） | 种子地址解绑、调用 `EndpointUnreachable`；磁盘检查点完整；DNS 无记录；应用无路由 |
| 5 | 引导进程死亡期间 | 存储节点间永久 mesh 仍互通 |
| **6** | 用同一状态文件启动**新身份** `sup-b2`（incarnation 2 / 新 instance）`recover()` | 同一临时地址 `bootstrap://seed-b:7100` 现归属于 inc2；目录轮次与凭证（secret 一致）从检查点恢复；阶段恢复为 `STORAGE_FORMED`；恢复事件记录 old inc1→new inc2 |
| 7 | 成员/CP 重新联系恢复的种子 | 成员身份围栏记录种子 incarnation=2；迟到的 `sup-b1/inc1` 身份被 `StaleIdentity` 拒绝 |
| 8 | CP 直连恢复后的成员视图 | 存储可达 |
| 9–11 | CP 发布 gen=1（t=9 提交，t=11 可见） | t=10 仍无记录；**t=11 正式接管**到 `cp-b:8443` |
| 11 | 关闭引导轮次 → 截止 16 | — |
| 15.9 / **16** | 边界探针 | t=15.9 RPC 成功；t=16 门禁 `BootstrapExpired`、监听器关闭 `EndpointUnreachable` |
| 17 | 检查点最终态 | `phase=DECOMMISSIONED`、`rounds[0].deadline=16.0`；应用正式路由正常 |

### 用例 3 — 恢复后同时收到两套地址 + 旧代次短暂应答（`run_two_address_sets`，34 项检查）

| t | 事件 | 断言 |
| --- | --- | --- |
| 1–4 | 首次尝试形成 2 节点 quorum；t=3 引导进程被 kill；t=4 存储 mesh 存活 | — |
| 5 | 恢复为 `sup-c2/inc2` | 临时地址重新绑定到新身份 |
| 7–9 | 旧控制面身份 `cp-old-inst/inc1` 发布正式 **gen=1**；t=9 接管；legacy 应用以 10s TTL 缓存 gen=1（缓存至 t=19） | 接管记录 `(gen=1, cp-old-inst, inc1)` |
| 9 | 引导轮次关闭 → 临时集截止 **14** | — |
| **10** | 新节点 `storage-3` 用**最初配发的旧临时集+凭证**加入；join 响应同时携带正式快照（gen=1） | `ComponentAddressBook.has_both()`：引导集 `[bootstrap://seed-c:7100] expires_at=14` 与正式集 `[cp-old:8443, c1/c2:7200] gen=1` 同时存在、地址族不相交；n3 立即用永久端点 mesh 成功；旧 `sup-c1/inc1` 被围栏拒绝 |
| 11 | 新控制面身份 `cp-new-inst/inc2` 发现 3 成员并发布正式 **gen=2**（含 storage-3） | 成员数=3 |
| 12 | gen=2 传播中 | 应用仍解析到 gen=1、流量到 `cp-old:8443`（旧代次仍为当前正式） |
| **13** | gen=2 可见 → **正式路由第二次接管**到新身份 | `(gen=2, cp-new-inst, inc2)`、调用端点 `cp-new:8443`；同时把 `cp-old:8443` 登记为 legacy，宽限 6s → 截止 **19**（对齐 legacy 客户端 10s 缓存：t=9+10=19） |
| **14** | **临时引导集失效边界** | 门禁 `BootstrapExpired`、种子 RPC `EndpointUnreachable`；n3 永久 mesh 正常；应用 gen=2 路由不受影响 |
| 15 / 18 | 持缓存 gen=1 的 legacy 客户端仍打到旧 CP | 两次调用均成功，应答载荷 `generation=1 / instance_id=cp-old-inst`；`cp-old.call_status()` 同样返回旧代次——**旧控制面在新代次接管后短暂仍能响应** |
| **19** | 交接宽限到期 | sweep fence 旧 CP：`handover.legacy[0].fenced=True`；`cp-old:8443` 调用 `EndpointUnreachable`；legacy 缓存同时到期，重新解析得到 gen=2 并路由到 `cp-new:8443` |
| 20 | 稳态 | 应用/legacy 均走 gen=2；n3 mesh 健康；引导地址持续过期；DNS 历史严格为 `[(1, control-plane, cp-old-inst, 1), (2, control-plane, cp-new-inst, 2)]`——**旧代次与新身份同时可区分**；所有应用调用端点无一为 `bootstrap://` |

## 需求 → 实现/测试对照

- 控制面先有存储再发正式 DNS：`ControlPlane` 就绪探针 + `StorageNotReady` 测试（`tests/test_enforcement.py`）；三个场景均先完成 quorum/发现再发布。
- 存储节点先发现成员：引导 join → 成员视图 → 永久端点 mesh（场景全部断言双向 ping）。
- 引导地址只供指定组件：凭证签发角色白名单、租约 `allowed_components`、门禁 + 种子服务端校验、伪造凭证被拒测试。
- 应用侧只能读正式记录：`Application`/`AppRouter` 类型面无引导入口；`NoOfficialRecord` 时阻断而非回退；全量调用端点审计。
- 新节点加入时旧控制面短暂响应、区分旧代次与新身份：gen 单调代次 + `NodeIdentity(node_id, instance_id, incarnation)` + `IdentityFence` + `HandoverManager` 宽限 fence（用例 3 全时序）。
- 三类用例与接管/失效时点：`tests/test_first_boot.py`、`tests/test_interrupted_recovery.py`、`tests/test_two_address_sets.py` + `tests/test_scenarios.py`，另有 `tests/test_bootstrap_gate.py` 的 TTL/边界/DNS 缓存/围栏单元测试。

## 目录

```
cluster_bootstrap/
  clock.py        虚拟/系统时钟
  errors.py       领域异常
  identity.py     稳定 node_id + 每次启动 instance_id/incarnation
  events.py       结构化时间线
  addresses.py    引导凭证/租约/轮次目录/门禁/组件地址簿
  dns.py          正式 DNS 权威、传播可见、解析缓存、路由
  transport.py    内存 RPC 传输（bind/kill）
  state.py        原子 JSON 检查点
  storage.py      成员板、存储代理、身份围栏
  bootstrap.py    可中断/恢复的引导进程与种子 RPC
  controlplane.py 控制面发布与旧代次交接管理器
  app.py          应用侧（只读正式记录）
  clients.py      引导协议客户端
  world.py        场景装配 Harness（时钟/网络/DNS/工厂/sweep）
  scenarios.py    三个规范化场景与检查清单
  demo.py         报告入口
tests/            22 个 unittest 用例
```
