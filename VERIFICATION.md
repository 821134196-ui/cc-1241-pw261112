# 验证报告

验证日期：2026-12-02（环境：Python 3.11.2，Linux，仅标准库）。

## 执行方式

```bash
# 1) 单元 + 三个题目用例的细粒度边界测试（22 个用例）
python3 -m unittest discover -s tests -v

# 2) 三个规范化场景（84 项命名检查 + 完整事件时间线）
python3 -m cluster_bootstrap.demo

# 或一次性执行
./run_tests.sh
```

完整原始输出：`verification/demo_output.txt`（demo 全量时间线与 84 项检查）、
`verification/unittest_summary.txt`（测试汇总）。

## 结果

- `unittest`：**Ran 22 tests … OK**（0 失败、0 错误）。
- 场景检查：**3 scenarios, 84/84 checks passed**
  - `1-first-boot`: PASS (22/22)
  - `2-interrupted-recovery`: PASS (28/28)
  - `3-two-address-sets`: PASS (34/34)
- `python3 -m compileall cluster_bootstrap tests`：通过。
- `./run_tests.sh` 退出码 0。

## 题目三个用例的关键验证时点（虚拟时钟，边界含等号）

| 用例 | 正式路由接管 | 临时地址失效 | 其他关键断言 |
| --- | --- | --- | --- |
| 1 首次启动 | **t=6**（发布 t=4 + 传播 2s；t=5 仍 `NoOfficialRecord`） | **t=11**（t=6 关闭轮次 + 宽限 5s；t=10.999 仍可用，t=11 门禁 `BootstrapExpired` 且监听器关闭） | t=0 应用无正式记录且无法获取引导凭证；`AppRouter.route(lease)` 抛 `TypeError`；t=12 应用仍走 gen=1 正式端点 |
| 2 中断恢复 | **t=11**（恢复后 t=9 发布 + 传播 2s；t=10 不可见） | **t=16**（t=11 关闭 + 5s；t=15.9 RPC 成功，t=16 过期/不可达） | t=4 kill 后检查点完整（`STORAGE_FORMED`/2 成员）、存储 mesh 存活；t=6 以 `sup-b2/inc2` 恢复同一地址；旧 `sup-b1/inc1` 消息被 `StaleIdentity` 拒绝；最终检查点 `DECOMMISSIONED + deadline=16` |
| 3 两套地址 | 第一次 **t=9**（gen=1，`cp-old-inst/inc1`）；第二次 **t=13**（gen=2，`cp-new-inst/inc2`） | 引导集 **t=14**（t=9 关闭 + 5s；t=14 门禁与监听器同时失效）；旧控制面 legacy 路由 **t=19** fence（t=13 登记 + 6s 宽限，对齐客户端 10s 缓存 t=9→19） | t=10 新节点地址簿同时持有引导集（expires=14）与正式 gen=1 集且地址族不相交；t=15/18 缓存客户端仍打到旧 CP 并收到 `generation=1/cp-old-inst`；t=19 旧 CP 不可达、客户端重解析到 gen=2；DNS 历史严格区分两代身份；全部应用调用端点无 `bootstrap://` |

## 测试清单（22 个）

- `tests/test_scenarios.py`：三个规范化场景端到端验收，并断言关键事实时点。
- `tests/test_first_boot.py`：首次启动全流程 + 10.999/11.0 边界 + 应用侧隔离。
- `tests/test_interrupted_recovery.py`：检查点持久化、中断、新身份恢复、身份围栏、恢复后接管与过期。
- `tests/test_two_address_sets.py`：两套地址同收、优先级、gen1→gen2 接管、旧 CP 宽限应答与 fence。
- `tests/test_bootstrap_gate.py`：凭证角色白名单、组件授权、自然 TTL 边界、轮次截止覆盖、恢复后状态一致性、DNS 传播/代次单调/缓存 TTL、路由类型边界、身份围栏、状态原子写。
- `tests/test_enforcement.py`：存储未就绪禁止发布正式 DNS；种子 RPC 服务端拒绝伪造凭证且不提交成员；合法凭证加入成功。

## 设计上的验证要点

1. **时间可精确复现**：所有组件共用 `VirtualClock`，TTL/传播/宽限均为秒级整数策略，
   边界用 `now >= expiry`，测试在边界前后分别探针，不依赖真实 sleep。
2. **故障真实建模**：`InMemoryTransport` 的 bind/unbind 对应进程存活；`kill()` 后地址
   调用抛 `EndpointUnreachable`；检查点为原子 rename 的 JSON，恢复是新进程对象 + 新
   `instance_id` + 递增 `incarnation`。
3. **安全边界在 API 与服务端两处强制执行**：应用类没有引导参数；凭证签发拒绝
   `application` 角色；种子处理器对每条 join/discover/ping 强制 `authorize`。
4. **代次与身份正交**：`OfficialRecord.generation`（路由代次，单调）与
   `NodeIdentity(node_id, instance_id, incarnation)`（进程身份）分别断言，
   从而"旧代次仍在响应"和"恢复后的新身份"可以被独立验证。
