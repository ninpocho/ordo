# ordo

**轻量级有状态任务调度、租约账本与产物暂存服务端（Rust）**

`ordo` 是一个单二进制、零外部中间件依赖的 ConnectRPC（HTTP/1.1 + HTTP/2 `h2c`）调度与审批状态机服务端，底层仅依赖 SQLite（WAL 模式）与受限本地磁盘 Spool。它负责管理执行节点注册与能力匹配、租约派发与超时回收、实时事件推送、人工审批流转、多维度预算熔断以及细粒度 Token 鉴权。

对外接口采用 [`yezelhlev`](https://github.com/ninpocho/yezelhlev) 定义的 Protobuf / ConnectRPC 契约：任何兼容的 Worker 执行器（`ordo.orgy.v1`）与前端/审批客户端（`ordo.giftia.v1`）均可直接接入。

---

## 核心能力

- **能力匹配与拉取式租约调度（`RunnerService` / `MandateLeaseService`）**：执行节点主动出站注册心跳与能力标签（如 `sandbox.docker`、`harness.agy`、`git.publish`），按槽位拉取匹配任务；后台 Reaper 自动回收过期或断连节点的租约。
- **受限流式产物暂存（`SpoolService`）**：支持带单包/总容量上限与 SHA-256 校验的异步分块流式上传/下载，用于中转 Patch Diff、评审报告或离线数据载荷，不把大文件读入内存。
- **人工审阅与防竞态状态机（`InboxService` / `MandateControlService`）**：维护 `Pending → Running → AwaitingApproval → Succeeded/Failed/Cancelled` 状态流转，支持 Web 端与回邮指令审批、原子防重复审批守卫、迟到结算防复活，以及带 `Lagged` SQLite 补发和终态自动关闭的 `WatchMandateEvents` 实时事件流。
- **多维度 OCO 预算熔断（`RadarService`）**：按日统计任务数、墙钟耗时、订阅额度与 USD 成本；熔断触发后自动拦截新任务创建并暂停普通任务派发（保留已审批发布单通道）。
- **Fail-closed 鉴权边界**：基于契约生成的 `required_scope` 路由表强制校验每个 RPC 的 Bearer Token Scope，并对配置了 `bound_node_id` 的执行节点 Token 强校验节点归属，防止跨节点冒充。

---

## 快速开始

### 前置依赖

- Rust toolchain 与同级目录已构建的 `../yezelhlev/generated/rust`（在 `yezelhlev` 中执行 `pnpm run check`）

### 运行测试

```powershell
cargo test
```

### 本地开发启动

生产环境缺失 `ORDO_TOKENS_JSON` 时会 Fail-closed 拒绝启动；本地开发需显式开启 `ORDO_DEV_MODE=1`：

```powershell
$env:ORDO_DEV_MODE = "1"
cargo run
```

---

## 环境变量

| 变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `ORDO_BIND` | `127.0.0.1:8080` | 监听地址（建议仅监听回环或私网接口） |
| `ORDO_DB_PATH` | `./ordo.db` | SQLite 主账本路径（自动开启 WAL） |
| `ORDO_SPOOL_DIR` | `./spool` | 受限 Spool 暂存目录 |
| `ORDO_TOKENS_JSON` | 必填（Fail-closed） | Bearer Token 配置 JSON 数组（支持 Scope 与可选 `bound_node_id`） |
| `ORDO_DEV_MODE` | 未启用 | 设为 `1`/`true` 时允许无 `ORDO_TOKENS_JSON` 回退到开发默认 Token |

### `ORDO_TOKENS_JSON` 示例

```json
[
  {
    "token": "<high-entropy-ui-token>",
    "label": "web-console",
    "scopes": ["giftia:read", "giftia:approve", "giftia:admin"]
  },
  {
    "token": "<high-entropy-runner-token>",
    "label": "exec-node-01",
    "scopes": ["runner:register", "runner:lease"],
    "bound_node_id": "exec-node-01"
  }
]
```

## License

MIT
