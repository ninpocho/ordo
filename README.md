# ordo

> **ninpocho 宏观调度中枢与权威状态机（Rust）**  
> 运行于控制面节点（如 Bandwagon 2G CN2 GIA，零外网爬虫），承载 SQLite 主账本、受限 Spool 存储、多维度 OCO 预算熔断与 ConnectRPC（HTTP/2）服务端。

## 快速开始（本地开发）

```powershell
# 确保 sibling 目录 ../yezelhlev 已跑过 `pnpm run check` 生成 Rust SDK
cargo test

# 本地开发需显式开启 ORDO_DEV_MODE=1（生产必须配置 ORDO_TOKENS_JSON，缺失时 Fail-closed 拒绝启动）
$env:ORDO_DEV_MODE = "1"
cargo run
```

## 环境变量

| 变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `ORDO_BIND` | `127.0.0.1:8080` | 监听地址（生产仅监听私网/回环） |
| `ORDO_DB_PATH` | `./ordo.db` | SQLite 主账本路径（自动开启 WAL） |
| `ORDO_SPOOL_DIR` | `./spool` | 受限 Spool 暂存目录 |
| `ORDO_TOKENS_JSON` | 必填（Fail-closed） | JSON 数组配置 Bearer Token、权限 Scope 与可选 `bound_node_id`（强校验跨节点防冒充） |
| `ORDO_DEV_MODE` | 未启用 | 设为 `1`/`true` 才允许无 `ORDO_TOKENS_JSON` 时回退到开发默认 Token |
