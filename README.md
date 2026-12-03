# zcode-sync-service

ZCode 会话跨机同步服务：以 NAS 为中心，在两台 PC 之间增量同步 ZCode CLI 的会话数据库，并提供状态监测、闲时自动同步与 Web 面板。

> 非官方工具，与 ZCode 官方无关。同步对象是 ZCode CLI 的本地 SQLite 会话库（`~/.zcode/cli/db/db.sqlite`），使用前请先备份。

## 功能

- **状态面板**：两台 PC 的在线状态、会话/消息总数、最新活动时间、领先/滞后标记，10 秒自动刷新
- **会话级对比**：按 session id 对齐两机清单，列出单侧独有、两侧都有但偏旧（含消息条数差）
- **手动同步**：面板按钮触发任意方向同步，或调用 API
- **闲时自动同步**：任一 PC 空闲（默认 15 分钟无会话活动）且对端有新进展时，自动把对端内容合并进该 PC
- **增量优先**：按 SQLite `rowid` 水位只传新增的 `message / part / tool_usage / model_usage / turn_usage`；`session / todo` 元数据每轮全量（KB 级）
- **抗大文件故障**：快照落源机文件，NAS 分块拉取（HTTP Range 续传 + md5），避免大 JSON 走 stdout 撑爆内存

## 架构（v2：PC 端零常驻脚本）

```
                ┌──────────────────────────────────────┐
   控制面/数据面 │   NAS: sync_service.py  :7777        │
                └──┬───────────────────────────┬───────┘
     SSH 下发快照  │                           │ SSH 下发合并
                   ▼                           ▼
              ┌─────────┐                 ┌─────────┐
              │  PC A   │                 │  PC B   │
              │ sshd+py │                 │ sshd+py │
              └─────────┘                 └─────────┘
```

- NAS 是唯一的控制面与数据面；PC 端只需 **sshd**（已授权 NAS 公钥）+ **python3**
- 所有同步逻辑由 NAS 通过 `ssh <pc> "python -"` 下发执行，PC 上不需要常驻脚本
- 同步方向语义：`sync(target)` = 把对端最新内容合并进 `target`
- 同步链路：源机 SQLite backup 快照 → 落源机临时文件 → NAS 分块拉取（Range + md5）→ NAS 一次性 HTTP 端点 → 目标机拉取并幂等合并 → 回填 ZCode 任务索引

> v1（PC 端常驻 agent + SMB 中转）已退役，不在本仓库中；本仓库只包含 v2（NAS 中心化）实现。

## 前置条件

- **NAS**：Python 3.11+、OpenSSH 客户端、可写目录（存放 `service.sqlite` 与临时快照）
- **两台 PC**：开启 sshd；安装 python3；安装 ZCode CLI 并至少产生过会话；NAS 的公钥已写入对应用户的 `authorized_keys`
- **网络**：NAS 能按 `config.json` 中的 `ssh` 命令连到两台 PC；两台 PC 能访问自己的 `nas_url`

Windows 上如果登录用户在管理员组，Windows OpenSSH 的 `Match Group administrators` 会强制使用 `C:\ProgramData\ssh\administrators_authorized_keys`，用户级 `~/.ssh/authorized_keys` 可能完全不生效。

## 快速开始

```bash
cp config.example.json config.json
# 按你的环境修改 config.json
python3 sync_service.py
# 或指定端口/配置：
python3 sync_service.py 7777 --config /etc/zcode-sync-service/config.json
```

默认读取同目录的 `config.json`；也可以用环境变量 `ZSYNC_CONFIG` 指定路径。

### 配置项

| 字段 | 说明 |
|---|---|
| `bind` | 监听地址，默认 `0.0.0.0`；只在内网使用时建议绑定内网 IP |
| `port` | 监听端口，默认 `7777`；命令行位置参数可覆盖 |
| `detect_interval_sec` | 状态探测间隔，默认 `300` 秒 |
| `idle_minutes` | 闲时自动同步的空闲阈值，默认 `15` 分钟 |
| `sync_timeout_sec` | 单次全量合并超时，默认 `2400` 秒 |
| `chunk_mb` | 分块拉取块大小，默认 `24` MB |
| `nodes.homepc` / `nodes.workpc` | 两个节点的配置；键名固定，显示名与地址可自定义 |
| `name` | 面板显示名，如 `PC A` |
| `hostname` | 主机标识，仅用于展示/日志 |
| `ssh` | SSH 命令前缀数组，服务会在末尾追加 `python -`；示例 `["ssh","-o","BatchMode=yes","user@host"]` |
| `nas_url` | 该 PC 访问 NAS 的地址，用于下发一次性快照下载 URL |
| `mappings` | 合并进该节点时的目录映射：`[对端路径前缀, 本机路径前缀]` |

`mappings` 只在该节点作为**合并目标**时生效。例如 `nodes.homepc.mappings` 写的是「PC B 上的路径 → PC A 上的对应路径」。未命中的路径会原样保留。

## 部署

### systemd（Linux NAS）

```ini
[Unit]
Description=ZCode session sync service
After=network-online.target

[Service]
WorkingDirectory=/opt/zcode-sync-service
ExecStart=/usr/bin/python3 sync_service.py --config /etc/zcode-sync-service/config.json
Restart=on-failure
User=zcode-sync

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable --now zcode-sync
```

> 不要把 7777 端口暴露到公网。面板与 API 没有内置认证。

### 开机自启的其他方式

NAS 的 cron/systemd 能力因发行版而异；也可以在任意一台常开机器上用 systemd、Docker `restart=always` 或计划任务拉起。服务本身无状态依赖，重启后从 `service.sqlite` 恢复水位。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/ping` | 存活检查，返回 `{"pong":true}` |
| GET | `/api/status` | 两节点状态、最近事件、自动同步计数 |
| GET | `/api/sessions` | 两机会话级对比（实时查询两台 PC） |
| POST | `/api/detect` | 立即触发一次状态探测 |
| POST | `/api/sync` | 触发同步，body：`{"target":"homepc"\|"workpc","force_full":false}` |
| GET | `/data/snap/<token>` | 内部一次性快照下载端点（带 Range 支持，30 分钟过期） |

`/api/sync` 的 `target` 表示**合并进哪台 PC**：服务会从另一台 PC 拉取最新内容并写入 `target`。

## 安全提示

- **面板/API 无认证**：只监听内网，或放在带认证的反向代理后；不要直接暴露公网
- **SSH 权限**：服务会在受管 PC 上执行下发的 Python 脚本。建议使用专用密钥、专用低权限账户，并在防火墙/安全组限制来源
- **会话库含完整对话内容**：同步快照与 `service.sqlite` 都可能包含敏感信息；`snapshots/` 在同步完成后会清理，但仍需控制目录权限
- **`config.json` 不入库**：已在 `.gitignore` 中；配置里可能含内网地址与用户名

## 已知坑（实测）

| 坑 | 说明 |
|---|---|
| pkill 自杀 | `pkill -f "sync_service.py"` 会匹配到包含启动语句的当前 shell；用 `pkill -f "sync_servic[e]\.py"`，或 kill/启动分两条 SSH |
| WAL 挂起 | `PRAGMA journal_mode=WAL` 需独占锁，只在初始化时设置一次 |
| 嵌套锁死锁 | `threading.Lock` 不可重入；`detect()` 在锁内调用 `log_event()`（也拿锁）会死锁。已用 `RLock` 并把日志移出锁块 |
| Windows authorized_keys | 管理员组成员用户即使配置了 `~/.ssh/authorized_keys` 也可能被拒；应写 `C:\ProgramData\ssh\administrators_authorized_keys` |
| cmd 追加公钥 | `echo >>` 追加的行可能带 CRLF 或混入垃圾行；用编辑器写入并检查换行 |
| SFTP chroot | 部分 NAS 的 SFTP 有 chroot，`scp` 直传路径不通；改用 `ssh 'cat > path'` 管道 |
| 大文件传输 | 单条 SSH/HTTP 长流式传输百 MB 级容易断链；用分块 + Range + md5，块大小可配置 |
| ZCode schema 差异 | 不同 ZCode 版本的表列数可能不同（如 27 列 vs 25 列）；合并脚本按目标表实际列取交集 |
| 任务索引 | 只把 `task_type='interactive'` 的主会话回填进 `tasks-index.sqlite`；子 agent 会话不应进侧边栏 |
| 并发同步 | 同一时间只允许一个同步任务；多实例/多入口并发会互相覆盖临时文件 |

## 兼容性

本项目按 ZCode CLI 的 SQLite 结构实现（`session / message / part / todo / session_entry / model_usage / turn_usage / tool_usage / input_history`）。ZCode 升级后若表结构变化，合并脚本会按实际列过滤，但新增表/字段可能需要同步调整。

## License

MIT