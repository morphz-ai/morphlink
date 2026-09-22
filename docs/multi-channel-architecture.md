# MorphLink 多消息通道架构设计

> 版本：v2 · 2026-08-29
> 状态：演进中（现有六通道已实现；注册表与能力声明已落地）
> 关联 Mind Frame：`morphlink-multi-channel-design`

## 1. 背景与目标

MorphLink 当前已经实现微信、企业微信、Telegram、Discord、飞书和钉钉六个通道。下一阶段计划接入 QQ 官方机器人、LINE 和 Slack；规划项会进入统一注册表，但在网络 Adapter 完成前不会被 CLI 解析或启动。

**目标**：让 MorphLink 成为一个通道可插拔的统一消息网关——新增一个通道 = 新增一个 Adapter，不动桥接核心，不动 Morphz。

**非目标**：不改变 Morphz 侧的 Session / Principal / Event Ledger 语义；不引入独立的中间件进程。

## 2. 现状评估

当前代码已经拆分为 SDK、Backend、热加载、Morphz/ACP 后端及六个独立 `src/channels/*.rs` Adapter。历史上的“两文件单通道”描述只适用于最初设计阶段，不再代表当前代码状态。

### 2.1 已经通道无关、可直接复用的部分

`morphz_bridge.rs` 完全不知道"微信"的存在，是整个系统最干净的一层：

| 能力 | 说明 |
| --- | --- |
| 幂等提交 | `submit_message()` 只提交并返回接受回执，不等待 Agent 回复 |
| 交付解耦 | `poll_deliveries()` 是该账号唯一推进 Session cursor 的入口 |
| 账号级状态隔离 | 按账号分 Session 状态文件；403/404 时自动重建 Session |
| 附件契约 | 最多 8 个、单个 ≤ 20 MiB、合计 ≤ 40 MiB 的校验 |

这些对任何新通道**一行都不用改**。

### 2.2 被微信焊死、必须拆开的部分

`main.rs` 中以下四类逻辑全部是微信专属：

1. **登录流程**：`terminal_qr_options()` 终端二维码登录——Discord/Telegram 用 Bot Token，Slack 用 OAuth，飞书用 app_id + app_secret，完全不同；
2. **上行监听**：`bot.on_message(...)` 回调——企微是回调/Webhook，Slack 是 Events API / Socket Mode，Telegram 是 long-polling / webhook；
3. **下行发送**：`bot.send()` 与媒体发送——各平台消息格式与能力各异；
4. **TypingController**：4 秒 typing 心跳是微信协议特性——Telegram 有 chat action，Slack 没有 typing，企微 aibot **没有** typing / 正在输入命令。企微的对应物是 inbound `reply_stream`（`aibot_respond_msg` + `msgtype=stream`）：同一 `stream.id` 先出思考气泡，终态 `finish=true` 收口；无 live callback 则降级 `send_message`；
5. **账号发现**：`list_accounts()` 扫描 `~/.wechatbot/credentials*.json`——纯微信约定。

### 2.3 结论

当前架构**不能直接支撑多通道**，但解耦基础很好：约一半的交付/桥接逻辑可直接复用。需要的是一次明确的 Channel 抽象分层，而不是推倒重写。

## 3. 目标架构

```
                    ┌──────────────────────────────────────┐
                    │           Morphz (不动)               │
                    └──────────────▲───────────────────────┘
                                   │ submit / poll_deliveries
                    ┌──────────────┴───────────────────────┐
                    │            Backend (enum)             │
                     │  Morphz(MorphzBridge) │ Acp(AcpBridge)│
                    └──────────────▲───────────────────────┘
                                   │ 统一 Envelope
        ┌──────────┬──────────┬────┴─────┬──────────┬──────────┐
        │ WeChat   │ WeCom    │ Telegram │ Discord  │ Slack/飞书│
        │ Adapter  │ Adapter  │ Adapter  │ Adapter  │ Adapter   │
        └──────────┴──────────┴──────────┴──────────┴──────────┘
```

### 3.0 Agent 后端接缝（Backend）

`Backend` 是 Agent 后端接缝（`src/backend.rs`）：通道只面对
`submit_message / poll_deliveries / ack_delivered / retry_delivery` 四个操作，
桥的另一头可以是 Morphz HTTP 网关（默认，保留原有投递语义），也可以是
ACP stdio 进程（codex / claude code 等，`src/acp_bridge.rs`）。
`Backend::for_account` 按账号构造：~/.morphlink/backends.json 的 per-account
`"agent"` 配置优先（`channel/account` 限定键优先于裸 account 键），未配置时回退到全局
环境变量 `MORPHLINK_ACP_AGENT`；都不设则行为与之前完全一致。backends.json 的修改
经 hotload 指纹在秒级热生效，无需重启。ACP 模式下 agent 的 fs/terminal 直接方法调用
不支持（回 JSON-RPC error），`ack_delivered` 对普通投递是空操作，`retry_delivery`
只能回退内存缓冲。

Morphz 最终回复的路由还必须区分入站回复与任务完成交付：

- 普通 `chat/reply` 按 `root_turn_id` 查找对应入站消息的微信回复票据；缺失或未知的 root 仍然失败关闭，不能退回最近一条消息。
- 仅当 `chat/reply` 同时包含 `delivery_kind=thread_delivery`、`thread_kind=delivery` 和 `disposition=deliver` 时，按任务完成通知投递。单条 `passthrough`、`deterministic_batch` 和 Delivery Composer 均使用合成交付 root，并非原始入站 root；`covers` 是 Thread ID，也不能当回复票据。
- 这类完成通知显式使用 `ReplyContext::Latest`，从当前通道账号内、被轮询 Session 所对应用户的票据中取值；不跨账号或用户取票据，没有票据仍然拒绝发送。结算完成通知不删除其他入站回合的票据或 typing 租约。
- 不按 actor 或 root 前缀猜测类型：Composer 的 actor 与快速交付不同。`chat/thread_completion_ready` 只是内部触发，不应额外发一次；`chat/no_reply` 和 `chat/runtime_error` 不走这个完成回复分支。既有逐事件 ack、隔离与重启去重机制不变。

`src/channels/wechat_completion_tests.rs` 通过本地假 Runtime/iLink HTTP 端点验证实际 polling → 票据解析 → 发送请求 → ack → 重启重放链路；这不等同于线上部署或微信手机端送达验收。

ACP 账号的权限审批由 `"permissions"` 策略控制（per-account 覆盖顶层，默认 `allow`）：

| 档位 | 行为 |
| --- | --- |
| `allow` | 桥自动批准：选 `allow_once`，否则第一个选项。 |
| `auto` | 把风险判断交给 agent 自己的 auto 模式；桥对仍被表面化的请求照批。 |
| `deny` | 一律取消权限请求。 |
| `ask` | 请求挂起，把工具名与操作参数发到对应 IM 用户；回复「批准/同意/yes」放行、「拒绝/不同意/no」取消。 |

`ask` 档的安全语义：每个用户一条 FIFO 队列、只有队首可见；展示的 ack 送达之前收到的
批准一律不算数（防盲批）；只有队列所属用户的决策词生效；队首 10 分钟无决策安全拒绝
并推进下一条；agent 进程退出时悬挂审批全部安全取消并告知用户。

### 3.1 Channel 注册表与能力声明（当前已落地）

`src/channels/registry.rs` 是当前真实的公共元数据层：

- `ChannelDescriptor`：名称、展示信息、可用状态和支持边界；
- `ChannelCapabilities`：私聊、群聊、thread、typing、消息编辑、原生流式、附件和富交互；
- `SupportTier`：区分厂商官方 API 与社区协议；
- `ChannelAvailability`：明确区分 `Implemented` 与 `Planned`；
- `ProgressDelivery`：按能力选择 `NativeStreaming → EditInPlace → TypingThenFinal → FinalOnly` 的确定性降级。

现有六个 Adapter 仍然是具体模块，并没有被一个统一 async trait 完全接管。下面的 trait 仍是后续减少 `sdk::start` 分支重复的目标形态，不是当前已经完成的事实：

```rust
#[async_trait]
trait ChannelAdapter {
    async fn run_ingress(&self, tx: mpsc::Sender<InboundEnvelope>) -> Result<()>;
    async fn send(&self, out: OutboundEnvelope) -> Result<()>;
    fn descriptor(&self) -> &'static ChannelDescriptor;
}
```

### 3.2 统一信封（Envelope）

```rust
struct InboundEnvelope {
    channel: ChannelKind,      // wechat | wecom | telegram | ...
    account_id: String,        // 机器人账号（通道内唯一）
    user_id: String,           // 平台内用户 ID
    text: String,
    attachments: Vec<MessageAttachment>,
}

struct OutboundEnvelope {
    channel: ChannelKind,
    account_id: String,
    user_id: String,           // 回复路由凭 (channel, account, user) 三元组
    text: String,
    attachments: Vec<MessageAttachment>,
}
```

### 3.3 Principal 与 Session 映射

沿用现有命名约定，天然一致：

```
Principal ID = <platform-user-id>@im.<channel>

  o9cq80-lk788...@im.wechat      （个人微信，现状）
  woMCAlaQA...@im.wecom          （企业微信）
  <telegram-uid>@im.telegram     （后续）
```

Session 标题沿用 `WeChat: xxx` 模式泛化为 `<Channel>: <user>`。

### 3.4 状态隔离布局

凭证与 Session 状态统一落在 `~/.morphlink/`：

```
~/.morphlink/wechat/credentials_{user_id}.json
~/.morphlink/wecom/credentials_{bot_id}.json
~/.morphlink/telegram/credentials_{bot_id}.json
~/.morphlink/sessions/<channel>/<account_id>.json
```

微信历史路径 `~/.wechatbot/` 只做一次 copy-forward：复制进 `~/.morphlink/wechat/` 后就不再从旧目录列表或起 bot（不删原文件）。同一微信号再次扫码会把时间戳暂存文件提升为 `credentials_{user_id}.json` 并覆盖同号旧文件（启动列表也会把同号重复文件收成最新一份），避免两份 session 互相踢下线反复弹码。企业微信按 `bot_id` 各写一份：十个企业可以各扫一次；同一 bot 再扫会覆盖该槽，并收掉旧的单文件 `credentials.json`。官方 CLI 的 `~/.config/wecom/` 由 wecom-cli 自己管理，MorphLink 只读取、不改写，也不当做登录或启动的默认源。`morphlink login --channel wecom` 默认直接请求 `work.weixin.qq.com/ai/qc/*` 出码（协议与 wecom-cli 相同），终端二维码渲染与微信登录一致。若本机检测到 wecom-cli 已授权且 MorphLink 还没有任何企微文件，只提示一次；用户明确回 `y` 才导入，默认仍出码。

Session 状态文件按 `(channel_kind, account_id)` 两级隔离。这是对现有"多账号隔离"设计（修复多账号共享 `morphlink_sessions.json` 导致重复投递的那次回归）的直接泛化。

### 3.5 进程模型

`main.rs` 已经是 SDK 上的薄 CLI；静态通道元数据由 registry 提供。运行调度目前仍在 `sdk::start` 中按具体 Adapter 显式分支：

- 每个启用的通道/账号起独立 tokio task；
- 所有通道通过 `Backend` 接缝连接 Agent 后端；Morphz 模式下各账号持有自己的 `MorphzBridge` 客户端（内部已有 per-session 锁与 cursor 状态）；
- 单通道崩溃/掉线不影响其他通道；重连策略由各 Adapter 自行实现；
- 后续可在不改变公共 `sdk::Channel` API 的前提下，把启动函数也登记到运行时 registry，进一步减少 `sdk::start` 的重复分支。

## 4. 能力差异与降级策略

各平台能力不对齐是常态，Envelope 层采用"尽力而为"语义：

| 能力 | 微信 | 企微 aibot | 飞书 | 钉钉 | Telegram | Slack | Discord |
| --- | --- | --- | --- | --- | --- | --- | --- |
| typing 提示 | ✅（4s 心跳） | ❌ | ❌ | ❌ 无原生 typing | ✅ chat action | ❌ | ✅ |
| stream-thinking | ❌ | ✅ inbound `reply_stream`；无回调降级 `send_message` | ✅ 入站 CardKit「正在处理…」，回复写回同一张卡 | ✅ 入站 AI Card `INPUTING`（`正在处理…`），回复 `streaming` 后 `FINISHED`；失败降级 markdown | — | — | — |
| 主动发起私信 | ✅ | 仅最近活跃会话/授权人 | ✅ | 需先开 DM channel | 需先开 DM channel |
| 富文本 | 弱 | Markdown | Markdown/HTML | mrkdwn / blocks | Markdown / embeds |
| 群聊/thread | 群聊 | 群聊 | 群组/topic | channel/thread | channel/thread |

规则：

- Adapter 在 `capabilities()` 里如实声明；核心层只做能力查询，不做平台特判；
- 不支持的能力静默降级（如 typing 不支持则 no-op），并在日志中记录一次；
- 群聊语义统一在 Envelope 增加 `chat_scope: Single | Group { chat_id } | Thread { chat_id, thread_id }`（当前微信仅用到 Single）。

## 5. 落地路线

### 第一步：纯重构，不加新通道（先证明抽象没漏）

1. 把微信专属代码抽成 `channels/wechat.rs`（WeChatChannel）；
2. `main.rs` 改为 registry + 单通道启动；
3. 跑通现有全部测试（并发提交、多账号隔离、typing 生命周期）；
4. 行为与现状完全等价才算完成。

### 第二步：WeCom —— 新架构下接入的第一个新通道（SDK 深度集成）

> 注：微信是历史首个通道（wechatbot 同样是 in-process crate），但它先于抽象存在；WeCom 是第一个按新 Channel trait 从零接入、真正检验抽象泛化能力的新平台。

1. 以 crate 依赖方式集成 `wecom` / `wecom-transport`（替代当前 CLI 子进程调用）；
2. 下行发送：直接走 SDK 的 message aibot；
3. **待摸底**：企微上行收消息需要官方回调服务或轮询能力，aibot 目前只验证了下行发送——这块确认后再实现 `run_ingress`。

### 第三步：Telegram（多 Bot 并发支持已落地并通过测试）

`channels/telegram.rs`：Bot API 长轮询 `getUpdates` + `sendMessage`，无需引入额外三方 crate。凭证支持 `TELEGRAM_BOT_TOKEN` 环境变量或 `~/.morphlink/telegram/credentials_{bot_id}.json`（兼容旧单文件 `credentials.json`）。Principal：`{user_id}@im.telegram`（私聊） / `{chat_id}@im.telegram.group`（群聊）。支持多 Bot 并发拉起、独立 `offset_{bot_id}.json` 与多账号管理/注销。CLI：`morphlink login --channel telegram`、`morphlink accounts`、`morphlink logout --channel telegram`。

### 当前与后续

- 已实现并可启动：WeChat、WeCom、Telegram、Discord、Feishu、DingTalk；
- 已登记但诚实标为 `Planned`：QQ Official Bot、LINE、Slack；
- 规划项的 capabilities 表示目标能力，不表示网络协议、登录、收发或热加载已经实现；
- QQ/LINE/Slack 各自完成凭证、Ingress、Delivery、路由恢复与测试后，才可升级为 `Implemented` 并加入 `Channel::ALL`；
- 统一 async Adapter trait 与运行函数注册仍是后续重构，不在本次元数据重构中冒充完成。

## 6. 待决问题（Open Questions）

1. 企微上行消息的正式机制：回调服务（需要公网入口）vs 轮询，需要实测确认；
2. 多通道并发后单 Morphz 实例的 Session 数量增长，delivery loop 是每通道一循环还是全局统一调度；
3. 跨通道的"同一个人"归一（Principal Linking）目前不在本设计范围内，但 Envelope 的 `(channel, user_id)` 二元组为它预留了空间；
4. 各平台消息长度上限与附件类型差异（如 Telegram 单条 4096 字符），分片策略放在 Adapter 还是核心层。

## 7. 验收标准

- 第一步完成后：`cargo fmt && cargo test` 全绿，微信通道行为与重构前完全一致（双账号、typing、媒体、并发消息）；
- 第二步完成后：企微机器人能收到 Morphz 的回复（SDK 直发，非 CLI），且与微信通道并行运行互不干扰；
- 任意通道掉线重启后，Session cursor 不丢、不重复投递。
