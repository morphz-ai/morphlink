# MorphLink 多消息通道架构设计

> 版本：v1 · 2026-08-19
> 状态：提案（Proposal）
> 关联 Mind Frame：`morphlink-multi-channel-design`

## 1. 背景与目标

MorphLink 当前是微信（wechatbot）到 Morphz 的单通道消息桥。随着企业微信（wecom-cli / wecom crate）的接入验证完成，后续还要支持 Telegram、Discord、Slack、飞书等主流消息通道。

**目标**：让 MorphLink 成为一个通道可插拔的统一消息网关——新增一个通道 = 新增一个 Adapter，不动桥接核心，不动 Morphz。

**非目标**：不改变 Morphz 侧的 Session / Principal / Event Ledger 语义；不引入独立的中间件进程。

## 2. 现状评估

当前代码仅两个文件：`src/main.rs`（629 行）+ `src/morphz_bridge.rs`（429 行）。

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
4. **TypingController**：4 秒 typing 心跳是微信协议特性——Telegram 有 chat action，Slack 没有 typing，企微 aibot 不支持；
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
                    │        MorphzBridge (保留, 通用)      │
                    └──────────────▲───────────────────────┘
                                   │ 统一 Envelope
        ┌──────────┬──────────┬────┴─────┬──────────┬──────────┐
        │ WeChat   │ WeCom    │ Telegram │ Discord  │ Slack/飞书│
        │ Adapter  │ Adapter  │ Adapter  │ Adapter  │ Adapter   │
        └──────────┴──────────┴──────────┴──────────┴──────────┘
```

### 3.1 Channel 抽象

```rust
#[async_trait]
trait Channel {
    /// 启动上行监听，把归一化后的消息推入统一入口
    async fn run_ingress(&self, tx: mpsc::Sender<InboundEnvelope>) -> Result<()>;

    /// 下行投递
    async fn send(&self, out: OutboundEnvelope) -> Result<()>;

    /// 能力声明：缺什么能力就降级什么，而不是让核心层适配
    fn capabilities(&self) -> ChannelCaps; // typing / media / edit / thread ...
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

Session 状态文件按 `(channel_kind, account_id)` 两级隔离：

```
~/.morphlink/sessions/<channel>/<account_id>.json
```

这是对现有"多账号隔离"设计（修复多账号共享 `morphlink_sessions.json` 导致重复投递的那次回归）的直接泛化。

### 3.5 进程模型

`main.rs` 瘦身为 channel registry + 配置驱动：

- 每个启用的通道起一个独立 tokio task；
- 所有通道共享同一个 `MorphzBridge` 客户端（内部已有 per-session 锁与 cursor 状态）；
- 单通道崩溃/掉线不影响其他通道；重连策略由各 Adapter 自行实现。

## 4. 能力差异与降级策略

各平台能力不对齐是常态，Envelope 层采用"尽力而为"语义：

| 能力 | 微信 | 企微 aibot | Telegram | Slack | Discord |
| --- | --- | --- | --- | --- | --- |
| typing 提示 | ✅（4s 心跳） | ❌ | ✅ chat action | ❌ | ✅ |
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

### 第二步：WeCom 作为首个 in-process SDK 通道

1. 以 crate 依赖方式集成 `wecom` / `wecom-transport`（替代当前 CLI 子进程调用）；
2. 下行发送：直接走 SDK 的 message aibot；
3. **待摸底**：企微上行收消息需要官方回调服务或轮询能力，aibot 目前只验证了下行发送——这块确认后再实现 `run_ingress`。

### 第三步：Telegram

长轮询最简单、文档最好、无合规风险，作为第二个通道验证抽象泛化能力。

### 后续

Discord / Slack / 飞书按优先级逐个补 Adapter，均落在同一 trait 上。

## 6. 待决问题（Open Questions）

1. 企微上行消息的正式机制：回调服务（需要公网入口）vs 轮询，需要实测确认；
2. 多通道并发后单 Morphz 实例的 Session 数量增长，delivery loop 是每通道一循环还是全局统一调度；
3. 跨通道的"同一个人"归一（Principal Linking）目前不在本设计范围内，但 Envelope 的 `(channel, user_id)` 二元组为它预留了空间；
4. 各平台消息长度上限与附件类型差异（如 Telegram 单条 4096 字符），分片策略放在 Adapter 还是核心层。

## 7. 验收标准

- 第一步完成后：`cargo fmt && cargo test` 全绿，微信通道行为与重构前完全一致（双账号、typing、媒体、并发消息）；
- 第二步完成后：企微机器人能收到 Morphz 的回复（SDK 直发，非 CLI），且与微信通道并行运行互不干扰；
- 任意通道掉线重启后，Session cursor 不丢、不重复投递。
