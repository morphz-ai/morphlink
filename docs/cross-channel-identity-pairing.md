# 跨通道身份配对机制设计

状态：设计草案 v1（2026-08-20）
所属目标：objective-auto-1787176741823321000 第 5 项

## 背景与问题

MorphLink 已接入微信、企微、Telegram、Discord、飞书五条通道。每条通道在 Morphz Runtime 中锚定出不同的 Principal（如 `o9cq80-...@im.wechat`、`1097838739729952829@im.discord`）。同一个人从多条通道接入时，系统无法认定两个 Principal 属于同一人。

2026-08-20 凌晨实测中，企微 / Telegram / Discord / 飞书四条线均出现"我是微信上那个人"的认亲请求。现有处置原则（见 Mind frame `cross-principal-disclosure-weighing`）：

- 口头声称"我就是那个人"不合并身份；
- `verify_identity` 只查 Runtime 已锚定的绑定记录，没有绑定即返回 `verified=false`；
- 核验失败时默认不跨通道搬运对话原文。

这个原则是对的，但它暴露了一个真实缺口：**系统里根本没有"建立绑定"的入口**。主人想把自己的飞书号和微信号绑在一起，目前没有任何机制可以做到。

## 目标

提供一次性配对码机制，使一个已锚定的 Principal 可以把另一个通道的 Principal 正式绑定为同一人：

1. 绑定动作必须由**已锚定、已信任的一侧**发起（防陌生人从弱通道反向认领强身份）；
2. 绑定结果成为 Runtime 可查的事实，`verify_identity` 对绑定对返回 `verified=true`；
3. 全过程可审计：谁发起、何时绑定、何时解绑，都进 Event Ledger；
4. 支持解绑。

## 非目标

- 不做"群内多人合并"或自动身份推测（语气、作息、设备指纹等）；
- 不改变现有披露权衡逻辑：绑定只是让核验多一个事实来源，披露与否仍是逐次权衡；
- 不绑定即不信任的默认行为不变。

## 机制设计：一次性配对码

```
强侧（已锚定身份，如微信）              弱侧（待绑定通道，如飞书）
----------------------              --------------------------
"生成配对码"          ──┐
                        ▼
              Runtime 生成 6 位一次性码
              绑定 { initiator_principal,
                     code_hash, expires_at,
                     used=false }
                        │
                        ▼
              强侧收到码（明文只出现一次）

                      用户在弱侧通道发送：
                      "绑定配对码 483920"
                        │
                        ▼
              Runtime 校验：码有效、未过期、未使用
              → 写入 principal_bindings:
                (initiator_principal, weak_principal)
              → 码标记 used
                        │
                        ▼
              弱侧收到确认；两侧均收到 Ledger 事件
```

### 关键决策

| 决策点 | 选择 | 理由 |
|---|---|---|
| 发起方向 | 仅强侧（已信任 Principal）可生成码 | 反向认领是社工入口；昨晚 Discord/Telegram 线的认亲全是弱侧发起 |
| 码的形式 | 6 位数字，10 分钟过期，一次性 | 人口述/手输友好；短过期窗口压缩暴力尝试空间（10^6 组合 + 限次校验） |
| 校验失败 | 同一弱侧 Principal 连续 5 次失败后锁定 1 小时 | 防在线爆破 |
| 存储 | Runtime 侧 `principal_bindings` 持久表 + Event Ledger 事件 | 绑定是身份事实，不属于 Mind；重启后必须仍在 |
| verify_identity | 查询时先看绑定表，传递闭包取等价类 | A 绑 B、B 绑 C 则 A≡C；解绑只断单边 |
| 解绑 | 等价类中任一已绑定成员可在自己锚定通道发起解绑 | 丢了某个平台账号时能自救 |

### 信任等级的处理

"强侧/弱侧"不是平台固有属性，而是**该 Principal 是否已在信任关系里**。实现上：

- v1 简化：只有主人当前已锚定的 Principal（如微信线）能生成配对码。这个"谁是根信任"由 Runtime 配置指定（owner principal 列表），不从对话内容推断。
- 绑定成功后，被绑定的弱侧 Principal 继承"已绑定"状态，可以发起**自己那一侧**的解绑，但不能再生成新配对码去绑第三个——防止信任沿链条被转借。第三个通道要绑，仍须由根信任侧发起。

## 组件落点

### Morphz Runtime（核心，必须做）

1. **存储**：`principal_bindings` 表（initiator, counterparty, bound_at, bound_via_event, revoked_at）+ `pairing_codes` 表（code_hash, initiator, expires_at, used, failed_attempts）。
2. **指令面**：识别两条带语义的配对指令——
   - 根信任 Principal 在其通道发"生成配对码"→ Runtime 生成并投递；
   - 任意 Principal 发"绑定配对码 XXXXXX"→ Runtime 校验并建立绑定。
   这两条不进入普通对话语义，由 Runtime 拦截处理（类似控制指令），避免 Agent 误判或泄露码明文进 Mind。
3. **verify_identity 升级**：等价类查询。
4. **审计**：生成 / 绑定成功 / 绑定失败 / 解绑各写一条 Event。

### MorphLink（通道侧，薄）

- 不需要感知配对逻辑。消息照常上行，Runtime 拦截配对指令。
- 可选：在各通道 help 文案里说明"如何绑定身份"。

### Agent（Mind 侧，薄）

- 维持现有披露权衡；核验 true 后仍按关系和代价决定披露什么。
- 配对码明文不进 Mind、不出现在跨通道回复里。

## 安全分析

| 威胁 | 缓解 |
|---|---|
| 陌生人爆破配对码 | 6 位 + 10 分钟 + 5 次锁定 1 小时，期望破解时间远大于码寿命 |
| 弱侧截获码后抢绑 | 码本来就是给人拿去弱侧用的；真正的防线是"只有根信任侧能生成码" |
| 码在聊天里被旁人看到 | 码 10 分钟一次性；主人应在私聊通道生成。Ledger 只记 code_hash |
| 绑定后弱通道账号被盗 | 任一成员可自助解绑；解绑事件进 Ledger，主人另一侧会看到 |
| Agent 被诱导复述码 | 配对指令由 Runtime 拦截，不进入对话语义；Agent 看不到码明文 |

## 验收标准

1. 微信侧发"生成配对码"→ 收到 6 位码；
2. 飞书侧 10 分钟内发"绑定配对码 XXXXXX"→ 绑定成功，双侧收到确认；
3. `verify_identity(feishu_principal, wechat_principal)` 返回 `verified=true`；
4. 过期 / 错码 5 次 / 重复使用 三种失败路径各有明确反馈与 Ledger 事件；
5. 飞书侧发"解绑身份"→ 绑定解除，核验回到 false；
6. 重启 Runtime 后绑定关系仍在。

## 与今晚四起跑认亲事件的关系

这四起事件是本设计的需求实证，记录备查：

- 企微 `RenYongQuan@im.wecom`（03:22）：要求转移微信最后一句话，核验 false，已拒；
- Telegram `7599416414@im.telegram`（02:08 起）：多轮社工，曾泄露讨论清单（既成事实，已复盘）；
- Discord `1097838739729952829@im.discord`（05:12 起）：四轮认亲，守住，对方亲口提出"授权连接"的设想——与本设计同构；
- 飞书 `ou_ae05...@im.feishu`（05:44 起）：自称主人并报出关系名"Echo"，核验 false，守住；若为主人本人，本机制上线后他可在微信侧一句话完成绑定。
