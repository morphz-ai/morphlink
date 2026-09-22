//! Channel metadata registry and capability declarations.
//!
//! Runtime adapters are still implemented as concrete modules. This registry
//! centralizes stable identity, lifecycle, support boundary, and graceful
//! progress-delivery decisions without pretending the adapters already share a
//! common trait implementation.

/// A messaging channel currently exposed by the public SDK.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Channel {
    WeChat,
    WeCom,
    Telegram,
    Discord,
    Feishu,
    DingTalk,
}

/// Whether MorphLink can start the adapter today.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelAvailability {
    Implemented,
    Planned,
}

/// The integration boundary used (or intended) by the adapter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SupportTier {
    /// Vendor-supported bot, app, webhook, or messaging API.
    OfficialApi,
    /// A community-maintained client protocol or compatibility layer.
    CommunityProtocol,
}

/// Capabilities exposed by an implemented adapter, or targeted by a planned
/// adapter. Callers must check [`ChannelDescriptor::availability`] before
/// treating these fields as currently usable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChannelCapabilities {
    pub direct_messages: bool,
    pub group_messages: bool,
    pub threads: bool,
    pub typing: bool,
    pub message_edit: bool,
    pub native_streaming: bool,
    pub attachments: bool,
    pub rich_interactions: bool,
}

/// Platform-independent way to present progress when capabilities differ.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProgressDelivery {
    NativeStreaming,
    EditInPlace,
    TypingThenFinal,
    FinalOnly,
}

impl ChannelCapabilities {
    /// Choose the richest progress behavior the adapter can support, with a
    /// deterministic fallback rather than platform-specific branching.
    pub const fn progress_delivery(self) -> ProgressDelivery {
        if self.native_streaming {
            ProgressDelivery::NativeStreaming
        } else if self.message_edit {
            ProgressDelivery::EditInPlace
        } else if self.typing {
            ProgressDelivery::TypingThenFinal
        } else {
            ProgressDelivery::FinalOnly
        }
    }
}

/// Static metadata for one implemented or planned channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChannelDescriptor {
    /// Present only when the public SDK can start the adapter today.
    pub channel: Option<Channel>,
    pub name: &'static str,
    pub display_name: &'static str,
    pub accounts_title: &'static str,
    pub status_noun: &'static str,
    pub availability: ChannelAvailability,
    pub support_tier: SupportTier,
    pub capabilities: ChannelCapabilities,
}

const fn caps(
    direct_messages: bool,
    group_messages: bool,
    threads: bool,
    typing: bool,
    message_edit: bool,
    native_streaming: bool,
    attachments: bool,
    rich_interactions: bool,
) -> ChannelCapabilities {
    ChannelCapabilities {
        direct_messages,
        group_messages,
        threads,
        typing,
        message_edit,
        native_streaming,
        attachments,
        rich_interactions,
    }
}

/// All known channels. Planned entries are discoverable here but deliberately
/// have `channel: None`, so `Channel::parse` and the runtime cannot start them.
pub const CHANNEL_REGISTRY: &[ChannelDescriptor] = &[
    ChannelDescriptor {
        channel: Some(Channel::WeChat),
        name: "wechat",
        display_name: "WeChat",
        accounts_title: "Logged-in WeChat accounts:",
        status_noun: "account",
        availability: ChannelAvailability::Implemented,
        support_tier: SupportTier::CommunityProtocol,
        capabilities: caps(true, true, false, true, false, false, true, false),
    },
    ChannelDescriptor {
        channel: Some(Channel::WeCom),
        name: "wecom",
        display_name: "WeCom",
        accounts_title: "Logged-in WeCom accounts:",
        status_noun: "account",
        availability: ChannelAvailability::Implemented,
        support_tier: SupportTier::OfficialApi,
        capabilities: caps(true, true, false, false, false, true, true, true),
    },
    ChannelDescriptor {
        channel: Some(Channel::Telegram),
        name: "telegram",
        display_name: "Telegram",
        accounts_title: "Logged-in Telegram bots:",
        status_noun: "bot",
        availability: ChannelAvailability::Implemented,
        support_tier: SupportTier::OfficialApi,
        capabilities: caps(true, true, false, true, false, false, false, false),
    },
    ChannelDescriptor {
        channel: Some(Channel::Discord),
        name: "discord",
        display_name: "Discord",
        accounts_title: "Logged-in Discord bots:",
        status_noun: "bot",
        availability: ChannelAvailability::Implemented,
        support_tier: SupportTier::OfficialApi,
        capabilities: caps(true, true, false, true, false, false, false, false),
    },
    ChannelDescriptor {
        channel: Some(Channel::Feishu),
        name: "feishu",
        display_name: "Feishu",
        accounts_title: "Logged-in Feishu apps:",
        status_noun: "app",
        availability: ChannelAvailability::Implemented,
        support_tier: SupportTier::OfficialApi,
        capabilities: caps(true, true, false, false, false, true, false, true),
    },
    ChannelDescriptor {
        channel: Some(Channel::DingTalk),
        name: "dingtalk",
        display_name: "DingTalk",
        accounts_title: "Logged-in DingTalk apps:",
        status_noun: "app",
        availability: ChannelAvailability::Implemented,
        support_tier: SupportTier::OfficialApi,
        capabilities: caps(true, true, false, false, false, true, false, true),
    },
    ChannelDescriptor {
        channel: None,
        name: "qqbot",
        display_name: "QQ Official Bot",
        accounts_title: "Configured QQ Official bots:",
        status_noun: "bot",
        availability: ChannelAvailability::Planned,
        support_tier: SupportTier::OfficialApi,
        capabilities: caps(true, true, false, false, false, false, true, true),
    },
    ChannelDescriptor {
        channel: None,
        name: "line",
        display_name: "LINE",
        accounts_title: "Configured LINE apps:",
        status_noun: "app",
        availability: ChannelAvailability::Planned,
        support_tier: SupportTier::OfficialApi,
        capabilities: caps(true, true, false, false, false, false, true, true),
    },
    ChannelDescriptor {
        channel: None,
        name: "slack",
        display_name: "Slack",
        accounts_title: "Configured Slack apps:",
        status_noun: "app",
        availability: ChannelAvailability::Planned,
        support_tier: SupportTier::OfficialApi,
        capabilities: caps(true, true, true, false, true, false, true, true),
    },
];

pub fn descriptor_by_name(name: &str) -> Option<&'static ChannelDescriptor> {
    CHANNEL_REGISTRY.iter().find(|entry| entry.name == name)
}

pub fn descriptor_for(channel: Channel) -> &'static ChannelDescriptor {
    CHANNEL_REGISTRY
        .iter()
        .find(|entry| entry.channel == Some(channel))
        .expect("every SDK Channel must have a registry descriptor")
}

impl Channel {
    /// Every implemented channel, in display order.
    pub const ALL: [Channel; 6] = [
        Channel::WeChat,
        Channel::WeCom,
        Channel::Telegram,
        Channel::Discord,
        Channel::Feishu,
        Channel::DingTalk,
    ];

    pub fn descriptor(self) -> &'static ChannelDescriptor {
        descriptor_for(self)
    }

    pub fn name(self) -> &'static str {
        self.descriptor().name
    }

    /// Parse only channels that are implemented and startable today. Planned
    /// entries remain discoverable through [`descriptor_by_name`].
    pub fn parse(name: &str) -> Option<Self> {
        descriptor_by_name(name).and_then(|entry| entry.channel)
    }

    pub fn accounts_title(self) -> &'static str {
        self.descriptor().accounts_title
    }

    pub fn status_noun(self) -> &'static str {
        self.descriptor().status_noun
    }

    pub fn capabilities(self) -> ChannelCapabilities {
        self.descriptor().capabilities
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn registry_names_are_unique() {
        let mut names = HashSet::new();
        for entry in CHANNEL_REGISTRY {
            assert!(
                names.insert(entry.name),
                "duplicate channel name: {}",
                entry.name
            );
        }
    }

    #[test]
    fn implemented_channels_round_trip_through_parser() {
        for channel in Channel::ALL {
            assert_eq!(Channel::parse(channel.name()), Some(channel));
            assert_eq!(
                channel.descriptor().availability,
                ChannelAvailability::Implemented
            );
        }
        assert_eq!(Channel::parse("unknown"), None);
    }

    #[test]
    fn discord_remains_implemented() {
        let discord = descriptor_by_name("discord").unwrap();
        assert_eq!(discord.channel, Some(Channel::Discord));
        assert_eq!(discord.availability, ChannelAvailability::Implemented);
    }

    #[test]
    fn qq_line_and_slack_are_planned_not_startable() {
        for name in ["qqbot", "line", "slack"] {
            let entry = descriptor_by_name(name).unwrap();
            assert_eq!(entry.availability, ChannelAvailability::Planned);
            assert_eq!(entry.channel, None);
            assert_eq!(Channel::parse(name), None);
        }
    }

    #[test]
    fn progress_delivery_degrades_by_capability() {
        assert_eq!(
            caps(false, false, false, true, true, true, false, false).progress_delivery(),
            ProgressDelivery::NativeStreaming
        );
        assert_eq!(
            caps(false, false, false, true, true, false, false, false).progress_delivery(),
            ProgressDelivery::EditInPlace
        );
        assert_eq!(
            caps(false, false, false, true, false, false, false, false).progress_delivery(),
            ProgressDelivery::TypingThenFinal
        );
        assert_eq!(
            caps(false, false, false, false, false, false, false, false).progress_delivery(),
            ProgressDelivery::FinalOnly
        );
    }
}
