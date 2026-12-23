use crate::Client;
use crate::errors::{Error, Result};

const NOT_BOT_API: &str = "the bot's settings need a client in Bot API mode (ClientBuilder::bot_api)";

/// Request built by [`Client::set_my_settings`].
#[must_use = "a request does nothing until it is awaited"]
pub struct SetMySettings<'a> {
    #[cfg_attr(not(feature = "bot-api"), allow(dead_code))]
    client: &'a Client,
    settings: Settings,
}

/// The settings to change, named as the Bot API names them; `None` leaves one as it is.
#[derive(Default)]
// Without the feature there is no Bot API to send them to.
#[cfg_attr(not(feature = "bot-api"), allow(dead_code))]
struct Settings {
    supports_inline_queries: Option<bool>,
    inline_query_placeholder: Option<String>,
    needs_inline_query_location: Option<bool>,
    inline_feedback_share_denominator: Option<i64>,
    can_join_groups: Option<bool>,
    can_read_all_group_messages: Option<bool>,
    can_connect_to_business: Option<bool>,
    can_manage_bots: Option<bool>,
    supports_guest_queries: Option<bool>,
    supports_join_request_queries: Option<bool>,
    has_topics_enabled: Option<bool>,
    allows_users_to_create_topics: Option<bool>,
    has_topic_sidebar: Option<bool>,
    can_communicate_with_bots: Option<bool>,
    callback_query_mode: Option<String>,
}

impl Client {
    /// Changes this bot's settings, the ones @BotFather also has: inline mode, groups, privacy mode, topics and
    /// more. Only the settings called on the request change; the others stay as they are.
    ///
    /// Bot API mode only (`ClientBuilder::bot_api`, feature `bot-api`): Telegram has no MTProto call for it, so any
    /// other client gets `Error::InvalidArgument` and nothing is sent.
    ///
    /// ```no_run
    /// # async fn f(client: &vaegram::Client) -> vaegram::Result<()> {
    /// client.set_my_settings().supports_inline_queries(true).can_join_groups(false).await?;
    /// # Ok(()) }
    /// ```
    pub fn set_my_settings(&self) -> SetMySettings<'_> {
        SetMySettings { client: self, settings: Settings::default() }
    }
}

impl SetMySettings<'_> {
    /// Turns inline mode on or off.
    /// Unchanged unless called.
    pub fn supports_inline_queries(mut self, on: bool) -> Self {
        self.settings.supports_inline_queries = Some(on);
        self
    }

    /// The placeholder shown in the input field after the bot's username in inline mode; an empty one brings back
    /// the default.
    /// Unchanged unless called.
    pub fn inline_query_placeholder(mut self, placeholder: impl Into<String>) -> Self {
        self.settings.inline_query_placeholder = Some(placeholder.into());
        self
    }

    /// Whether every inline query asks for the user's location.
    /// Unchanged unless called.
    pub fn needs_inline_query_location(mut self, on: bool) -> Self {
        self.settings.needs_inline_query_location = Some(on);
        self
    }

    /// How many of the chosen inline results the bot is told of: 1 out of this many, which must be 1, 10, 100 or
    /// 1000; 0 stops them.
    /// Unchanged unless called.
    pub fn inline_feedback_share_denominator(mut self, denominator: i64) -> Self {
        self.settings.inline_feedback_share_denominator = Some(denominator);
        self
    }

    /// Whether the bot can be added to groups.
    /// Unchanged unless called.
    pub fn can_join_groups(mut self, on: bool) -> Self {
        self.settings.can_join_groups = Some(on);
        self
    }

    /// Whether the bot gets every message of its groups: `true` turns its privacy mode off, `false` turns it on.
    /// Unchanged unless called.
    pub fn can_read_all_group_messages(mut self, on: bool) -> Self {
        self.settings.can_read_all_group_messages = Some(on);
        self
    }

    /// Whether users can connect the bot to their accounts to manage them.
    /// Unchanged unless called.
    pub fn can_connect_to_business(mut self, on: bool) -> Self {
        self.settings.can_connect_to_business = Some(on);
        self
    }

    /// Whether other bots can be created that this bot controls.
    /// Unchanged unless called.
    pub fn can_manage_bots(mut self, on: bool) -> Self {
        self.settings.can_manage_bots = Some(on);
        self
    }

    /// Whether the bot takes guest queries, from chats it isn't a member of.
    /// Unchanged unless called.
    pub fn supports_guest_queries(mut self, on: bool) -> Self {
        self.settings.supports_guest_queries = Some(on);
        self
    }

    /// Whether the bot can be assigned to process join requests.
    /// Unchanged unless called.
    pub fn supports_join_request_queries(mut self, on: bool) -> Self {
        self.settings.supports_join_request_queries = Some(on);
        self
    }

    /// Turns topics in private chats with the bot on or off.
    /// Unchanged unless called.
    pub fn has_topics_enabled(mut self, on: bool) -> Self {
        self.settings.has_topics_enabled = Some(on);
        self
    }

    /// Whether users can create and delete topics in private chats with the bot.
    /// Unchanged unless called.
    pub fn allows_users_to_create_topics(mut self, on: bool) -> Self {
        self.settings.allows_users_to_create_topics = Some(on);
        self
    }

    /// Whether topics in private chats with the bot show in a sidebar.
    /// Unchanged unless called.
    pub fn has_topic_sidebar(mut self, on: bool) -> Self {
        self.settings.has_topic_sidebar = Some(on);
        self
    }

    /// Whether the bot can talk to other bots, in groups, private chats and through business accounts.
    /// Unchanged unless called.
    pub fn can_communicate_with_bots(mut self, on: bool) -> Self {
        self.settings.can_communicate_with_bots = Some(on);
        self
    }

    /// How a callback query from a button on the bot's own message names that message: `"default"` always by the
    /// message itself, `"auto"` by its inline message id when the bot can't access the message, `"inline"` always by
    /// its inline message id.
    /// Unchanged unless called.
    pub fn callback_query_mode(mut self, mode: impl Into<String>) -> Self {
        self.settings.callback_query_mode = Some(mode.into());
        self
    }

    async fn send(self) -> Result<()> {
        #[cfg(feature = "bot-api")]
        if let Some(bot) = self.client.0.bot_api.as_deref() {
            let settings = self.settings;
            let request = crate::bot_api::raw::methods::SetMySettings {
                supports_inline_queries: settings.supports_inline_queries,
                inline_query_placeholder: settings.inline_query_placeholder,
                needs_inline_query_location: settings.needs_inline_query_location,
                inline_feedback_share_denominator: settings.inline_feedback_share_denominator,
                can_join_groups: settings.can_join_groups,
                can_read_all_group_messages: settings.can_read_all_group_messages,
                can_connect_to_business: settings.can_connect_to_business,
                can_manage_bots: settings.can_manage_bots,
                supports_guest_queries: settings.supports_guest_queries,
                supports_join_request_queries: settings.supports_join_request_queries,
                has_topics_enabled: settings.has_topics_enabled,
                allows_users_to_create_topics: settings.allows_users_to_create_topics,
                has_topic_sidebar: settings.has_topic_sidebar,
                can_communicate_with_bots: settings.can_communicate_with_bots,
                callback_query_mode: settings.callback_query_mode,
            };
            return crate::methods::accepted(bot.api.invoke(&request).await?);
        }
        Err(Error::InvalidArgument(NOT_BOT_API))
    }
}

into_future!(SetMySettings, ());

#[cfg(test)]
mod tests {
    use crate::Client;
    use crate::errors::Error;

    #[tokio::test]
    async fn an_mtproto_client_gets_a_clear_error_and_sends_nothing() {
        let (client, mut rx) = Client::recording_raw();
        let refused = client.set_my_settings().can_join_groups(false).await;
        assert!(matches!(refused, Err(Error::InvalidArgument(_))), "{refused:?}");
        assert!(rx.try_recv().is_err());
    }

    #[cfg(feature = "bot-api")]
    #[tokio::test]
    async fn only_the_settings_called_go_out_under_their_bot_api_names() {
        use serde_json::json;

        use crate::bot_api::test_api::{TestApi, ok};

        let me = json!({ "id": 99, "is_bot": true, "first_name": "Bot" });
        let mut api = TestApi::start(vec![ok(me), ok(json!(true)), ok(json!(true))]).await;
        let builder = Client::builder("set_my_settings", 1, "hash").bot_api("1:token").bot_api_url(&api.url);
        let client = builder.start().await.unwrap();
        assert_eq!(api.call().await.0, "getMe");

        client.set_my_settings().can_join_groups(false).await.unwrap();
        assert_eq!(api.call().await, ("setMySettings".to_owned(), json!({ "can_join_groups": false })));

        // One value for a flag and the other for the next, so two that were swapped show.
        client
            .set_my_settings()
            .supports_inline_queries(true)
            .inline_query_placeholder("Search")
            .needs_inline_query_location(false)
            .inline_feedback_share_denominator(100)
            .can_join_groups(true)
            .can_read_all_group_messages(false)
            .can_connect_to_business(true)
            .can_manage_bots(false)
            .supports_guest_queries(true)
            .supports_join_request_queries(false)
            .has_topics_enabled(true)
            .allows_users_to_create_topics(false)
            .has_topic_sidebar(true)
            .can_communicate_with_bots(false)
            .callback_query_mode("auto")
            .await
            .unwrap();
        let expected = json!({
            "supports_inline_queries": true,
            "inline_query_placeholder": "Search",
            "needs_inline_query_location": false,
            "inline_feedback_share_denominator": 100,
            "can_join_groups": true,
            "can_read_all_group_messages": false,
            "can_connect_to_business": true,
            "can_manage_bots": false,
            "supports_guest_queries": true,
            "supports_join_request_queries": false,
            "has_topics_enabled": true,
            "allows_users_to_create_topics": false,
            "has_topic_sidebar": true,
            "can_communicate_with_bots": false,
            "callback_query_mode": "auto",
        });
        assert_eq!(api.call().await, ("setMySettings".to_owned(), expected));
    }
}
