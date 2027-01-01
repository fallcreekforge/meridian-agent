use serde::{
   Deserialize,
   Serialize,
};
use uuid::Uuid;

/// Identifies a studio in Meridian.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct StudioId(String);

impl StudioId {
   pub fn new(value: impl Into<String>) -> Self {
      Self(value.into())
   }

   #[must_use]
   pub fn as_str(&self) -> &str {
      &self.0
   }
}

/// Identifies a registered Meridian Agent across restarts.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct AgentId(Uuid);

impl From<Uuid> for AgentId {
   fn from(value: Uuid) -> Self {
      Self(value)
   }
}

impl From<AgentId> for Uuid {
   fn from(value: AgentId) -> Self {
      value.0
   }
}

/// Identifies one persisted sync message across delivery attempts.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct MessageId(Uuid);

impl From<MessageId> for Uuid {
   fn from(value: MessageId) -> Self {
      value.0
   }
}

impl From<Uuid> for MessageId {
   fn from(value: Uuid) -> Self {
      Self(value)
   }
}

/// Identifies a game on an external platform.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct PlatformGameId(String);

impl PlatformGameId {
   pub fn new(value: impl Into<String>) -> Self {
      Self(value.into())
   }

   #[must_use]
   pub fn as_str(&self) -> &str {
      &self.0
   }
}
