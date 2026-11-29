//! Platform-neutral data collection inside the customer environment.

use async_trait::async_trait;
use meridian_credential_store::{
   CredentialStore,
   SecretString,
};
pub use meridian_store::{
   BatchProcessError,
   BatchProcessHandler,
   Dispatch,
   Platform,
   PlatformGame,
   PlatformGameId,
   SteamIngest,
};
use meridian_store::{
   Outbox,
   SqliteConnection,
};
use thiserror::Error;

pub mod steam;

pub use meridian_cloud::{
   MeridianClient,
   MeridianSender,
};
pub use steam::{
   SteamClient,
   SteamError,
   adapter::SteamSource,
   web_api::SteamWebApiClient,
};

/// Constructs producers for the platform selection.
///
/// Returns a typed error when collection is unavailable for a selected
/// platform.
pub fn create_sources(
   platforms: impl IntoIterator<Item = Platform>,
   _outbox: &Outbox,
) -> Result<Vec<Box<dyn Producer>>, ProducerError> {
   match platforms.into_iter().next() {
      Some(Platform::Steam) => Err(SteamError::CollectionUnavailable.into()),
      None => Ok(Vec::new()),
   }
}

#[derive(Debug, Error)]
pub enum ProducerError {
   #[error(transparent)]
   Steam(#[from] SteamError),
}

/// Resources the engine supplies for one producer poll.
pub struct ProducerContext<'a> {
   pub credential_store:  &'a dyn CredentialStore,
   /// Present when the producer requires a connection for ad-hoc SQL.
   pub ad_hoc_connection: Option<&'a mut SqliteConnection>,
}

/// Capabilities local synchronization requires from a platform integration.
#[async_trait]
pub trait Producer: Send + Sync {
   fn platform(&self) -> Platform;

   /// Indicates whether the engine should check out a connection for this poll.
   fn requires_ad_hoc_connection(&self) -> bool {
      false
   }

   async fn poll(&self, context: ProducerContext<'_>) -> Result<(), ProducerError>;
}

/// Resources supplied to one outbound delivery operation.
pub struct SenderContext<'a> {
   pub meridian_cloud_key: &'a SecretString,
}

#[derive(Debug, Error)]
pub enum SenderError {
   #[error("Outbox dispatch is unavailable.")]
   DispatchUnavailable,
}

/// Delivers messages from the local outbox to Meridian Cloud.
#[async_trait]
pub trait Sender: Send + Sync {
   /// Drains ready outbox messages and acknowledges successful deliveries.
   async fn flush(&self, context: SenderContext<'_>) -> Result<(), SenderError>;
}

pub mod meridian_cloud {
   use async_trait::async_trait;

   use super::{
      Dispatch,
      Sender,
      SenderContext,
      SenderError,
   };

   /// Identifies clients that can be injected into a Meridian Cloud sender.
   pub trait MeridianClient: Send + Sync {}

   /// Customer-side adapter for outbound deliveries to Meridian Cloud.
   pub struct MeridianSender {
      #[expect(dead_code)]
      client:   Box<dyn MeridianClient>,
      #[expect(dead_code)]
      dispatch: Box<dyn Dispatch>,
   }

   #[bon::bon]
   impl MeridianSender {
      /// Creates a sender with an injected client and outbox dispatch handle.
      #[builder(start_fn = builder)]
      #[must_use]
      pub fn new(client: Box<dyn MeridianClient>, dispatch: Box<dyn Dispatch>) -> Self {
         Self { client, dispatch }
      }
   }

   #[async_trait]
   impl Sender for MeridianSender {
      async fn flush(&self, _context: SenderContext<'_>) -> Result<(), SenderError> {
         Err(SenderError::DispatchUnavailable)
      }
   }
}
