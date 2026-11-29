//! Outbound Meridian Cloud delivery types for the customer runtime.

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
