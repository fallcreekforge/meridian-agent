use async_trait::async_trait;
use meridian_store::Dispatch;

use super::client::{
   MeridianClient,
   UnavailableMeridianClient,
};
use crate::{
   Sender,
   SenderContext,
   SenderError,
};

/// Creates the Meridian Cloud sender for the agent runtime.
#[must_use]
pub fn create_sender() -> Box<dyn Sender> {
   Box::new(
      MeridianSender::builder()
         .client(Box::new(UnavailableMeridianClient))
         .build(),
   )
}

/// Customer-side adapter for outbound deliveries to Meridian Cloud.
pub struct MeridianSender {
   #[expect(dead_code)]
   client:   Box<dyn MeridianClient>,
   #[expect(dead_code)]
   dispatch: Dispatch,
}

#[bon::bon]
impl MeridianSender {
   /// Creates a sender with an injected client and outbox dispatch handle.
   #[builder(start_fn = builder)]
   #[must_use]
   pub fn new(
      client: Box<dyn MeridianClient>,
      #[builder(default = Dispatch)] dispatch: Dispatch,
   ) -> Self {
      Self { client, dispatch }
   }
}

#[async_trait]
impl Sender for MeridianSender {
   async fn flush(&self, _context: SenderContext<'_>) -> Result<(), SenderError> {
      Err(SenderError::DispatchUnavailable)
   }
}
