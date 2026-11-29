//! Outbound Meridian Cloud delivery types for the customer runtime.

mod adapter;
mod client;

pub use adapter::{
   MeridianSender,
   MeridianSenderBuilder,
};
pub use client::MeridianClient;
use client::UnavailableMeridianClient;

use crate::Sender;

/// Creates the Meridian Cloud sender for the agent runtime.
#[must_use]
pub fn create_sender() -> Box<dyn Sender> {
   Box::new(
      MeridianSender::builder()
         .client(Box::new(UnavailableMeridianClient))
         .build(),
   )
}
