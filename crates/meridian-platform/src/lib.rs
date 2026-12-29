//! Platform-neutral data collection inside the customer environment.

use std::{
   collections::HashSet,
   hash::BuildHasher,
};

pub use meridian_store::Platform;

pub mod meridian_cloud;
mod producer;
mod sender;
pub mod steam;

pub use producer::{
   Producer,
   ProducerContext,
   ProducerError,
};
pub use sender::{
   Sender,
   SenderContext,
   SenderError,
};

/// Constructs one producer per selected platform in unspecified order.
///
/// If any platform is unavailable, the entire selection fails.
pub fn create_sources(
   platforms: HashSet<Platform, impl BuildHasher>,
) -> Result<Vec<Box<dyn Producer>>, ProducerError> {
   platforms
      .into_iter()
      .map(|platform| {
         match platform {
            Platform::Steam => Err(ProducerError::CollectionUnavailable(platform)),
         }
      })
      .collect()
}
