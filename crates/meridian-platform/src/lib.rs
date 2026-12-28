//! Platform-neutral data collection inside the customer environment.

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

/// Constructs producers for the platform selection.
///
/// Returns a typed error when collection is unavailable for a selected
/// platform.
pub fn create_sources(
   platforms: impl IntoIterator<Item = Platform>,
) -> Result<Vec<Box<dyn Producer>>, ProducerError> {
   match platforms.into_iter().next() {
      Some(Platform::Steam) => Ok(vec![steam::create_source()?]),
      None => Ok(Vec::new()),
   }
}
