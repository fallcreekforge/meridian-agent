//! Steam integration types for the customer environment.

use thiserror::Error;

pub mod adapter;
pub mod web_api;

#[expect(
   clippy::module_name_repetitions,
   reason = "Preserve the Steam-prefixed name re-exported at the crate root."
)]
#[derive(Debug, Error)]
pub enum SteamError {
   #[error("Steam collection is unavailable.")]
   CollectionUnavailable,
   #[error("Could not initialize the Steam HTTP client.")]
   ClientInitialization(#[source] reqwest::Error),
   #[error("Unrecognized game listed in configuration file")]
   UnrecognizedGame,
}

/// Identifies clients that can be injected into a Steam platform source.
#[expect(
   clippy::module_name_repetitions,
   reason = "Preserve the Steam-prefixed name re-exported at the crate root."
)]
pub trait SteamClient: Send + Sync {}
