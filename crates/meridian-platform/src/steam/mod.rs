//! Steam integration types for the customer environment.

#![expect(
   clippy::module_name_repetitions,
   reason = "The Steam prefix distinguishes these types when imported directly."
)]

use thiserror::Error;

mod adapter;
mod web_api;

pub use adapter::{
   SteamSource,
   SteamSourceBuilder,
};
pub use web_api::{
   SteamWebApiClient,
   SteamWebApiClientBuilder,
};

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
pub trait SteamClient: Send + Sync {}
