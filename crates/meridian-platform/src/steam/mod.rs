//! Steam integration types for the customer environment.

#![expect(
   clippy::module_name_repetitions,
   reason = "The Steam prefix distinguishes these types when imported directly."
)]

mod adapter;
mod client;
pub mod sales;

pub use adapter::{
   DestinationWatermarkError,
   SteamDestination,
   SteamError,
   SteamSource,
   SteamSourceBuilder,
};
pub use client::{
   ChangedDates,
   SteamClient,
   SteamClientError,
   SteamWebApiClient,
};
