//! Outbound Meridian Cloud delivery types for the customer runtime.

mod adapter;
mod client;

pub use adapter::{
   MeridianSender,
   MeridianSenderBuilder,
   create_sender,
};
pub use client::MeridianClient;
