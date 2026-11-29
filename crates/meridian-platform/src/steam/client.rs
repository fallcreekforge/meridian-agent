use reqwest::Client;

/// Identifies clients that can be injected into a Steam platform source.
pub trait SteamClient: Send + Sync {}

pub struct SteamWebApiClient {
   pub http_client: Client,
}

#[bon::bon]
impl SteamWebApiClient {
   #[builder(start_fn = builder)]
   #[must_use]
   pub fn new(http_client: Client) -> Self {
      Self { http_client }
   }
}

impl SteamClient for SteamWebApiClient {}
