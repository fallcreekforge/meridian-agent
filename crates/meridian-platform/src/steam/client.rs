use std::time::Duration;

use async_trait::async_trait;
use meridian_credential_store::{
   ExposeSecret as _,
   SecretString,
};
use reqwest::{
   Client,
   Method,
   Request,
   StatusCode,
   Url,
   header::HeaderValue,
   redirect,
};
use serde::Deserialize;
use thiserror::Error;

use super::adapter::SteamError;

const CHANGED_DATES: &str =
   "https://partner.steam-api.com/IPartnerFinancialsService/GetChangedDatesForPartner/v001/";

#[derive(Debug, Eq, PartialEq)]
pub struct ChangedDates {
   pub dates:                Vec<String>,
   pub result_highwatermark: u64,
}

#[derive(Debug, Error)]
pub enum SteamClientError {
   #[error("Steam financial authentication failed.")]
   Authentication,
   #[error("Steam financial reporting is unavailable.")]
   Unavailable,
   #[error("Steam rejected the changed dates request.")]
   Rejected,
   #[error("Steam returned an invalid changed dates response.")]
   InvalidResponse,
}

#[async_trait]
pub trait SteamClient: Send + Sync {
   async fn get_changed_dates_for_partner(
      &self,
      key: &SecretString,
      highwatermark: u64,
   ) -> Result<ChangedDates, SteamClientError>;
}

pub struct SteamWebApiClient {
   http_client: Client,
}

impl SteamWebApiClient {
   /// Never forward the financial key to a redirect target.
   pub fn new() -> Result<Self, SteamError> {
      let http_client = Client::builder()
         .redirect(redirect::Policy::none())
         .timeout(Duration::from_secs(30))
         .build()
         .map_err(SteamError::ClientInitialization)?;
      Ok(Self { http_client })
   }
}

fn changed_dates_request(
   key: &SecretString,
   highwatermark: u64,
) -> Result<Request, SteamClientError> {
   let mut url = Url::parse(CHANGED_DATES).map_err(|_| SteamClientError::Rejected)?;
   url.query_pairs_mut()
      .append_pair("highwatermark", &highwatermark.to_string())
      .append_pair("include_view_grants", "false");
   let mut header =
      HeaderValue::from_str(key.expose_secret()).map_err(|_| SteamClientError::Authentication)?;
   header.set_sensitive(true);
   let mut request = Request::new(Method::GET, url);
   request.headers_mut().insert("x-webapi-key", header);
   Ok(request)
}

#[async_trait]
impl SteamClient for SteamWebApiClient {
   async fn get_changed_dates_for_partner(
      &self,
      key: &SecretString,
      highwatermark: u64,
   ) -> Result<ChangedDates, SteamClientError> {
      let request = changed_dates_request(key, highwatermark)?;
      let response = self
         .http_client
         .execute(request)
         .await
         .map_err(|_| SteamClientError::Unavailable)?;
      decode_changed_dates(response, highwatermark).await
   }
}

#[derive(Deserialize)]
struct GetChangedDatesForPartnerResponse {
   response: ChangedDatesPayload,
}

#[derive(Deserialize)]
struct ChangedDatesPayload {
   dates:                Option<Vec<String>>,
   result_highwatermark: String,
}

async fn decode_changed_dates(
   response: reqwest::Response,
   requested: u64,
) -> Result<ChangedDates, SteamClientError> {
   let status = response.status();
   if !status.is_success() {
      return Err(match status {
         StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => SteamClientError::Authentication,
         StatusCode::TOO_MANY_REQUESTS => SteamClientError::Unavailable,
         _ if status.is_server_error() => SteamClientError::Unavailable,
         _ => SteamClientError::Rejected,
      });
   }
   let changes = response
      .json::<GetChangedDatesForPartnerResponse>()
      .await
      .map_err(|_| SteamClientError::InvalidResponse)?
      .response;
   let result_highwatermark = changes
      .result_highwatermark
      .parse()
      .map_err(|_| SteamClientError::InvalidResponse)?;
   // An omitted list is unambiguous only when Steam confirms no change.
   let dates = match changes.dates {
      Some(dates) => dates,
      None if result_highwatermark == requested => Vec::new(),
      None => return Err(SteamClientError::InvalidResponse),
   };
   Ok(ChangedDates {
      dates,
      result_highwatermark,
   })
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn financial_key_stays_out_of_the_url_and_debug_output() {
      let request = changed_dates_request(&SecretString::from("SYNTHETIC_KEY"), u64::MAX).unwrap();
      assert_eq!(request.method(), reqwest::Method::GET);
      assert_eq!(
         request.url().as_str(),
         format!(
            "{CHANGED_DATES}?highwatermark={}&include_view_grants=false",
            u64::MAX
         )
      );
      assert!(request.headers()["x-webapi-key"].is_sensitive());
      assert_eq!(request.headers()["x-webapi-key"], "SYNTHETIC_KEY");
      assert!(!format!("{request:?}").contains("SYNTHETIC_KEY"));
   }

   #[tokio::test]
   async fn reads_partner_changes_without_converting_dates_or_truncating_ids() {
      let response = http::Response::new(
         r#"{"response":{"dates":["2025/04/28","2025/05/04","2025/05/05","2025/05/06","2025/05/07","2025/05/08"],"result_highwatermark":"1841518117865"}}"#,
      );
      let changes = decode_changed_dates(response.into(), 0).await.unwrap();
      assert_eq!(changes.dates, [
         "2025/04/28",
         "2025/05/04",
         "2025/05/05",
         "2025/05/06",
         "2025/05/07",
         "2025/05/08"
      ]);
      assert_eq!(changes.result_highwatermark, 1_841_518_117_865);
      let response =
         http::Response::new(r#"{"response":{"result_highwatermark":"18446744073709551615"}}"#);
      let changes = decode_changed_dates(response.into(), u64::MAX)
         .await
         .unwrap();
      assert_eq!(changes.result_highwatermark, u64::MAX);
      assert!(changes.dates.is_empty());
   }

   #[tokio::test]
   async fn errors_and_incomplete_responses_cannot_become_empty_successes() {
      for body in [
         "SYNTHETIC_INVALID_BODY",
         r#"{"response":{"dates":[]}}"#,
         r#"{"response":{"dates":[],"result_highwatermark":"18446744073709551616"}}"#,
         r#"{"response":{"result_highwatermark":"10"}}"#,
      ] {
         assert!(matches!(
            decode_changed_dates(http::Response::new(body).into(), 0).await,
            Err(SteamClientError::InvalidResponse)
         ));
      }
      for status in [302_u16, 403, 429, 503] {
         let response = http::Response::builder()
            .status(status)
            .body(r#"{"response":{"dates":[],"result_highwatermark":"0"}}"#)
            .unwrap();
         decode_changed_dates(response.into(), 0).await.unwrap_err();
      }
   }
}
