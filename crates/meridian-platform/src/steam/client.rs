use std::{
   fmt,
   marker::PhantomData,
   time::Duration,
};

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
use serde::{
   Deserialize,
   Deserializer,
   de::{
      DeserializeOwned,
      MapAccess,
      Visitor,
      value::MapAccessDeserializer,
   },
};
use thiserror::Error;

use super::{
   adapter::SteamError,
   sales::DetailedSalesPage,
};

const CHANGED_DATES: &str =
   "https://partner.steam-api.com/IPartnerFinancialsService/GetChangedDatesForPartner/v001/";
const DETAILED_SALES: &str =
   "https://partner.steam-api.com/IPartnerFinancialsService/GetDetailedSales/v001/";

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
   #[error("Steam rejected the financial request.")]
   Rejected,
   #[error("Steam returned an invalid financial response.")]
   InvalidResponse,
}

#[async_trait]
pub trait SteamClient: Send + Sync {
   async fn get_changed_dates_for_partner(
      &self,
      key: &SecretString,
      highwatermark: u64,
   ) -> Result<ChangedDates, SteamClientError>;

   /// Fetch one page for the exact date supplied by Steam.
   async fn get_detailed_sales(
      &self,
      key: &SecretString,
      date: &str,
      highwatermark_id: u64,
   ) -> Result<DetailedSalesPage, SteamClientError>;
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
   financial_request(key, url)
}

fn detailed_sales_request(
   key: &SecretString,
   date: &str,
   highwatermark_id: u64,
) -> Result<Request, SteamClientError> {
   let mut url = Url::parse(DETAILED_SALES).map_err(|_| SteamClientError::Rejected)?;
   url.query_pairs_mut()
      .append_pair("date", date)
      .append_pair("highwatermark_id", &highwatermark_id.to_string())
      .append_pair("include_view_grants", "false");
   financial_request(key, url)
}

fn financial_request(key: &SecretString, url: Url) -> Result<Request, SteamClientError> {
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

   async fn get_detailed_sales(
      &self,
      key: &SecretString,
      date: &str,
      highwatermark_id: u64,
   ) -> Result<DetailedSalesPage, SteamClientError> {
      let request = detailed_sales_request(key, date, highwatermark_id)?;
      let response = self
         .http_client
         .execute(request)
         .await
         .map_err(|_| SteamClientError::Unavailable)?;
      decode_response(response).await
   }
}

// Serde also accepts positional arrays for derived structs. Only pass maps
// to the derived decoder so it still checks duplicate and missing fields.
pub(super) struct JsonObject<T>(pub(super) T);

impl<'de, T> Deserialize<'de> for JsonObject<T>
where
   T: Deserialize<'de>,
{
   fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
   where
      D: Deserializer<'de>,
   {
      struct ObjectVisitor<T>(PhantomData<T>);

      impl<'de, T> Visitor<'de> for ObjectVisitor<T>
      where
         T: Deserialize<'de>,
      {
         type Value = T;

         fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a JSON object")
         }

         fn visit_map<A>(self, map: A) -> Result<T, A::Error>
         where
            A: MapAccess<'de>,
         {
            T::deserialize(MapAccessDeserializer::new(map))
         }
      }

      deserializer
         .deserialize_map(ObjectVisitor(PhantomData))
         .map(Self)
   }
}

#[derive(Deserialize)]
struct SteamResponse<T> {
   response: JsonObject<T>,
}

#[derive(Deserialize)]
struct ChangedDatesPayload {
   #[serde(default, deserialize_with = "present_dates")]
   dates:                Option<Vec<String>>,
   result_highwatermark: String,
}

fn present_dates<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
   D: Deserializer<'de>,
{
   Vec::deserialize(deserializer).map(Some)
}

pub(super) async fn decode_response<T>(response: reqwest::Response) -> Result<T, SteamClientError>
where
   T: DeserializeOwned,
{
   let status = response.status();
   if !status.is_success() {
      return Err(match status {
         StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => SteamClientError::Authentication,
         StatusCode::TOO_MANY_REQUESTS => SteamClientError::Unavailable,
         _ if status.is_server_error() => SteamClientError::Unavailable,
         _ => SteamClientError::Rejected,
      });
   }
   let JsonObject(body) = response
      .json::<JsonObject<SteamResponse<T>>>()
      .await
      .map_err(|_| SteamClientError::InvalidResponse)?;
   let JsonObject(payload) = body.response;
   Ok(payload)
}

async fn decode_changed_dates(
   response: reqwest::Response,
   requested: u64,
) -> Result<ChangedDates, SteamClientError> {
   let changes: ChangedDatesPayload = decode_response(response).await?;
   let result_highwatermark = changes
      .result_highwatermark
      .parse()
      .map_err(|_| SteamClientError::InvalidResponse)?;
   // A lower watermark must reach the adapter's regression check.
   let dates = match changes.dates {
      Some(dates) => dates,
      None if result_highwatermark <= requested => Vec::new(),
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

      let request = detailed_sales_request(
         &SecretString::from("SYNTHETIC_KEY"),
         "2025/05/01",
         29_481_179_373,
      )
      .unwrap();
      assert_eq!(request.method(), reqwest::Method::GET);
      assert_eq!(
         request.url().as_str(),
         format!(
            "{DETAILED_SALES}?date=2025%2F05%2F01&highwatermark_id=29481179373&\
             include_view_grants=false"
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
         r#"{"response":{"dates":[],"dates":[],"result_highwatermark":"0"}}"#,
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

#[cfg(test)]
mod poll_tests {
   use std::{
      collections::HashSet,
      env,
      fs,
      process,
   };

   use meridian_credential_store::{
      CredentialKey,
      CredentialStore,
   };
   use meridian_store::{
      BatchOutcome,
      BatchProcessHandler,
      BatchProcessType,
      Outbox,
      Platform,
      SqliteSteamIngest,
      SteamIngest as _,
   };

   use super::*;
   use crate::{
      Producer as _,
      ProducerContext,
      steam::{
         DestinationWatermarkError,
         SteamDestination,
         SteamSource,
      },
   };

   struct FixtureClient(&'static str);

   #[async_trait]
   impl SteamClient for FixtureClient {
      async fn get_changed_dates_for_partner(
         &self,
         _key: &SecretString,
         highwatermark: u64,
      ) -> Result<ChangedDates, SteamClientError> {
         assert_eq!(highwatermark, 42);
         decode_changed_dates(http::Response::new(self.0).into(), highwatermark).await
      }

      async fn get_detailed_sales(
         &self,
         _key: &SecretString,
         date: &str,
         highwatermark_id: u64,
      ) -> Result<DetailedSalesPage, SteamClientError> {
         let body = match (date, highwatermark_id) {
            ("2025/05/01", 0) => r#"{"response":{"results":[],"max_id":"7"}}"#,
            ("2025/05/01", 7) => r#"{"response":{"max_id":"6"}}"#,
            ("2025/05/02", 0 | 7) => {
               r#"{"response":{"max_id":7,"results":[
               {"partnerid":10500,"date":"2025/05/02","line_item_type":"MicroTxn",
                "appid":1099,"game_item_id":1,"gross_units_sold":2}
            ]}}"#
            },
            _ => panic!("Unexpected cursor"),
         };
         decode_response(http::Response::new(body).into()).await
      }
   }

   struct Credentials(SecretString);

   impl CredentialStore for Credentials {
      fn get(&self, key: CredentialKey) -> &SecretString {
         assert_eq!(key, CredentialKey::SteamFinancial);
         &self.0
      }
   }

   struct FixtureDestination;

   #[async_trait]
   impl SteamDestination for FixtureDestination {
      async fn committed_watermark(&self) -> Result<Option<u64>, DestinationWatermarkError> {
         Ok(Some(42))
      }
   }

   #[tokio::test]
   async fn poll_records_decoded_response_outcomes_without_advancing_the_checkpoint() {
      let path = env::temp_dir().join(format!("meridian-steam-responses-{}.db", process::id()));
      fs::File::create_new(&path).unwrap();
      let outbox = Outbox::open(&path).await.unwrap();
      let mut transaction = outbox.begin_write().await.unwrap();
      let batch = BatchProcessHandler
         .open_batch_process(
            &mut transaction,
            Platform::Steam,
            BatchProcessType::FinancialIngestion,
         )
         .await
         .unwrap();
      sqlx::query(
         "INSERT INTO steam_partner_highwatermark (batch_process_id, previous_value, value)
          VALUES (?1, '0', '42')",
      )
      .bind(batch.id)
      .execute(&mut *transaction)
      .await
      .unwrap();
      sqlx::query("INSERT INTO mer_application (steam_app_id, steam_app_name) VALUES (1099, 'B')")
         .execute(&mut *transaction)
         .await
         .unwrap();
      sqlx::query(
         "INSERT INTO steam_detailed_sales_result
             (application_id, batch_process_id, date, partnerid, line_item_type,
              app_id, game_item_id, gross_units_sold)
          SELECT application_id, ?1, '2025-05-02', 10500, 'MicroTxn', 1099, 1, 5
          FROM mer_application WHERE steam_app_id = 1099",
      )
      .bind(batch.id)
      .execute(&mut *transaction)
      .await
      .unwrap();
      BatchProcessHandler
         .close_batch_process(&mut transaction, batch.id, BatchOutcome::Successful)
         .await
         .unwrap();
      transaction.commit().await.unwrap();

      let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
      let names = HashSet::new();
      let invalid = Some("STEAM_INVALID_RESPONSE");
      let regression = Some("STEAM_WATERMARK_REGRESSION");
      let mut last_batch = batch.id;
      for (body, code) in [
         (
            r#"{"response":{"dates":null,"result_highwatermark":"42"}}"#,
            invalid,
         ),
         (r#"{"response":[[],"42"]}"#, invalid),
         (r#"[[[],"42"]]"#, invalid),
         (r#"[{"dates":[],"result_highwatermark":"42"}]"#, invalid),
         (r#"{"response":{"result_highwatermark":"43"}}"#, invalid),
         (r#"{"response":{"result_highwatermark":"41"}}"#, regression),
         (
            r#"{"response":{"dates":[],"result_highwatermark":"41"}}"#,
            regression,
         ),
         (r#"{"response":{"result_highwatermark":"42"}}"#, None),
         (
            r#"{"response":{"dates":["2025/05/01"],"result_highwatermark":"43"}}"#,
            Some("STEAM_CURSOR_REGRESSION"),
         ),
         (
            r#"{"response":{"dates":["2025/05/02"],"result_highwatermark":"43"}}"#,
            Some("STEAM_DUPLICATE_SALES_AGGREGATE"),
         ),
      ] {
         let steam = SteamSource::builder()
            .client(Box::new(FixtureClient(body)))
            .destination(Box::new(FixtureDestination))
            .ingest(Box::new(SqliteSteamIngest))
            .batch_processes(BatchProcessHandler)
            .build();
         let result = steam
            .poll(ProducerContext::new(&credentials, &outbox, &names))
            .await;
         let status = if code.is_some() {
            "failed"
         } else {
            "successful_no_change"
         };
         assert_eq!(result.is_err(), code.is_some(), "{body}");
         let mut connection = outbox.connection().await.unwrap();
         let rows: Vec<(i64, String, Option<String>)> = sqlx::query_as(
            "SELECT b.batch_process_id, s.name, e.error_code
             FROM mer_batch_process AS b
             JOIN mer_batch_process_status AS s USING (batch_process_status_id)
             LEFT JOIN mer_batch_process_error AS link USING (batch_process_id)
             LEFT JOIN mer_error AS e USING (error_id)
             WHERE b.batch_process_id > ?1 AND b.process_end IS NOT NULL",
         )
         .bind(last_batch)
         .fetch_all(&mut *connection)
         .await
         .unwrap();
         let [(id, stored_status, stored_code)]: [_; 1] =
            rows.try_into().expect("one closed batch");
         last_batch = id;
         assert_eq!(stored_status, status, "{body}");
         assert_eq!(stored_code.as_deref(), code, "{body}");
         assert_eq!(
            SqliteSteamIngest
               .committed_watermark(&mut connection)
               .await
               .unwrap(),
            Some(42),
            "{body}"
         );
      }
      let prior: Vec<(i64, i64)> = sqlx::query_as(
         "SELECT batch_process_id, gross_units_sold FROM steam_detailed_sales_result
          WHERE date = '2025-05-02'",
      )
      .fetch_all(&mut *outbox.connection().await.unwrap())
      .await
      .unwrap();
      assert_eq!(prior, [(batch.id, 5)]);
      drop(outbox);
      let _ = fs::remove_file(path);
   }
}
