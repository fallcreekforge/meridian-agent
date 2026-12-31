use std::{
   collections::{
      HashSet,
      VecDeque,
   },
   env,
   fs,
   process,
   sync::Mutex,
};

use async_trait::async_trait;
use meridian_store::{
   BatchOutcome,
   BatchProcessHandler,
   BatchProcessType,
   Ingest as _,
   Outbox,
   Platform,
   SqliteSteamIngest,
   SteamIngest as _,
};

use super::*;
use crate::steam::{
   ChangedDates,
   client::decode_response,
};

const DATE: &str = "2025/05/01";

struct Pages(Mutex<VecDeque<(u64, &'static str)>>);

#[async_trait]
impl SteamClient for Pages {
   async fn get_changed_dates_for_partner(
      &self,
      _key: &SecretString,
      _highwatermark: u64,
   ) -> Result<ChangedDates, SteamClientError> {
      panic!("Pagination must not rediscover dates")
   }

   async fn get_detailed_sales(
      &self,
      _key: &SecretString,
      date: &str,
      highwatermark_id: u64,
   ) -> Result<DetailedSalesPage, SteamClientError> {
      let (expected, body) = self
         .0
         .lock()
         .unwrap()
         .pop_front()
         .expect("unexpected request");
      assert_eq!(date, DATE);
      assert_eq!(highwatermark_id, expected);
      decode_response(http::Response::new(body).into()).await
   }
}

async fn collect(pages: &[(u64, &'static str)]) -> Result<DetailedSales, SteamError> {
   let client = Pages(Mutex::new(pages.iter().copied().collect()));
   let result =
      collect_detailed_sales(&client, &SecretString::from("SYNTHETIC_KEY"), DATE.into()).await;
   assert!(client.0.lock().unwrap().is_empty());
   result
}

async fn example_sales() -> DetailedSales {
   // Synthetic pagination of fields from the published Steam example.
   collect(&[
      (0, r#"{"response":{
         "results":[{"partnerid":"10500","date":"2025/05/01","line_item_type":"Package",
            "packageid":123,"bundleid":777,"primary_appid":999,"base_price":"3995",
            "sale_price":"1995","country_code":"AU","gross_returns_usd":"-25.5322",
            "combined_discount_id":8888,"viw_grant_partnerid":"5200"}],
         "package_info":[{"packageid":123,"package_name":"Deluxe"}],
         "game_item_info":[{"appid":999,"game_item_id":1,"game_item_description":"A","game_item_category":"X"}],
         "combined_discount_info":[{"combined_discount_id":8888,"combined_discount_name":"Bundle Discount",
            "total_discount_percentage":50,"discount_ids":[11111,11112]}],
         "max_id":"29481179373"
      }}"#),
      (29_481_179_373, r#"{"response":{
         "results":[{"partnerid":10500,"date":"2025/05/01","line_item_type":"MicroTxn","appid":1099,"primary_appid":999,"game_item_id":1},
            {"partnerid":10500,"date":"2025/05/01","line_item_type":"Package","package_sale_type":"Retail",
             "key_request_id":7100,"packageid":123,"primary_appid":999,"gross_units_activated":10}],
         "package_info":[{"packageid":123,"package_name":"Deluxe"}],
         "bundle_info":[{"bundleid":777,"bundle_name":"Bundle"}],
         "app_info":[{"appid":999,"app_name":"A"},{"appid":1099,"app_name":"B"}],
         "game_item_info":[{"appid":1099,"game_item_id":1,"game_item_description":"B","game_item_category":"X"}],
         "country_info":[{"country_code":"AU","country_name":"Australia","region":"Oceania"}],
         "partner_info":[{"partnerid":"10500","partner_name":"Studio"},{"partnerid":5200,"partner_name":"Grantor"}],
         "discount_info":[{"discountid":11111,"discount_percentage":50}],
         "max_id":29481179374
      }}"#),
      (29_481_179_374, r#"{"response":{
         "results":[],
         "key_request_info":[{"key_request_id":7100,"key_request_notes":"Synthetic request"}],
         "max_id":"29481179374"
      }}"#),
   ]).await.unwrap()
}

#[tokio::test]
async fn merges_all_lookups_and_keeps_rows_until_the_cursor_repeats() {
   let sales = example_sales().await;
   assert_eq!(sales.date, DATE);
   assert_eq!(sales.results.len(), 3);
   let first = &sales.results[0];
   assert_eq!(first.base_price, Some(3995));
   assert_eq!(first.gross_returns_usd.as_deref(), Some("-25.5322"));
   assert_eq!(first.view_grant_partnerid, Some(5200));
   assert_eq!(sales.partners[&first.partnerid].partner_name, "Studio");
   assert_eq!(sales.packages.len(), 1);
   assert_eq!(sales.packages[&123].package_name, "Deluxe");
   assert_eq!(sales.bundles[&777].bundle_name, "Bundle");
   assert_eq!(sales.apps[&999].app_name, "A");
   assert_eq!(sales.game_items[&(999, 1_i32)].game_item_description, "A");
   assert_eq!(sales.game_items[&(1099, 1_i32)].game_item_description, "B");
   assert_eq!(sales.countries["AU"].region, "Oceania");
   assert_eq!(sales.key_requests[&7100].game_code_id, None);
   let component = sales.combined_discounts[&8888].discount_ids[0];
   assert_eq!(
      sales.discounts[&component].discount_percentage,
      Some(50_i32)
   );
}

#[tokio::test]
async fn flattening_rejects_missing_attribution_overflow_and_conflicting_discounts() {
   let mut sales = example_sales().await;
   sales.results[0].primary_appid = Some(0);
   assert!(matches!(
      sales.flatten(),
      Err(SteamError::MissingSalesApplication)
   ));
   let mut sales = example_sales().await;
   sales.results[0].base_price = Some(u64::MAX);
   assert!(matches!(
      sales.flatten(),
      Err(SteamError::Client(SteamClientError::InvalidResponse))
   ));
   let mut sales = example_sales().await;
   sales.results[0].total_discount_percentage = Some(40_i32);
   assert!(matches!(
      sales.flatten(),
      Err(SteamError::ConflictingLookup)
   ));
}

#[test]
fn equivalent_steam_dates_share_a_storage_key() {
   for date in [DATE, "2025-05-01", "20250501"] {
      assert_eq!(storage_date(date).unwrap(), "2025-05-01");
   }
   for date in ["", "2025/05-01", "20250x01", "2025/05/01T00:00:00"] {
      storage_date(date).unwrap_err();
   }
}

#[tokio::test]
async fn negative_game_item_id_survives_lookup_storage_and_enqueue() {
   let sales = collect(&[
      (
         0,
         r#"{"response":{
         "results":[{"partnerid":10500,"date":"2025/05/01","line_item_type":"MicroTxn",
                     "appid":1099,"game_item_id":-1}],
         "app_info":[{"appid":1099,"app_name":"Synthetic game"}],
         "max_id":7
      }}"#,
      ),
      (
         7,
         r#"{"response":{
         "game_item_info":[{"appid":1099,"game_item_id":-1,
                            "game_item_description":"Item","game_item_category":"X"}],
         "max_id":7
      }}"#,
      ),
   ])
   .await
   .unwrap()
   .flatten()
   .unwrap();

   let path = env::temp_dir().join(format!("meridian-negative-item-{}.db", process::id()));
   fs::File::create_new(&path).unwrap();
   let outbox = Outbox::open(&path).await.unwrap();
   let mut transaction = outbox.begin_write().await.unwrap();
   sqlx::query(
      "INSERT INTO mer_agent_registration VALUES
       (1, 'synthetic', '00000000-0000-4000-8000-000000000001')",
   )
   .execute(&mut *transaction)
   .await
   .unwrap();
   let batch = BatchProcessHandler
      .open_batch_process(
         &mut transaction,
         Platform::Steam,
         BatchProcessType::FinancialIngestion,
      )
      .await
      .unwrap();
   SqliteSteamIngest
      .replace_sales_date(&mut transaction, batch.id, &sales)
      .await
      .unwrap();
   SqliteSteamIngest
      .insert_watermark(&mut transaction, batch.id, 0, 1)
      .await
      .unwrap();
   let names = HashSet::from([String::from("Synthetic game")]);
   SqliteSteamIngest
      .enqueue_messages(&mut transaction, batch, &names)
      .await
      .unwrap();
   let record: (i32, i32, String) = sqlx::query_as(
      "SELECT s.game_item_id, json_extract(r.value, '$.game_item_id'),
              json_extract(r.value, '$.game_item_description')
       FROM steam_detailed_sales_result s
       JOIN mer_outbox_message m ON m.source_batch_process_id = s.batch_process_id
       JOIN json_each(m.payload,
            '$.payload.steam_financials.applications[0].dates[0].operation.records') r",
   )
   .fetch_one(&mut *transaction)
   .await
   .unwrap();
   assert_eq!(record, (-1_i32, -1_i32, String::from("Item")));
   transaction.rollback().await.unwrap();
   drop(outbox);
   let _ = fs::remove_file(path);
}

#[tokio::test]
async fn flattened_sales_replace_one_date_and_keep_collection_history() {
   let path = env::temp_dir().join(format!("meridian-sales-{}.db", process::id()));
   fs::File::create_new(&path).unwrap();
   let outbox = Outbox::open(&path).await.unwrap();
   let mut sales = example_sales().await.flatten().unwrap();
   let empty = SteamSalesDate {
      date: sales.date.clone(),
      rows: Vec::new(),
   };
   // Cross the insert chunk boundary without changing the example's first rows.
   for _ in 0..85_usize {
      sales
         .rows
         .extend(example_sales().await.flatten().unwrap().rows);
   }
   let mut transaction = outbox.begin_write().await.unwrap();
   let batch = BatchProcessHandler
      .open_batch_process(
         &mut transaction,
         Platform::Steam,
         BatchProcessType::FinancialIngestion,
      )
      .await
      .unwrap();
   SqliteSteamIngest
      .replace_sales_date(&mut transaction, batch.id, &sales)
      .await
      .unwrap();
   let stored: (String, String, String, String, String, String, i64, i64) = sqlx::query_as(
      "SELECT partner_name, view_grant_partner_name, package_name, bundle_name, region,
              gross_returns_usd, json_extract(discounts_json, '$[0].discount_percentage'),
              json_extract(discounts_json, '$[1].discountid')
       FROM steam_detailed_sales_result WHERE package_id = 123 AND bundle_id = 777
         AND country_name = 'Australia' AND total_discount_percentage = 50
         AND combined_discount_name = 'Bundle Discount' AND base_price = 3995",
   )
   .fetch_one(&mut *transaction)
   .await
   .unwrap();
   assert_eq!(
      stored,
      (
         "Studio".into(),
         "Grantor".into(),
         "Deluxe".into(),
         "Bundle".into(),
         "Oceania".into(),
         "-25.5322".into(),
         50,
         11112
      )
   );
   let item: (i64, String, String, String) = sqlx::query_as(
      "SELECT a.steam_app_id, s.app_name, s.primary_app_name, s.game_item_description
       FROM steam_detailed_sales_result s JOIN mer_application a USING (application_id)
       WHERE s.game_item_id = 1 AND s.game_item_category = 'X'",
   )
   .fetch_one(&mut *transaction)
   .await
   .unwrap();
   assert_eq!(item, (1099, "B".into(), "A".into(), "B".into()));
   let activation: (i64, String, Option<i64>) = sqlx::query_as(
      "SELECT a.steam_app_id, s.key_request_notes, s.game_code_id
       FROM steam_detailed_sales_result s JOIN mer_application a USING (application_id)
       WHERE s.key_request_id = 7100 AND s.gross_units_activated = 10",
   )
   .fetch_one(&mut *transaction)
   .await
   .unwrap();
   assert_eq!(activation, (999, "Synthetic request".into(), None));
   SqliteSteamIngest
      .replace_sales_date(&mut transaction, batch.id, &empty)
      .await
      .unwrap_err();
   sales.date = String::from("2025-05-02");
   sales.rows.truncate(1);
   SqliteSteamIngest
      .replace_sales_date(&mut transaction, batch.id, &sales)
      .await
      .unwrap();
   BatchProcessHandler
      .close_batch_process(&mut transaction, batch.id, BatchOutcome::Successful)
      .await
      .unwrap();
   transaction.commit().await.unwrap();

   for commit in [false, true] {
      let mut transaction = outbox.begin_write().await.unwrap();
      let next = BatchProcessHandler
         .open_batch_process(
            &mut transaction,
            Platform::Steam,
            BatchProcessType::FinancialIngestion,
         )
         .await
         .unwrap();
      SqliteSteamIngest
         .replace_sales_date(&mut transaction, next.id, &empty)
         .await
         .unwrap();
      if commit {
         BatchProcessHandler
            .close_batch_process(&mut transaction, next.id, BatchOutcome::Successful)
            .await
            .unwrap();
         transaction.commit().await.unwrap();
      } else {
         transaction.rollback().await.unwrap();
      }
      let mut connection = outbox.connection().await.unwrap();
      let counts: (i64, i64, i64) = sqlx::query_as(
         "SELECT (SELECT count(*) FROM steam_detailed_sales_result WHERE date = '2025-05-01'),
                 (SELECT count(*) FROM steam_detailed_sales_result WHERE date = '2025-05-02'),
                 (SELECT count(*) FROM mer_application)",
      )
      .fetch_one(&mut *connection)
      .await
      .unwrap();
      assert_eq!(counts, (if commit { 0 } else { 258 }, 1, 2));
      let history: Vec<i64> = sqlx::query_scalar(
         "SELECT record_count FROM steam_collected_date WHERE date = '2025-05-01' ORDER BY \
          batch_process_id",
      )
      .fetch_all(&mut *connection)
      .await
      .unwrap();
      assert_eq!(history, if commit { vec![258, 0] } else { vec![258] });
   }
   drop(outbox);
   let _ = fs::remove_file(path);
}

#[tokio::test]
async fn rejects_conflicts_and_regressions_and_propagates_page_errors() {
   let first =
      r#"{"response":{"results":[],"app_info":[{"appid":1,"app_name":"One"}],"max_id":"7"}}"#;
   let conflict =
      r#"{"response":{"results":[],"app_info":[{"appid":1,"app_name":"Two"}],"max_id":"7"}}"#;
   assert!(matches!(
      collect(&[(0, first), (7, conflict)]).await,
      Err(SteamError::ConflictingLookup)
   ));
   assert!(matches!(
      collect(&[(0, first), (7, r#"{"response":{"max_id":"6"}}"#)]).await,
      Err(SteamError::CursorRegression)
   ));
   assert!(matches!(
      collect(&[(0, first), (7, "INVALID")]).await,
      Err(SteamError::Client(SteamClientError::InvalidResponse))
   ));
}

#[tokio::test]
async fn validates_page_structure_and_date_before_accepting_completion() {
   for body in [
      r#"{"response":{"results":[]}}"#,
      r#"{"response":{"max_id":"1"}}"#,
      r#"{"response":{"max_id":-1}}"#,
      r#"{"response":{"max_id":"18446744073709551616"}}"#,
      r#"{"response":{"max_id":0,"results":null}}"#,
      r#"{"response":{"max_id":0,"results":[[]]}}"#,
      r#"{"response":{"max_id":0,"results":[{"date":"2025/05/02","partnerid":1,"line_item_type":"Package"}]}}"#,
      r#"{"response":{"max_id":0,"app_info":[[1,"One"]]}}"#,
      r#"{"response":{"max_id":0,"partner_info":null}}"#,
      r#"{"response":[0,[]]}"#,
   ] {
      assert!(
         matches!(
            collect(&[(0, body)]).await,
            Err(SteamError::Client(SteamClientError::InvalidResponse))
         ),
         "{body}"
      );
   }
   let empty = collect(&[(0, r#"{"response":{"max_id":"0"}}"#)])
      .await
      .unwrap();
   assert_eq!(empty.date, DATE);
   assert!(empty.results.is_empty());
}

#[tokio::test]
async fn rejects_repeated_aggregates_even_when_totals_or_cursors_change() {
   let first = r#"{"response":{"max_id":7,"results":[
      {"partnerid":10500,"date":"2025/05/01","line_item_type":"MicroTxn",
       "appid":1099,"game_item_id":1,"gross_units_sold":2}
   ]}}"#;
   let changed = r#"{"response":{"max_id":8,"results":[
      {"partnerid":"10500","date":"2025/05/01","line_item_type":"MicroTxn",
       "appid":1099,"game_item_id":1,"gross_units_sold":3}
   ]}}"#;
   for second in [first, changed] {
      assert!(matches!(
         collect(&[(0, first), (7, second)]).await,
         Err(SteamError::DuplicateSalesAggregate)
      ));
   }
   let same_page = r#"{"response":{"max_id":0,"results":[
      {"partnerid":10500,"date":"2025/05/01","line_item_type":"Package","packageid":123},
      {"partnerid":10500,"date":"2025/05/01","line_item_type":"Package","packageid":123}
   ]}}"#;
   assert!(matches!(
      collect(&[(0, same_page)]).await,
      Err(SteamError::DuplicateSalesAggregate)
   ));
}

#[tokio::test]
async fn accepts_distinct_prices_and_discounts_and_terminal_lookup_metadata() {
   let first = r#"{"response":{"max_id":7,"results":[
      {"partnerid":10500,"date":"2025/05/01","line_item_type":"Package","packageid":123,
       "primary_appid":999,"sale_price":"1995","combined_discount_id":8888},
      {"partnerid":10500,"date":"2025/05/01","line_item_type":"Package","packageid":123,
       "primary_appid":999,"sale_price":"1996","combined_discount_id":8888}
   ]}}"#;
   let second = r#"{"response":{"max_id":8,"results":[
      {"partnerid":10500,"date":"2025/05/01","line_item_type":"Package","packageid":123,
       "primary_appid":999,"sale_price":1995,"combined_discount_id":8889}
   ]}}"#;
   let last = r#"{"response":{"max_id":8,
      "package_info":[{"packageid":123,"package_name":"Deluxe"}]
   }}"#;
   let sales = collect(&[(0, first), (7, second), (8, last)])
      .await
      .unwrap()
      .flatten()
      .unwrap();
   assert_eq!(sales.rows.len(), 3);
   assert!(
      sales
         .rows
         .iter()
         .all(|row| row.package_name.as_deref() == Some("Deluxe"))
   );
}
