use std::collections::HashSet;

use super::{
   registration::sample_registration,
   support::TestDatabase,
};
use crate::{
   BatchOutcome,
   BatchProcessHandler,
   BatchProcessIdentity,
   BatchProcessType,
   FinancialOperationV1,
   Ingest as _,
   Outbox,
   OutboxError,
   PayloadV1,
   Platform,
   SqliteSteamIngest,
   SqliteTransaction,
   SteamIngest as _,
   SyncEnvelopeV1,
};

fn selection() -> HashSet<String> {
   HashSet::from([String::from("Synthetic game")])
}

async fn start(outbox: &Outbox) -> (SqliteTransaction<'_>, BatchProcessIdentity) {
   outbox.register_agent(&sample_registration()).await.unwrap();
   let mut tx = outbox.begin_write().await.unwrap();
   let batch = BatchProcessHandler
      .open_batch_process(
         &mut tx,
         Platform::Steam,
         BatchProcessType::FinancialIngestion,
      )
      .await
      .unwrap();
   SqliteSteamIngest
      .insert_watermark(&mut tx, batch.id, 10, 12)
      .await
      .unwrap();
   sqlx::query(
      "INSERT INTO mer_application (steam_app_id, steam_app_name) VALUES (42, 'Synthetic game')",
   )
   .execute(&mut *tx)
   .await
   .unwrap();
   (tx, batch)
}

async fn collect(
   tx: &mut SqliteTransaction<'_>,
   batch_id: i64,
   date: &str,
   rows: u32,
   description: &str,
) {
   sqlx::query(
      "INSERT INTO steam_collected_date (batch_process_id, date, record_count)
                VALUES (?1, ?2, ?3)",
   )
   .bind(batch_id)
   .bind(date)
   .bind(rows)
   .execute(&mut **tx)
   .await
   .unwrap();
   for item in 1..=rows {
      sqlx::query(
         "INSERT INTO steam_detailed_sales_result
            (application_id, batch_process_id, date, partnerid, line_item_type,
             app_id, game_item_id, game_item_description)
          VALUES (1, ?1, ?2, 7, 'MicroTxn', 42, ?3, ?4)",
      )
      .bind(batch_id)
      .bind(date)
      .bind(item)
      .bind(description)
      .execute(&mut **tx)
      .await
      .unwrap();
   }
}

#[tokio::test]
async fn coverage_requires_every_fragment_and_a_single_pending_disposition() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let (mut tx, batch) = start(&outbox).await;
   collect(&mut tx, batch.id, "2026-01-03", 3, &"x".repeat(600_000)).await;
   let names = selection();
   let ids = SqliteSteamIngest
      .enqueue_messages(&mut tx, batch, &names)
      .await
      .unwrap();
   assert_eq!(ids.len(), 3);
   BatchProcessHandler
      .close_batch_process(&mut tx, batch.id, BatchOutcome::Successful)
      .await
      .unwrap();
   let coverage = SqliteSteamIngest
      .pending_coverage(&mut tx, 10, &names)
      .await
      .unwrap();
   assert!(coverage.complete);
   assert_eq!(coverage.through, 12);
   assert!(
      !SqliteSteamIngest
         .pending_coverage(&mut tx, 11, &names)
         .await
         .unwrap()
         .complete
   );

   sqlx::query(
      "UPDATE mer_outbox_message SET delivery_state_id =
       (SELECT delivery_state_id FROM mer_delivery_state WHERE name = 'acknowledged')
       WHERE outbox_message_id = 2",
   )
   .execute(&mut *tx)
   .await
   .unwrap();
   assert!(
      !SqliteSteamIngest
         .pending_coverage(&mut tx, 10, &names)
         .await
         .unwrap()
         .complete
   );
   sqlx::query("DELETE FROM mer_outbox_message WHERE outbox_message_id = 2")
      .execute(&mut *tx)
      .await
      .unwrap();
   assert!(
      !SqliteSteamIngest
         .pending_coverage(&mut tx, 10, &names)
         .await
         .unwrap()
         .complete
   );
   tx.rollback().await.unwrap();
   outbox.pool.close().await;
}

#[tokio::test]
async fn whole_dates_and_fragments_share_a_single_batch_sequence() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let (mut tx, batch) = start(&outbox).await;
   // Each pair of whole dates exceeds the cap. Five smaller records fit in
   // three parts once the quotes, newlines and UTF-8 text are encoded.
   let description = "🎮\"\n".repeat(50_000);
   collect(&mut tx, batch.id, "2026-01-03", 5, &description).await;
   collect(&mut tx, batch.id, "2026-01-02", 1, &"x".repeat(600_000)).await;
   collect(&mut tx, batch.id, "2026-01-01", 1, &"x".repeat(600_000)).await;
   collect(&mut tx, batch.id, "2026-01-04", 0, "").await;
   let ids = SqliteSteamIngest
      .enqueue_messages(&mut tx, batch, &selection())
      .await
      .unwrap();
   assert_eq!(ids.len(), 6);
   assert_eq!(ids.iter().collect::<HashSet<_>>().len(), 6);
   tx.commit().await.unwrap();
   let payloads: Vec<String> =
      sqlx::query_scalar("SELECT payload FROM mer_outbox_message ORDER BY outbox_message_id")
         .fetch_all(&outbox.pool)
         .await
         .unwrap();
   assert_eq!(payloads.len(), ids.len());
   let mut reconstructed = Vec::new();
   for ((sequence, id), payload) in (1_u32..).zip(ids).zip(payloads) {
      assert!(payload.len() <= 1024 * 1024);
      let envelope: SyncEnvelopeV1 = serde_json::from_str(&payload).unwrap();
      assert_eq!(envelope.batch_id, batch.uuid);
      assert_eq!(envelope.message_id, id);
      assert_eq!((envelope.sequence, envelope.envelope_count), (sequence, 6));
      let PayloadV1::SteamFinancials(financials) = envelope.payload;
      assert_eq!(
         (financials.previous_highwatermark, financials.highwatermark),
         (10, 12)
      );
      assert_eq!(financials.applications.len(), 1);
      let app = &financials.applications[0];
      assert_eq!(app.game.platform_game_id.as_str(), "42");
      assert_eq!(app.dates.len(), 1);
      let day = &app.dates[0];
      match day.operation {
         FinancialOperationV1::Replace { ref records } => {
            assert!(sequence <= 2);
            assert_eq!(day.date, format!("2026-01-0{sequence}"));
            assert_eq!(records.len(), 1);
         },
         FinancialOperationV1::ReplaceFragment {
            fragment_number,
            fragment_count,
            ref records,
         } => {
            assert_eq!(day.date, "2026-01-03");
            assert_eq!((fragment_number, fragment_count), (sequence - 2, 3));
            assert!(!records.is_empty());
            for record in records {
               assert_eq!(
                  record.game_item_description.as_deref(),
                  Some(description.as_str())
               );
               reconstructed.push(record.game_item_id.unwrap());
            }
         },
         FinancialOperationV1::Clear {} => {
            assert_eq!(sequence, 6);
            assert_eq!(day.date, "2026-01-04");
         },
      }
   }
   assert_eq!(reconstructed, [1_i32, 2_i32, 3_i32, 4_i32, 5_i32]);
   outbox.pool.close().await;
}

#[tokio::test]
async fn an_indivisible_oversized_record_rejects_the_whole_batch() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let (mut tx, batch) = start(&outbox).await;
   collect(&mut tx, batch.id, "2026-01-01", 1, "small").await;
   collect(&mut tx, batch.id, "2026-01-02", 1, &"y".repeat(1024 * 1024)).await;
   assert!(matches!(
      SqliteSteamIngest
         .enqueue_messages(&mut tx, batch, &selection())
         .await,
      Err(OutboxError::EnvelopeTooLarge)
   ));
   let count: i64 = sqlx::query_scalar("SELECT count(*) FROM mer_outbox_message")
      .fetch_one(&mut *tx)
      .await
      .unwrap();
   assert_eq!(count, 0);
   tx.rollback().await.unwrap();
   outbox.pool.close().await;
}

#[tokio::test]
async fn ambiguous_names_and_incomplete_dates_cannot_generate_clears() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let (mut tx, batch) = start(&outbox).await;
   collect(&mut tx, batch.id, "2026-01-01", 0, "").await;
   sqlx::query(
      "INSERT INTO mer_application (steam_app_id, steam_app_name) VALUES (43, 'Synthetic game')",
   )
   .execute(&mut *tx)
   .await
   .unwrap();
   for names in [
      selection(),
      HashSet::new(),
      HashSet::from([String::from("synthetic game")]),
   ] {
      assert!(matches!(
         SqliteSteamIngest
            .enqueue_messages(&mut tx, batch, &names)
            .await,
         Err(OutboxError::UnresolvedSteamApplication)
      ));
   }
   sqlx::raw_sql(
      "DELETE FROM mer_application WHERE steam_app_id = 43;
                  UPDATE steam_collected_date SET record_count = 1;",
   )
   .execute(&mut *tx)
   .await
   .unwrap();
   assert!(matches!(
      SqliteSteamIngest
         .enqueue_messages(&mut tx, batch, &selection())
         .await,
      Err(OutboxError::IncompleteSteamCollection)
   ));
   tx.rollback().await.unwrap();
   outbox.pool.close().await;
}

#[tokio::test]
async fn sales_require_a_collection_marker_and_strict_discount_fields() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let (mut tx, batch) = start(&outbox).await;
   collect(&mut tx, batch.id, "2026-01-01", 1, "small").await;
   sqlx::query(
      r#"UPDATE steam_detailed_sales_result
      SET discounts_json = '[{"discountid":2,"credential":"synthetic"}]'"#,
   )
   .execute(&mut *tx)
   .await
   .unwrap();
   assert!(matches!(
      SqliteSteamIngest
         .enqueue_messages(&mut tx, batch, &selection())
         .await,
      Err(OutboxError::SteamDiscountEncoding(_))
   ));
   sqlx::query("DELETE FROM steam_collected_date")
      .execute(&mut *tx)
      .await
      .unwrap();
   assert!(matches!(
      SqliteSteamIngest
         .enqueue_messages(&mut tx, batch, &selection())
         .await,
      Err(OutboxError::IncompleteSteamCollection)
   ));
   tx.rollback().await.unwrap();
   outbox.pool.close().await;
}

#[tokio::test]
async fn checkpoint_only_batch_has_no_operations_and_can_only_be_queued_once() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let (mut tx, batch) = start(&outbox).await;
   let ids = SqliteSteamIngest
      .enqueue_messages(&mut tx, batch, &selection())
      .await
      .unwrap();
   assert_eq!(ids.len(), 1);
   SqliteSteamIngest
      .enqueue_messages(&mut tx, batch, &selection())
      .await
      .expect_err("a batch can only have one sequence of messages");
   let payload: String = sqlx::query_scalar("SELECT payload FROM mer_outbox_message")
      .fetch_one(&mut *tx)
      .await
      .unwrap();
   let envelope: SyncEnvelopeV1 = serde_json::from_str(&payload).unwrap();
   let PayloadV1::SteamFinancials(financials) = envelope.payload;
   assert!(financials.applications.is_empty());
   assert_eq!(
      (financials.previous_highwatermark, financials.highwatermark),
      (10, 12)
   );
   tx.rollback().await.unwrap();
   outbox.pool.close().await;
}
