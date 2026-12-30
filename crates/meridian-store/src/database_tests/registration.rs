use std::collections::HashSet;

use uuid::Uuid;

use super::support::TestDatabase;
use crate::{
   AgentRegistration,
   BatchProcessHandler,
   BatchProcessType,
   FinancialOperationV1,
   MessageId,
   Outbox,
   OutboxError,
   PayloadV1,
   Platform,
   SqliteSteamIngest,
   SteamIngest,
   StudioId,
   SyncEnvelopeV1,
};

pub(super) fn sample_registration() -> AgentRegistration {
   AgentRegistration {
      studio_id: StudioId::new("synthetic_studio"),
      agent_id:  Uuid::from_u128(1).into(),
   }
}

#[tokio::test]
async fn registration_survives_reopening_and_rejects_identity_changes() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   assert_eq!(outbox.agent_registration().await.unwrap(), None);
   let registration = sample_registration();
   outbox.register_agent(&registration).await.unwrap();
   outbox.pool.close().await;

   let reopened = Outbox::open(&database.path).await.unwrap();
   reopened.register_agent(&registration).await.unwrap();
   let changed_studio = AgentRegistration {
      studio_id: StudioId::new("other_synthetic_studio"),
      ..registration.clone()
   };
   let changed_agent = AgentRegistration {
      agent_id: Uuid::from_u128(2).into(),
      ..registration.clone()
   };
   for changed in [changed_studio, changed_agent] {
      assert!(matches!(
         reopened.register_agent(&changed).await,
         Err(OutboxError::RegistrationConflict)
      ));
   }
   assert_eq!(
      reopened.agent_registration().await.unwrap(),
      Some(registration)
   );
   reopened.pool.close().await;
}

#[tokio::test]
async fn competing_registrations_bind_the_database_once() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let first = sample_registration();
   let second = AgentRegistration {
      studio_id: StudioId::new("other_synthetic_studio"),
      agent_id:  Uuid::from_u128(2).into(),
   };
   let result = tokio::join!(
      outbox.register_agent(&first),
      outbox.register_agent(&second)
   );
   let expected = match result {
      (Ok(()), Err(OutboxError::RegistrationConflict)) => first,
      (Err(OutboxError::RegistrationConflict), Ok(())) => second,
      other => panic!("expected one database binding, got {other:?}"),
   };
   assert_eq!(outbox.agent_registration().await.unwrap(), Some(expected));
   outbox.pool.close().await;
}

#[tokio::test]
async fn enqueue_persists_the_registered_identity_and_message_id() {
   let names = HashSet::from([String::from("Synthetic game"), String::from("Second game")]);
   let ingest: &dyn SteamIngest = &SqliteSteamIngest;
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let mut transaction = outbox.begin_write().await.unwrap();
   let batch = BatchProcessHandler
      .open_batch_process(
         &mut transaction,
         Platform::Steam,
         BatchProcessType::FinancialIngestion,
      )
      .await
      .unwrap();
   transaction.commit().await.unwrap();
   let mut transaction = outbox.begin_write().await.unwrap();
   assert!(matches!(
      ingest
         .enqueue_messages(&mut transaction, batch, &names)
         .await,
      Err(OutboxError::AgentNotRegistered)
   ));
   transaction.rollback().await.unwrap();

   let registration = sample_registration();
   outbox.register_agent(&registration).await.unwrap();
   let mut transaction = outbox.begin_write().await.unwrap();
   sqlx::query(
      "INSERT INTO mer_application (application_id, steam_app_id, steam_app_name)
       VALUES (1, 42, 'Synthetic game'), (2, 43, 'Excluded game'), (3, 44, 'Second game')",
   )
   .execute(&mut *transaction)
   .await
   .unwrap();
   sqlx::query(
      "INSERT INTO steam_collected_date (batch_process_id, date, record_count)
       VALUES (?1, '2026-11-01', 2), (?1, '2026-11-02', 0)",
   )
   .bind(batch.id)
   .execute(&mut *transaction)
   .await
   .unwrap();
   sqlx::query(
      r#"INSERT INTO steam_detailed_sales_result
         (application_id, batch_process_id, date, partnerid, line_item_type, net_sales_usd,
          discounts_json, key_request_notes)
       VALUES (1, ?1, '2026-11-01', 7, 'Package', '1.2300', '[{"discountid":3}]', 'private'),
              (2, ?1, '2026-11-01', 7, 'Package', '2.5000', NULL, NULL)"#,
   )
   .bind(batch.id)
   .execute(&mut *transaction)
   .await
   .unwrap();
   ingest
      .insert_watermark(&mut transaction, batch.id, 12, u64::MAX)
      .await
      .unwrap();
   let ids = ingest
      .enqueue_messages(&mut transaction, batch, &names)
      .await
      .unwrap();
   transaction.commit().await.unwrap();
   outbox.pool.close().await;

   let reopened = Outbox::open(&database.path).await.unwrap();
   let rows: Vec<(i64, String, String)> = sqlx::query_as(
      "SELECT source_batch_process_id, payload, state.name
       FROM mer_outbox_message
       JOIN mer_delivery_state AS state USING (delivery_state_id)",
   )
   .fetch_all(&reopened.pool)
   .await
   .unwrap();
   let [(source_batch_id, payload, state)]: [_; 1] = rows.try_into().expect("one queued message");
   let envelope: SyncEnvelopeV1 = serde_json::from_str(&payload).unwrap();
   assert_eq!(source_batch_id, batch.id);
   assert_eq!(ids, [envelope.message_id]);
   assert_ne!(envelope.message_id, MessageId::from(batch.uuid));
   assert_eq!(state, "pending");
   assert_eq!(envelope.batch_id, batch.uuid);
   assert_eq!((envelope.sequence, envelope.envelope_count), (1, 1));
   assert_eq!(envelope.agent_id, registration.agent_id);
   assert_eq!(envelope.studio_id, registration.studio_id);
   assert!(!payload.contains("private") && !payload.contains("key_request_notes"));
   assert!(!payload.contains("Excluded game") && !payload.contains("2.5000"));
   let PayloadV1::SteamFinancials(financials) = envelope.payload;
   assert_eq!(
      (financials.previous_highwatermark, financials.highwatermark),
      (12, u64::MAX)
   );
   let [ref first, ref second] = *financials.applications.as_slice() else {
      panic!("two applications")
   };
   assert_eq!(first.game.platform_game_id.as_str(), "42");
   assert_eq!(second.game.platform_game_id.as_str(), "44");
   assert_eq!(first.dates.len(), 2);
   assert_eq!(second.dates.len(), 2);
   let FinancialOperationV1::Replace { ref records } = first.dates[0].operation else {
      panic!("missing replacement")
   };
   assert_eq!(records.len(), 1);
   assert_eq!(records[0].net_sales_usd.as_deref(), Some("1.2300"));
   assert_eq!(records[0].discounts.as_ref().unwrap()[0].discountid, 3_i32);
   assert_eq!(first.dates[1].operation, FinancialOperationV1::Clear {});
   assert!(
      second
         .dates
         .iter()
         .all(|day| day.operation == FinancialOperationV1::Clear {})
   );
   reopened.pool.close().await;
}
