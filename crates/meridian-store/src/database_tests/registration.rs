use uuid::Uuid;

use super::support::TestDatabase;
use crate::{
   AgentRegistration,
   BatchProcessHandler,
   BatchProcessType,
   GameV1,
   Outbox,
   OutboxError,
   Platform,
   PlatformGameId,
   SqliteSteamIngest,
   SteamIngest,
   StudioId,
   SyncEnvelopeV1,
};

fn sample_registration() -> AgentRegistration {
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
   let ingest: &dyn SteamIngest = &SqliteSteamIngest;
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let mut transaction = outbox.begin_write().await.unwrap();
   let batch_id = BatchProcessHandler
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
      ingest.enqueue_message(&mut transaction, batch_id).await,
      Err(OutboxError::AgentNotRegistered)
   ));
   transaction.rollback().await.unwrap();

   let registration = sample_registration();
   outbox.register_agent(&registration).await.unwrap();
   let games = vec![GameV1 {
      platform:         Platform::Steam,
      platform_game_id: PlatformGameId::new("42"),
      name:             String::from("Synthetic game"),
   }];
   let mut transaction = outbox.begin_write().await.unwrap();
   let other_batch_id = BatchProcessHandler
      .open_batch_process(
         &mut transaction,
         Platform::Steam,
         BatchProcessType::FinancialIngestion,
      )
      .await
      .unwrap();
   sqlx::query(
      "INSERT INTO mer_application (application_id, steam_app_id, steam_app_name)
       VALUES (1, 42, 'Synthetic game'), (2, 43, 'Game from a different batch')",
   )
   .execute(&mut *transaction)
   .await
   .unwrap();
   sqlx::query(
      "INSERT INTO steam_detailed_sales_result (application_id, batch_process_id, date)
       VALUES (1, ?1, '2026-11-01'), (1, ?1, '2026-11-02'), (2, ?2, '2026-11-01')",
   )
   .bind(batch_id)
   .bind(other_batch_id)
   .execute(&mut *transaction)
   .await
   .unwrap();
   let message_id = ingest
      .enqueue_message(&mut transaction, batch_id)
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
   assert_eq!(source_batch_id, batch_id);
   assert_eq!(state, "pending");
   assert_eq!(
      envelope,
      SyncEnvelopeV1::new(
         registration.studio_id,
         registration.agent_id,
         message_id,
         games
      )
   );
   reopened.pool.close().await;
}
