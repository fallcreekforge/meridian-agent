use uuid::Uuid;

use super::support::TestDatabase;
use crate::{
   AgentRegistration,
   BatchProcessHandler,
   GameV1,
   Outbox,
   OutboxError,
   Platform,
   PlatformGameId,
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
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let mut transaction = outbox.begin_write().await.unwrap();
   let batch_id = BatchProcessHandler
      .open_batch_process(&mut transaction, Platform::Steam, "ingestion")
      .await
      .unwrap();
   transaction.commit().await.unwrap();
   assert!(matches!(
      outbox.enqueue(batch_id, Vec::new()).await,
      Err(OutboxError::AgentNotRegistered)
   ));

   let registration = sample_registration();
   outbox.register_agent(&registration).await.unwrap();
   let games = vec![GameV1 {
      platform:         Platform::Steam,
      platform_game_id: PlatformGameId::new("synthetic_game"),
      name:             String::from("Synthetic game"),
   }];
   let message_id = outbox.enqueue(batch_id, games.clone()).await.unwrap();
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
