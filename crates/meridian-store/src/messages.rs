use uuid::Uuid;

use crate::{
   AgentRegistration,
   GameV1,
   MessageId,
   OutboxError,
   SqliteTransaction,
   SyncEnvelopeV1,
};

/// Queues an envelope and returns its message ID within the caller's
/// transaction. The caller commits or rolls back the transaction with the
/// related writes.
pub async fn enqueue_in_transaction(
   transaction: &mut SqliteTransaction<'_>,
   source_batch_process_id: i64,
   games: Vec<GameV1>,
) -> Result<MessageId, OutboxError> {
   let registration = AgentRegistration::load(&mut **transaction)
      .await?
      .ok_or(OutboxError::AgentNotRegistered)?;
   let message_id = MessageId::from(Uuid::new_v4());
   let envelope = SyncEnvelopeV1::new(
      registration.studio_id,
      registration.agent_id,
      message_id,
      games,
   );
   let payload = serde_json::to_string(&envelope)?;

   sqlx::query(
      "INSERT INTO mer_outbox_message (source_batch_process_id, payload, delivery_state_id)
       VALUES (?1, ?2, (
          SELECT delivery_state_id FROM mer_delivery_state
          WHERE name = 'pending' ORDER BY delivery_state_id LIMIT 1
       ))",
   )
   .bind(source_batch_process_id)
   .bind(payload)
   .execute(&mut **transaction)
   .await?;
   Ok(message_id)
}
