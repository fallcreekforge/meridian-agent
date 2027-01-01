use std::collections::{
   HashMap,
   HashSet,
};

use uuid::Uuid;

use super::{
   SteamPendingCoverage,
   envelopes::MAX_BYTES,
   queries,
};
use crate::{
   AgentRegistration,
   FinancialOperationV1,
   MessageId,
   OutboxError,
   PayloadV1,
   Platform,
   PlatformGameId,
   SqliteTransaction,
   SyncEnvelopeV1,
};

pub(super) async fn pending_coverage(
   transaction: &mut SqliteTransaction<'_>,
   from: u64,
   names: &HashSet<String>,
) -> Result<SteamPendingCoverage, OutboxError> {
   let mut batches = queries::pending_batches(transaction).await?;
   let through = batches
      .iter()
      .map(|batch| batch.end)
      .max()
      .unwrap_or_default();
   let mut coverage = SteamPendingCoverage {
      through,
      complete: false,
   };
   let mut selection = Vec::new();
   if batches.iter().any(|batch| batch.selection.is_some()) {
      let games = queries::configured_games(transaction, names).await?;
      let ids = queries::selection_ids(&games)?;
      selection = games
         .into_iter()
         .map(|(_, game)| game.platform_game_id)
         .collect();
      if batches
         .iter()
         .any(|batch| batch.selection.as_ref().is_some_and(|saved| saved != &ids))
      {
         return Err(OutboxError::SteamScopeMismatch);
      }
   }
   batches.retain(|batch| batch.end > from);
   batches.sort_unstable_by_key(|batch| batch.start);
   let mut cursor = from;
   let mut messages = HashSet::new();
   for batch in batches {
      if batch.start != cursor
         || !batch.eligible
         || batch.selection.is_none()
         || !complete_batch(transaction, &batch, &selection, &mut messages).await?
      {
         return Ok(coverage);
      }
      cursor = batch.end;
   }
   coverage.complete = true;
   Ok(coverage)
}

async fn complete_batch(
   transaction: &mut SqliteTransaction<'_>,
   batch: &queries::PendingBatch,
   selection: &[PlatformGameId],
   messages: &mut HashSet<MessageId>,
) -> Result<bool, OutboxError> {
   let Some(registration) = AgentRegistration::load(&mut **transaction).await? else {
      return Ok(false);
   };
   let rows = queries::batch_messages(transaction, batch.id).await?;
   let Ok(count) = u32::try_from(rows.len()) else {
      return Ok(false);
   };
   let mut sequences = HashSet::new();
   let mut dates = HashMap::new();
   for (payload, state) in rows {
      if state != "pending" || payload.len() > MAX_BYTES {
         return Ok(false);
      }
      let Ok(envelope) = serde_json::from_str::<SyncEnvelopeV1>(&payload) else {
         return Ok(false);
      };
      let PayloadV1::SteamFinancials(financials) = envelope.payload;
      if envelope.studio_id != registration.studio_id
         || envelope.agent_id != registration.agent_id
         || envelope.batch_id.as_bytes().as_slice() != batch.uuid
         || Uuid::from(envelope.message_id).is_nil()
         || !messages.insert(envelope.message_id)
         || envelope.envelope_count != count
         || !(1..=count).contains(&envelope.sequence)
         || !sequences.insert(envelope.sequence)
         || financials.previous_highwatermark != batch.start
         || financials.highwatermark != batch.end
         || (financials.applications.is_empty() && count != 1)
      {
         return Ok(false);
      }
      for app in financials.applications {
         let id = app.game.platform_game_id;
         if app.game.platform != Platform::Steam || !selection.contains(&id) || app.dates.is_empty()
         {
            return Ok(false);
         }
         for day in app.dates {
            let parts = dates
               .entry((id.clone(), day.date))
               .or_insert_with(Parts::default);
            if !parts.insert(day.operation) {
               return Ok(false);
            }
         }
      }
   }
   let collected: HashSet<_> = queries::batch_dates(transaction, batch.id)
      .await?
      .into_iter()
      .collect();
   Ok(count > 0
      && dates.len() == selection.len() * collected.len()
      && dates.iter().all(|(&(_, ref date), parts)| {
         collected.contains(date) && parts.numbers.len() == parts.count as usize
      }))
}

#[derive(Default)]
struct Parts {
   count:   u32,
   numbers: HashSet<u32>,
}

impl Parts {
   fn insert(&mut self, operation: FinancialOperationV1) -> bool {
      let (number, count) = match operation {
         FinancialOperationV1::Clear {} => (1, 1),
         FinancialOperationV1::Replace { records } if !records.is_empty() => (1, 1),
         FinancialOperationV1::ReplaceFragment {
            fragment_number,
            fragment_count,
            records,
         } if !records.is_empty() && fragment_count > 1 => (fragment_number, fragment_count),
         _ => return false,
      };
      if self.count == 0 {
         self.count = count;
      }
      self.count == count && (1..=count).contains(&number) && self.numbers.insert(number)
   }
}
