use std::mem;

use uuid::Uuid;

use crate::{
   AgentRegistration,
   ApplicationFinancialsV1,
   DailyFinancialsV1,
   FinancialOperationV1,
   FinancialRecordV1,
   GameV1,
   MessageId,
   OutboxError,
   PayloadV1,
   ProtocolVersion,
   SteamFinancialsV1,
   SyncEnvelopeV1,
};

pub(super) const MAX_BYTES: usize = 1024 * 1024;

type Applications = Vec<ApplicationFinancialsV1>;

pub(super) struct EnvelopeBatch {
   header:    SyncEnvelopeV1,
   capacity:  usize,
   completed: Vec<Applications>,
   current:   Applications,
   used:      usize,
}

impl EnvelopeBatch {
   pub(super) fn new(
      registration: AgentRegistration,
      batch_id: Uuid,
      previous: u64,
      next: u64,
   ) -> Result<Self, OutboxError> {
      // UUIDs have fixed width. Reserve the widest sequence and count so
      // assigning the final numbers cannot push an envelope over the limit.
      let header = SyncEnvelopeV1 {
         protocol_version: ProtocolVersion::V1,
         studio_id: registration.studio_id,
         agent_id: registration.agent_id,
         message_id: Uuid::nil().into(),
         batch_id,
         sequence: u32::MAX,
         envelope_count: u32::MAX,
         payload: PayloadV1::SteamFinancials(SteamFinancialsV1 {
            previous_highwatermark: previous,
            highwatermark:          next,
            applications:           Vec::new(),
         }),
      };
      let capacity = MAX_BYTES
         .checked_sub(serde_json::to_vec(&header)?.len())
         .ok_or(OutboxError::EnvelopeTooLarge)?;
      Ok(Self {
         header,
         capacity,
         completed: Vec::new(),
         current: Vec::new(),
         used: 0,
      })
   }

   fn flush(&mut self) {
      if !self.current.is_empty() {
         self.completed.push(mem::take(&mut self.current));
         self.used = 0;
      }
   }

   pub(super) fn push(
      &mut self,
      game: &GameV1,
      date: &str,
      records: Vec<FinancialRecordV1>,
   ) -> Result<(), OutboxError> {
      let application = ApplicationFinancialsV1 {
         game:  game.clone(),
         dates: Vec::new(),
      };
      let app_bytes = serde_json::to_vec(&application)?.len();
      let mut day = DailyFinancialsV1 {
         date:      date.to_owned(),
         operation: if records.is_empty() {
            FinancialOperationV1::Clear {}
         } else {
            FinancialOperationV1::Replace {
               records: Vec::new(),
            }
         },
      };
      // The empty arrays already include both brackets. Additional elements
      // cost their compact JSON length and one comma between neighbours.
      let mut lengths = Vec::with_capacity(records.len());
      let mut day_bytes = serde_json::to_vec(&day)?.len();
      for record in &records {
         let bytes = serde_json::to_vec(record)?.len();
         day_bytes += usize::from(!lengths.is_empty()) + bytes;
         lengths.push(bytes);
      }
      if app_bytes + day_bytes > self.capacity {
         self.flush();
         if records.len() < 2 {
            return Err(OutboxError::EnvelopeTooLarge);
         }
         return self.fragment(game, app_bytes, day.date, records.into_iter().zip(lengths));
      }
      if !records.is_empty() {
         day.operation = FinancialOperationV1::Replace { records };
      }
      if let Some(last) = self.current.last_mut()
         && last.game == *game
         && self.used + 1 + day_bytes <= self.capacity
      {
         last.dates.push(day);
         self.used += 1 + day_bytes;
         return Ok(());
      }
      let bytes = app_bytes + day_bytes;
      if self.used + usize::from(!self.current.is_empty()) + bytes > self.capacity {
         self.flush();
      }
      self.used += usize::from(!self.current.is_empty()) + bytes;
      self.current.push(ApplicationFinancialsV1 {
         dates: vec![day],
         ..application
      });
      Ok(())
   }

   fn fragment(
      &mut self,
      game: &GameV1,
      app_bytes: usize,
      date: String,
      records: impl Iterator<Item = (FinancialRecordV1, usize)>,
   ) -> Result<(), OutboxError> {
      let empty = DailyFinancialsV1 {
         date,
         operation: FinancialOperationV1::ReplaceFragment {
            fragment_number: u32::MAX,
            fragment_count:  u32::MAX,
            records:         Vec::new(),
         },
      };
      let capacity = self
         .capacity
         .checked_sub(app_bytes + serde_json::to_vec(&empty)?.len())
         .ok_or(OutboxError::EnvelopeTooLarge)?;
      let mut parts = Vec::new();
      let mut part = Vec::new();
      let mut used = 0;
      for (record, bytes) in records {
         if bytes > capacity {
            return Err(OutboxError::EnvelopeTooLarge);
         }
         if used + usize::from(!part.is_empty()) + bytes > capacity {
            parts.push(mem::take(&mut part));
            used = 0;
         }
         used += usize::from(!part.is_empty()) + bytes;
         part.push(record);
      }
      parts.push(part);
      let fragment_count = count(parts.len())?;
      for (fragment_number, records) in (1..=fragment_count).zip(parts) {
         let day = DailyFinancialsV1 {
            date:      empty.date.clone(),
            operation: FinancialOperationV1::ReplaceFragment {
               fragment_number,
               fragment_count,
               records,
            },
         };
         self.completed.push(vec![ApplicationFinancialsV1 {
            game:  game.clone(),
            dates: vec![day],
         }]);
      }
      Ok(())
   }

   pub(super) fn finish(
      mut self,
   ) -> Result<impl Iterator<Item = Result<(MessageId, String), OutboxError>>, OutboxError> {
      self.flush();
      // A checkpoint can advance without any changed dates.
      if self.completed.is_empty() {
         self.completed.push(Vec::new());
      }
      let mut envelope = self.header;
      envelope.envelope_count = count(self.completed.len())?;
      Ok((1..=envelope.envelope_count)
         .zip(self.completed)
         .map(move |(sequence, applications)| {
            envelope.sequence = sequence;
            envelope.message_id = Uuid::new_v4().into();
            let PayloadV1::SteamFinancials(ref mut financials) = envelope.payload;
            financials.applications = applications;
            let payload = serde_json::to_string(&envelope)?;
            if payload.len() > MAX_BYTES {
               return Err(OutboxError::EnvelopeTooLarge);
            }
            Ok((envelope.message_id, payload))
         }))
   }
}

fn count(value: usize) -> Result<u32, OutboxError> {
   u32::try_from(value).map_err(|_| OutboxError::EnvelopeTooLarge)
}
