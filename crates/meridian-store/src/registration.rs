use sqlx::{
   Executor,
   Sqlite,
   Transaction,
};
use uuid::Uuid;

use crate::{
   AgentId,
   OutboxError,
   StudioId,
};

/// The enrollment identity bound to a local database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AgentRegistration {
   pub studio_id: StudioId,
   pub agent_id:  AgentId,
}

impl AgentRegistration {
   pub(crate) async fn load<'e>(
      executor: impl Executor<'e, Database = Sqlite>,
   ) -> Result<Option<Self>, OutboxError> {
      let row: Option<(String, String)> = sqlx::query_as(
         "SELECT studio_id, agent_id FROM mer_agent_registration WHERE registration_id = 1",
      )
      .fetch_optional(executor)
      .await?;
      row.map(|(studio_id, agent_id)| {
         Ok(Self {
            studio_id: StudioId::new(studio_id),
            agent_id:  Uuid::parse_str(&agent_id)
               .map_err(OutboxError::InvalidRegisteredAgentId)?
               .into(),
         })
      })
      .transpose()
   }

   pub(crate) async fn bind(
      &self,
      transaction: &mut Transaction<'_, Sqlite>,
   ) -> Result<(), OutboxError> {
      sqlx::query(
         "INSERT INTO mer_agent_registration (registration_id, studio_id, agent_id)
          VALUES (1, ?1, ?2) ON CONFLICT (registration_id) DO NOTHING",
      )
      .bind(self.studio_id.as_str())
      .bind(Uuid::from(self.agent_id).to_string())
      .execute(&mut **transaction)
      .await?;

      if Self::load(&mut **transaction).await?.as_ref() == Some(self) {
         Ok(())
      } else {
         Err(OutboxError::RegistrationConflict)
      }
   }
}
