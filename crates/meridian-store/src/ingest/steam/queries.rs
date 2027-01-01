use std::collections::{
   HashMap,
   HashSet,
   hash_map::Entry,
};

use sqlx::{
   QueryBuilder,
   Row as _,
   Sqlite,
   sqlite::SqliteRow,
};

use super::{
   SteamDestinationCheckpoint,
   SteamRepair,
   SteamSalesDate,
};
use crate::{
   BatchProcessIdentity,
   FinancialRecordV1,
   GameV1,
   OutboxError,
   Platform,
   PlatformGameId,
   SqliteTransaction,
};

pub(super) async fn committed_watermark(
   connection: &mut sqlx::SqliteConnection,
) -> Result<Option<String>, sqlx::Error> {
   sqlx::query_scalar(
      "SELECT w.value FROM steam_partner_highwatermark AS w
       JOIN mer_batch_process AS b USING (batch_process_id)
       JOIN mer_batch_process_status AS s USING (batch_process_status_id)
       JOIN mer_batch_process_type AS t USING (batch_process_type_id)
       JOIN mer_platform AS p USING (platform_id)
       WHERE p.name = 'steam' AND t.name = 'financial_ingestion'
         AND s.name = 'successful' AND b.process_end IS NOT NULL
       ORDER BY w.partner_highwatermark_id DESC LIMIT 1",
   )
   .fetch_optional(connection)
   .await
}

pub(super) struct PendingBatch {
   pub id:        i64,
   pub uuid:      Vec<u8>,
   pub start:     u64,
   pub end:       u64,
   pub selection: Option<String>,
   pub eligible:  bool,
}

/// Include the latest successful range even if every message has disappeared.
/// Older ranges matter only while they still have pending messages.
pub(super) async fn pending_batches(
   transaction: &mut SqliteTransaction<'_>,
) -> Result<Vec<PendingBatch>, OutboxError> {
   type RangeRow = (i64, Vec<u8>, String, String, Option<String>, bool);
   let rows: Vec<RangeRow> = sqlx::query_as(
      "WITH ranges AS (
          SELECT w.*, b.batch_process_uuid,
                 (s.name = 'successful' AND b.process_end IS NOT NULL
                  AND p.name = 'steam' AND t.name = 'financial_ingestion') AS eligible
          FROM steam_partner_highwatermark w
          JOIN mer_batch_process b USING (batch_process_id)
          JOIN mer_batch_process_status s USING (batch_process_status_id)
          JOIN mer_batch_process_type t USING (batch_process_type_id)
          JOIN mer_platform p USING (platform_id)
       )
       SELECT r.batch_process_id, r.batch_process_uuid, r.previous_value, r.value,
              r.application_ids, r.eligible
       FROM ranges r
       WHERE r.partner_highwatermark_id = (
          SELECT max(partner_highwatermark_id) FROM ranges WHERE eligible
       )
          OR EXISTS (SELECT 1 FROM mer_outbox_message m
                     JOIN mer_delivery_state d USING (delivery_state_id)
                     WHERE m.source_batch_process_id = r.batch_process_id AND d.name = 'pending')",
   )
   .fetch_all(&mut **transaction)
   .await?;
   rows
      .into_iter()
      .map(|(id, uuid, start, end, selection, eligible)| {
         let start = start
            .parse()
            .map_err(|_| OutboxError::InvalidSteamWatermark)?;
         let end = end
            .parse()
            .map_err(|_| OutboxError::InvalidSteamWatermark)?;
         if start >= end {
            return Err(OutboxError::InvalidSteamWatermark);
         }
         Ok(PendingBatch {
            id,
            uuid,
            start,
            end,
            selection,
            eligible,
         })
      })
      .collect()
}

pub(super) async fn batch_messages(
   transaction: &mut SqliteTransaction<'_>,
   batch_id: i64,
) -> Result<Vec<(String, String)>, OutboxError> {
   Ok(sqlx::query_as(
      "SELECT m.payload, d.name FROM mer_outbox_message m
       JOIN mer_delivery_state d USING (delivery_state_id)
       WHERE m.source_batch_process_id = ?1",
   )
   .bind(batch_id)
   .fetch_all(&mut **transaction)
   .await?)
}

pub(super) async fn batch_dates(
   transaction: &mut SqliteTransaction<'_>,
   batch_id: i64,
) -> Result<Vec<String>, OutboxError> {
   Ok(
      sqlx::query_scalar("SELECT date FROM steam_collected_date WHERE batch_process_id = ?1")
         .bind(batch_id)
         .fetch_all(&mut **transaction)
         .await?,
   )
}

pub(super) async fn database_path(
   transaction: &mut SqliteTransaction<'_>,
) -> Result<String, sqlx::Error> {
   sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name = 'main' AND file <> ''")
      .fetch_one(&mut **transaction)
      .await
}

pub(super) async fn destination_checkpoint(
   transaction: &mut SqliteTransaction<'_>,
   application_names: &HashSet<String>,
) -> Result<Option<SteamDestinationCheckpoint>, OutboxError> {
   let Some(row) = sqlx::query(
      "SELECT value, verified_value, regression_batch_process_id, required_through, \
       application_ids
       FROM steam_destination_highwatermark WHERE destination_highwatermark_id = 1",
   )
   .fetch_optional(&mut **transaction)
   .await?
   else {
      return Ok(None);
   };
   let ids: String = row.try_get("application_ids")?;
   if ids != checkpoint_ids(transaction, application_names).await? {
      return Err(OutboxError::SteamScopeMismatch);
   }
   let parse = |value: String| {
      value
         .parse::<u64>()
         .map_err(|_| OutboxError::InvalidSteamWatermark)
   };
   let acknowledged = parse(row.try_get("value")?)?;
   let verified = parse(row.try_get("verified_value")?)?;
   let repair = match (
      row.try_get("regression_batch_process_id")?,
      row.try_get("required_through")?,
   ) {
      (None, None) => None,
      (Some(batch_id), Some(value)) => {
         Some(SteamRepair {
            batch_id,
            required_through: parse(value)?,
         })
      },
      _ => return Err(OutboxError::InvalidSteamWatermark),
   };
   if verified > acknowledged
      || repair.is_some_and(|r| r.required_through <= verified || r.required_through < acknowledged)
   {
      return Err(OutboxError::InvalidSteamWatermark);
   }
   Ok(Some(SteamDestinationCheckpoint {
      verified,
      acknowledged,
      repair,
   }))
}

async fn checkpoint_ids(
   transaction: &mut SqliteTransaction<'_>,
   names: &HashSet<String>,
) -> Result<String, OutboxError> {
   if names.is_empty() {
      return selection_ids(&[]);
   }
   selection_ids(&configured_games(transaction, names).await?)
}

pub(super) async fn save_destination_checkpoint(
   transaction: &mut SqliteTransaction<'_>,
   checkpoint: SteamDestinationCheckpoint,
   application_names: &HashSet<String>,
) -> Result<(), OutboxError> {
   let ids = checkpoint_ids(transaction, application_names).await?;
   let result = sqlx::query(
      "INSERT INTO steam_destination_highwatermark
         (destination_highwatermark_id, value, verified_value, regression_batch_process_id,
          required_through, application_ids)
       VALUES (1, ?1, ?2, ?3, ?4, ?5) ON CONFLICT (destination_highwatermark_id)
       DO UPDATE SET value = excluded.value, verified_value = excluded.verified_value,
                     regression_batch_process_id = excluded.regression_batch_process_id,
                     required_through = excluded.required_through
       WHERE application_ids = excluded.application_ids",
   )
   .bind(checkpoint.acknowledged.to_string())
   .bind(checkpoint.verified.to_string())
   .bind(checkpoint.repair.map(|r| r.batch_id))
   .bind(checkpoint.repair.map(|r| r.required_through.to_string()))
   .bind(ids)
   .execute(&mut **transaction)
   .await?;
   if result.rows_affected() == 0 {
      return Err(OutboxError::SteamScopeMismatch);
   }
   Ok(())
}

pub(super) fn selection_ids(games: &[(i64, GameV1)]) -> Result<String, OutboxError> {
   let ids = games
      .iter()
      .map(|entry| &entry.1.platform_game_id)
      .collect::<Vec<_>>();
   Ok(serde_json::to_string(&ids)?)
}

pub(super) async fn bind_selection(
   transaction: &mut SqliteTransaction<'_>,
   batch_id: i64,
   ids: &str,
) -> Result<(), OutboxError> {
   sqlx::query(
      "UPDATE steam_partner_highwatermark SET application_ids = ?2
       WHERE batch_process_id = ?1",
   )
   .bind(batch_id)
   .bind(ids)
   .execute(&mut **transaction)
   .await?;
   Ok(())
}

pub(super) async fn supersede_pending(
   transaction: &mut SqliteTransaction<'_>,
   through: u64,
   replacement: Option<i64>,
) -> Result<(), OutboxError> {
   let batches: Vec<(i64, String)> = sqlx::query_as(
      "SELECT DISTINCT w.batch_process_id, w.value FROM steam_partner_highwatermark w
       JOIN mer_outbox_message m ON m.source_batch_process_id = w.batch_process_id
       JOIN mer_delivery_state d USING (delivery_state_id)
       WHERE d.name = 'pending'",
   )
   .fetch_all(&mut **transaction)
   .await?;
   for (id, value) in batches {
      let end = value
         .parse::<u64>()
         .map_err(|_| OutboxError::InvalidSteamWatermark)?;
      if end <= through && Some(id) != replacement {
         sqlx::query(
            "UPDATE mer_outbox_message
             SET delivery_state_id = (SELECT delivery_state_id FROM mer_delivery_state WHERE name \
             = 'superseded'),
                 superseded_by_batch_id = ?2
             WHERE source_batch_process_id = ?1 AND delivery_state_id =
                (SELECT delivery_state_id FROM mer_delivery_state WHERE name = 'pending')",
         )
         .bind(id)
         .bind(replacement)
         .execute(&mut **transaction)
         .await?;
      }
   }
   if let Some(id) = replacement {
      sqlx::query(
         "UPDATE steam_partner_highwatermark SET repair_reason =
            (SELECT CASE WHEN value != verified_value THEN 'destination_regression' ELSE \
          'pending_gap' END
             FROM steam_destination_highwatermark)
          WHERE batch_process_id = ?1",
      )
      .bind(id)
      .execute(&mut **transaction)
      .await?;
   }
   Ok(())
}

pub(super) async fn replace_sales_date(
   transaction: &mut SqliteTransaction<'_>,
   batch_process_id: i64,
   sales: &SteamSalesDate,
) -> Result<(), OutboxError> {
   let count = i64::try_from(sales.rows.len()).map_err(|_| OutboxError::InvalidSteamSale)?;
   sqlx::query(
      "INSERT INTO steam_collected_date (batch_process_id, date, record_count)
       SELECT b.batch_process_id, ?2, ?3 FROM mer_batch_process AS b
       JOIN mer_batch_process_type AS t USING (batch_process_type_id)
       JOIN mer_batch_process_status AS s USING (batch_process_status_id)
       JOIN mer_platform AS p USING (platform_id)
       WHERE b.batch_process_id = ?1 AND p.name = 'steam' AND t.name = 'financial_ingestion'
         AND s.name = 'open' AND b.process_end IS NULL
       RETURNING collected_date_id",
   )
   .bind(batch_process_id)
   .bind(&sales.date)
   .bind(count)
   .fetch_one(&mut **transaction)
   .await?;

   sqlx::query("DELETE FROM steam_detailed_sales_result WHERE date = ?1")
      .bind(&sales.date)
      .execute(&mut **transaction)
      .await?;

   let mut applications = HashMap::new();
   // Keep each multi-row statement below SQLite's parameter limit.
   for chunk in sales.rows.chunks(256) {
      let mut rows = Vec::with_capacity(chunk.len());
      for row in chunk {
         let (app_id, name) = row.application().ok_or(OutboxError::InvalidSteamSale)?;
         let local_id = match applications.entry(app_id) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
               let id: i64 = sqlx::query_scalar(
                  "INSERT INTO mer_application (steam_app_id, steam_app_name) VALUES (?1, ?2)
                   ON CONFLICT (steam_app_id) DO UPDATE SET
                     steam_app_name = COALESCE(
                        mer_application.steam_app_name, excluded.steam_app_name
                     )
                   RETURNING application_id",
               )
               .bind(app_id)
               .bind(name)
               .fetch_one(&mut **transaction)
               .await?;
               entry.insert(id);
               id
            },
         };
         let discounts = row
            .discounts
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(OutboxError::SteamDiscountEncoding)?;
         rows.push((local_id, row, discounts));
      }
      let mut insert = QueryBuilder::<Sqlite>::new(
         "INSERT INTO steam_detailed_sales_result (
            application_id, batch_process_id, date, partnerid, partner_name, line_item_type,
            package_id, package_name, bundle_id, bundle_name, app_id, app_name, game_item_id,
            game_item_description, game_item_category, package_sale_type, key_request_id,
            key_request_notes, game_code_id, game_code_description, territory_code_id,
            territory_code_description, platform, country_code, country_name, region,
            base_price, sale_price, currency, combined_discount_id, combined_discount_name,
            total_discount_percentage, discounts_json, gross_units_sold, gross_units_returned,
            gross_sales_usd, gross_returns_usd, net_tax_usd, gross_units_activated,
            view_grant_partnerid, view_grant_partner_name, net_units_sold, net_sales_usd,
            avg_sale_price_usd, primary_appid, primary_app_name, additional_revenue_share_tier
         ) ",
      );
      insert.push_values(rows, |mut values, (local_id, row, discounts)| {
         values
            .push_bind(local_id)
            .push_bind(batch_process_id)
            .push_bind(&sales.date)
            .push_bind(row.partnerid)
            .push_bind(row.partner_name.as_deref())
            .push_bind(row.line_item_type.as_str())
            .push_bind(row.package_id)
            .push_bind(row.package_name.as_deref())
            .push_bind(row.bundle_id)
            .push_bind(row.bundle_name.as_deref())
            .push_bind(row.app_id)
            .push_bind(row.app_name.as_deref())
            .push_bind(row.game_item_id)
            .push_bind(row.game_item_description.as_deref())
            .push_bind(row.game_item_category.as_deref())
            .push_bind(row.package_sale_type.as_deref())
            .push_bind(row.key_request_id)
            .push_bind(row.key_request_notes.as_deref())
            .push_bind(row.game_code_id)
            .push_bind(row.game_code_description.as_deref())
            .push_bind(row.territory_code_id)
            .push_bind(row.territory_code_description.as_deref())
            .push_bind(row.platform.as_deref())
            .push_bind(row.country_code.as_deref())
            .push_bind(row.country_name.as_deref())
            .push_bind(row.region.as_deref())
            .push_bind(row.base_price)
            .push_bind(row.sale_price)
            .push_bind(row.currency.as_deref())
            .push_bind(row.combined_discount_id)
            .push_bind(row.combined_discount_name.as_deref())
            .push_bind(row.total_discount_percentage)
            .push_bind(discounts)
            .push_bind(row.gross_units_sold)
            .push_bind(row.gross_units_returned)
            .push_bind(row.gross_sales_usd.as_deref())
            .push_bind(row.gross_returns_usd.as_deref())
            .push_bind(row.net_tax_usd.as_deref())
            .push_bind(row.gross_units_activated)
            .push_bind(row.view_grant_partnerid)
            .push_bind(row.view_grant_partner_name.as_deref())
            .push_bind(row.net_units_sold)
            .push_bind(row.net_sales_usd.as_deref())
            .push_bind(row.avg_sale_price_usd.as_deref())
            .push_bind(row.primary_appid)
            .push_bind(row.primary_app_name.as_deref())
            .push_bind(row.additional_revenue_share_tier);
      });
      insert.build().execute(&mut **transaction).await?;
   }
   Ok(())
}

pub(super) async fn insert_watermark(
   transaction: &mut SqliteTransaction<'_>,
   batch_id: i64,
   previous: u64,
   next: u64,
) -> Result<(), OutboxError> {
   if previous >= next {
      return Err(OutboxError::InvalidSteamWatermark);
   }
   sqlx::query(
      "INSERT INTO steam_partner_highwatermark (batch_process_id, previous_value, value)
       VALUES (?1, ?2, ?3)",
   )
   .bind(batch_id)
   .bind(previous.to_string())
   .bind(next.to_string())
   .execute(&mut **transaction)
   .await?;
   Ok(())
}

pub(super) async fn batch_range(
   transaction: &mut SqliteTransaction<'_>,
   batch: BatchProcessIdentity,
) -> Result<(u64, u64), OutboxError> {
   let (previous, next): (String, String) = sqlx::query_as(
      "SELECT w.previous_value, w.value FROM steam_partner_highwatermark AS w
       JOIN mer_batch_process AS b USING (batch_process_id)
       JOIN mer_batch_process_status AS s USING (batch_process_status_id)
       JOIN mer_batch_process_type AS t USING (batch_process_type_id)
       JOIN mer_platform AS p USING (platform_id)
       WHERE b.batch_process_id = ?1 AND b.batch_process_uuid = ?2
         AND p.name = 'steam' AND t.name = 'financial_ingestion'
         AND s.name = 'open' AND b.process_end IS NULL
         AND NOT EXISTS (SELECT 1 FROM mer_outbox_message WHERE source_batch_process_id = ?1)",
   )
   .bind(batch.id)
   .bind(batch.uuid.as_bytes().as_slice())
   .fetch_one(&mut **transaction)
   .await?;
   match (previous.parse(), next.parse()) {
      (Ok(start), Ok(end)) if start < end => Ok((start, end)),
      _ => Err(OutboxError::InvalidSteamWatermark),
   }
}

pub(super) async fn configured_games(
   transaction: &mut SqliteTransaction<'_>,
   names: &HashSet<String>,
) -> Result<Vec<(i64, GameV1)>, OutboxError> {
   let games: Vec<(i64, Option<i64>, String)> = sqlx::query_as(
      "SELECT a.application_id, a.steam_app_id, a.steam_app_name
       FROM mer_application AS a JOIN json_each(?1) AS names ON names.value = a.steam_app_name
       GROUP BY a.steam_app_name HAVING COUNT(*) = 1
       ORDER BY a.steam_app_id",
   )
   .bind(serde_json::to_string(names)?)
   .fetch_all(&mut **transaction)
   .await?;
   if games.is_empty() || games.len() != names.len() {
      return Err(OutboxError::UnresolvedSteamApplication);
   }
   games
      .into_iter()
      .map(|(local_id, app_id, name)| {
         let id = app_id
            .and_then(|id| u32::try_from(id).ok())
            .filter(|id| *id != 0)
            .ok_or(OutboxError::UnresolvedSteamApplication)?;
         Ok((local_id, GameV1 {
            platform: Platform::Steam,
            platform_game_id: PlatformGameId::new(id.to_string()),
            name,
         }))
      })
      .collect()
}

/// Verify partner-wide counts before any application filtering can imply a
/// clear.
pub(super) async fn collected_dates(
   transaction: &mut SqliteTransaction<'_>,
   batch_id: i64,
) -> Result<Vec<String>, OutboxError> {
   let dates: Vec<(String, Option<i64>, i64)> = sqlx::query_as(
      "WITH collected AS (
           SELECT date, record_count FROM steam_collected_date WHERE batch_process_id = ?1
       ), sales AS (
           SELECT date, COUNT(*) AS actual FROM steam_detailed_sales_result
           WHERE batch_process_id = ?1 GROUP BY date
       )
       SELECT date, record_count, COALESCE(actual, 0)
       FROM collected FULL JOIN sales USING (date) ORDER BY date",
   )
   .bind(batch_id)
   .fetch_all(&mut **transaction)
   .await?;
   dates
      .into_iter()
      .map(|(date, expected, actual)| {
         (expected == Some(actual))
            .then_some(date)
            .ok_or(OutboxError::IncompleteSteamCollection)
      })
      .collect()
}

pub(super) async fn sales_by_date(
   transaction: &mut SqliteTransaction<'_>,
   batch_id: i64,
   application_id: i64,
) -> Result<HashMap<String, Vec<FinancialRecordV1>>, OutboxError> {
   let rows = sqlx::query(
      "SELECT date, partnerid, partner_name, line_item_type, package_id, package_name, bundle_id,
              bundle_name, app_id, app_name, game_item_id, game_item_description,
              game_item_category, package_sale_type, key_request_id, game_code_id,
              game_code_description,
              territory_code_id, territory_code_description, platform, country_code, country_name,
              region, base_price, sale_price, currency, combined_discount_id,
              combined_discount_name, total_discount_percentage, discounts_json,
              gross_units_sold, gross_units_returned,
              gross_sales_usd, gross_returns_usd, net_tax_usd, gross_units_activated,
              view_grant_partnerid, view_grant_partner_name, net_units_sold, net_sales_usd,
              avg_sale_price_usd, primary_appid, primary_app_name, additional_revenue_share_tier
       FROM steam_detailed_sales_result
       WHERE batch_process_id = ?1 AND application_id = ?2
       ORDER BY date, detailed_sales_result_id",
   )
   .bind(batch_id)
   .bind(application_id)
   .fetch_all(&mut **transaction)
   .await?;
   let mut by_date = HashMap::<String, Vec<FinancialRecordV1>>::new();
   for row in rows {
      by_date
         .entry(row.try_get("date")?)
         .or_default()
         .push(financial_record(&row)?);
   }
   Ok(by_date)
}

fn financial_record(row: &SqliteRow) -> Result<FinancialRecordV1, OutboxError> {
   Ok(FinancialRecordV1 {
      partnerid:                     row.try_get("partnerid")?,
      partner_name:                  row.try_get("partner_name")?,
      line_item_type:                row.try_get("line_item_type")?,
      package_id:                    row.try_get("package_id")?,
      package_name:                  row.try_get("package_name")?,
      bundle_id:                     row.try_get("bundle_id")?,
      bundle_name:                   row.try_get("bundle_name")?,
      app_id:                        row.try_get("app_id")?,
      app_name:                      row.try_get("app_name")?,
      game_item_id:                  row.try_get("game_item_id")?,
      game_item_description:         row.try_get("game_item_description")?,
      game_item_category:            row.try_get("game_item_category")?,
      package_sale_type:             row.try_get("package_sale_type")?,
      key_request_id:                row.try_get("key_request_id")?,
      game_code_id:                  row.try_get("game_code_id")?,
      game_code_description:         row.try_get("game_code_description")?,
      territory_code_id:             row.try_get("territory_code_id")?,
      territory_code_description:    row.try_get("territory_code_description")?,
      platform:                      row.try_get("platform")?,
      country_code:                  row.try_get("country_code")?,
      country_name:                  row.try_get("country_name")?,
      region:                        row.try_get("region")?,
      base_price:                    row.try_get("base_price")?,
      sale_price:                    row.try_get("sale_price")?,
      currency:                      row.try_get("currency")?,
      combined_discount_id:          row.try_get("combined_discount_id")?,
      combined_discount_name:        row.try_get("combined_discount_name")?,
      total_discount_percentage:     row.try_get("total_discount_percentage")?,
      discounts:                     row
         .try_get::<Option<&str>, _>("discounts_json")?
         .map(serde_json::from_str)
         .transpose()
         .map_err(OutboxError::SteamDiscountEncoding)?,
      gross_units_sold:              row.try_get("gross_units_sold")?,
      gross_units_returned:          row.try_get("gross_units_returned")?,
      gross_sales_usd:               row.try_get("gross_sales_usd")?,
      gross_returns_usd:             row.try_get("gross_returns_usd")?,
      net_tax_usd:                   row.try_get("net_tax_usd")?,
      gross_units_activated:         row.try_get("gross_units_activated")?,
      view_grant_partnerid:          row.try_get("view_grant_partnerid")?,
      view_grant_partner_name:       row.try_get("view_grant_partner_name")?,
      net_units_sold:                row.try_get("net_units_sold")?,
      net_sales_usd:                 row.try_get("net_sales_usd")?,
      avg_sale_price_usd:            row.try_get("avg_sale_price_usd")?,
      primary_appid:                 row.try_get("primary_appid")?,
      primary_app_name:              row.try_get("primary_app_name")?,
      additional_revenue_share_tier: row.try_get("additional_revenue_share_tier")?,
   })
}
