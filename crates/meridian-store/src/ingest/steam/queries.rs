use std::collections::{
   HashMap,
   hash_map::Entry,
};

use sqlx::{
   QueryBuilder,
   Sqlite,
};

use super::SteamSalesDate;
use crate::{
   OutboxError,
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

pub(super) async fn games_for_batch(
   transaction: &mut SqliteTransaction<'_>,
   batch_process_id: i64,
) -> Result<Vec<(i64, Option<i64>, Option<String>)>, sqlx::Error> {
   sqlx::query_as(
      "SELECT DISTINCT a.application_id, a.steam_app_id, a.steam_app_name
       FROM steam_detailed_sales_result AS sales
       JOIN mer_application AS a USING (application_id)
       WHERE sales.batch_process_id = ?1
       ORDER BY a.steam_app_id",
   )
   .bind(batch_process_id)
   .fetch_all(&mut **transaction)
   .await
}
