use crate::SqliteTransaction;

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
