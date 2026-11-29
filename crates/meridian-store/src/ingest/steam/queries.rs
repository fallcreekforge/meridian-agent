use crate::SqliteTransaction;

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
