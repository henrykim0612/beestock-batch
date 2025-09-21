use deadpool_postgres::Transaction;
use tokio_postgres::Row;

use crate::error::AppError;

pub async fn get_earning_call_transcripts(
    tx: &Transaction<'_>,
    columns: Option<&str>,
    conditions: Option<&str>,
) -> Result<Vec<Row>, AppError> {
    let results = tx
        .query(
            format!(
                "SELECT {} FROM earning_call_transcripts WHERE 1=1 {}",
                columns.unwrap_or("symbol, year, quarter"),
                conditions.unwrap_or("")
            )
            .as_str(),
            &[],
        )
        .await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                Ok(vec![])
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}
