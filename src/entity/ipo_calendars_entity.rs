use deadpool_postgres::Transaction;

use crate::error::AppError;

pub async fn delete_non_existent_symbols(tx: &Transaction<'_>) -> Result<u64, AppError> {
    let result = tx.execute("DELETE FROM ipo_calendars ic WHERE NOT EXISTS( SELECT symbol FROM stocks WHERE symbol = ic.symbol )", &[]).await;
    match result {
        Ok(result) => Ok(result),
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}
