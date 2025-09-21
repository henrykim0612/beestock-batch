use deadpool_postgres::Transaction;

use crate::error::AppError;

pub async fn update_is_daily(tx: &Transaction<'_>) -> Result<u64, AppError> {
    let sql = "\
UPDATE portfolio_holdings_summaries AS t1 
SET is_daily = 1::bit 
FROM ( 
    SELECT 
        portfolio_id, 
        max(quarter) AS quarter 
    FROM portfolio_holdings_summaries  
    GROUP BY 1  
) AS t2 
WHERE t1.portfolio_id = t2.portfolio_id 
AND t1.quarter = t2.quarter 
";

    let result = tx.execute(sql, &[]).await;

    match result {
        Ok(count) => Ok(count),
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}
