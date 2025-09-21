use deadpool_postgres::Transaction;
use log::info;
use tokio_postgres::Row;

use crate::error::AppError;

pub async fn get_20years_histories(tx: &Transaction<'_>) -> Result<Vec<Row>, AppError> {
    let results = tx
        .query(
            format!(
                "\
SELECT hmc.base_date, 
       pg.code, 
       hmc.symbol, 
       COALESCE(hmc.market_cap, 0) AS market_cap  
FROM historical_market_capitalization hmc 
INNER JOIN peer_groups pg ON hmc.symbol = pg.symbol 
WHERE hmc.base_date > TO_CHAR((current_timestamp + '-20 years'), 'YYYY-MM-DD') 
ORDER BY 1,  2 
"
            )
            .as_str(),
            &[],
        )
        .await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                info!("historical_market_capitalization 또는 peer_groups 데이터 없음");
                Err(AppError::EmptyTableRow(String::from(
                    "historical_market_capitalization, peer_groups",
                )))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}
