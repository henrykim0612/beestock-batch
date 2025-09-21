use deadpool_postgres::Transaction;
use log::info;
use tokio_postgres::Row;

use crate::error::AppError;

pub async fn get_income_statements(
    tx: &Transaction<'_>,
    columns: Option<&str>,
    conditions: Option<&str>,
) -> Result<Vec<Row>, AppError> {
    let results = tx
        .query(
            format!(
                "SELECT {} FROM income_statements WHERE 1=1 {}",
                columns.unwrap_or("symbol"),
                conditions.unwrap_or("")
            )
            .as_str(),
            &[],
        )
        .await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                info!("income_statements 데이터 없음");
                Err(AppError::EmptyTableRow(String::from("income_statements")))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub async fn get_fy_income_statements(tx: &Transaction<'_>) -> Result<Vec<Row>, AppError> {
    let sql = "\
SELECT symbol, 
       calendar_year, 
       revenue, 
       gross_profit, 
       operating_income, 
       income_before_tax, 
       net_income, 
       eps, 
       eps_diluted, 
       ebitda 
FROM income_statements 
WHERE period = 'FY' 
ORDER BY symbol, calendar_year DESC 
";

    let results = tx.query(sql, &[]).await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                info!("income_statements 데이터 없음");
                Err(AppError::EmptyTableRow(String::from("income_statements")))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}
