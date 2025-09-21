use tokio_postgres::{Row, Statement, Transaction};

use crate::error::AppError;

pub async fn get_historical_stock_dividends(
    tx: &Transaction<'_>,
    columns: Option<&str>,
    conditions: Option<&str>,
) -> Result<Vec<Row>, AppError> {
    let results = tx
        .query(
            format!(
                "SELECT {} FROM historical_stock_dividends WHERE 1=1 {}",
                columns.unwrap_or("symbol, quarter, dividend"),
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

pub async fn get_benchmark_historical_stock_dividends_statement(
    tx: &Transaction<'_>,
) -> Result<Statement, AppError> {
    let sql = "\
SELECT  
    COALESCE(SUM(a.dividend * b.shares * 0.0846)::float8, 0) AS total_dividend 
FROM historical_stock_dividends a 
INNER JOIN portfolio_holdings_compositions b 
    ON a.symbol = b.symbol 
    AND a.quarter = $1 
";

    let stmt = tx.prepare(sql).await;

    match stmt {
        Ok(stmt) => Ok(stmt),
        Err(e) => {
            return Err(AppError::PreparedCashedError(e.into()));
        }
    }
}

// 해당 분기의 총 배당 소득세 계산
pub async fn get_total_dividends(
    tx: &Transaction<'_>,
    stmt: &Statement,
    quarter: &str,
) -> Result<f64, AppError> {
    let result = tx.query_one(stmt, &[&quarter]).await;

    match result {
        Ok(row) => {
            let total: f64 = row.get("total_dividend");
            Ok(total)
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}
