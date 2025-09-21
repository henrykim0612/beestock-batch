use log::info;
use tokio_postgres::{Row, Statement, Transaction};

use crate::error::AppError;

pub async fn get_portfolios(
    tx: &Transaction<'_>,
    columns: Option<&str>,
    conditions: Option<&str>,
) -> Result<Vec<Row>, AppError> {
    let results = tx
        .query(
            format!(
                "SELECT {} FROM portfolios WHERE 1=1 {}",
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
                Ok(vec![])
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub async fn get_portfolios_owned_by_cik(
    tx: &Transaction<'_>,
    columns: Option<&str>,
    conditions: Option<&str>,
) -> Result<Vec<Row>, AppError> {
    let results = tx
        .query(
            format!(
                "SELECT {} FROM portfolios WHERE 1=1 {}",
                columns.unwrap_or("id, cik"),
                conditions.unwrap_or("AND cik IS NOT NULL")
            )
            .as_str(),
            &[],
        )
        .await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                info!("CIK를 포함한 포트폴리오 데이터 없음");
                Err(AppError::EmptyTableRow(String::from("portfolios")))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub async fn get_benchmark_portfolios_statement(
    tx: &Transaction<'_>,
) -> Result<Statement, AppError> {
    let sql = "SELECT id, benchmark_init_quarter FROM portfolios WHERE cik IS NOT NULL AND id = $1";

    let stmt = tx.prepare(sql).await;

    match stmt {
        Ok(stmt) => Ok(stmt),
        Err(e) => {
            return Err(AppError::PreparedCashedError(e.into()));
        }
    }
}

pub async fn get_benchmark_init_quarter(
    tx: &Transaction<'_>,
    stmt: &Statement,
    portfolio_id: &str,
) -> Result<Option<String>, AppError> {
    let result = tx.query_one(stmt, &[&portfolio_id]).await;

    match result {
        Ok(row) => {
            let current_benchmark_init_quarter: Option<String> = row.get("benchmark_init_quarter");
            Ok(current_benchmark_init_quarter)
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub async fn get_all_quarter_compositions(tx: &Transaction<'_>) -> Result<Vec<Row>, AppError> {
    let sql = "\
SELECT  p.id,
        aqd.symbol,
        aqd.shares,
        q.quarter
FROM portfolios p
INNER JOIN portfolio_holdings_summaries q
    ON p.id = q.portfolio_id
INNER JOIN portfolio_holdings_compositions aqd
    ON q.id = aqd.portfolio_holdings_summary_id
";
    let results = tx.query(sql, &[]).await;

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
