use deadpool_postgres::Transaction;
use futures::future::try_join_all;
use log::info;
use tokio_postgres::Row;

use crate::database::{tx_execute, tx_statement};
use crate::error::AppError;
use crate::helper::format::to_sql_string;
use crate::UPDATE_CHUNK_SIZE;

pub async fn get_stocks(
    tx: &Transaction<'_>,
    columns: Option<&str>,
    conditions: Option<&str>,
) -> Result<Vec<Row>, AppError> {
    let results = tx
        .query(
            format!(
                "SELECT {} FROM stocks WHERE 1=1 {}",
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
                info!("종목 데이터 없음");
                Err(AppError::EmptyTableRow(String::from("stocks")))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub async fn get_stocks_without_etf(
    tx: &Transaction<'_>,
    columns: Option<&str>,
    conditions: Option<&str>,
) -> Result<Vec<Row>, AppError> {
    let results = tx
        .query(
            format!(
                "SELECT {} FROM stocks WHERE 1=1 {}",
                columns.unwrap_or("symbol"),
                conditions.unwrap_or("AND is_etf = false")
            )
            .as_str(),
            &[],
        )
        .await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                info!("ETF 제외 종목 데이터 없음");
                Err(AppError::EmptyTableRow(String::from("stocks")))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub async fn get_stocks_etf_only(tx: &Transaction<'_>) -> Result<Vec<Row>, AppError> {
    let results = tx
        .query(
            "SELECT symbol FROM stocks WHERE is_etf = true AND nation = 'AM'",
            &[],
        )
        .await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                info!("미국 ETF Symbol 없음");
                Err(AppError::EmptyTableRow(String::from("stocks")))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

// 삭제 기업
pub async fn exclude_symbols(tx: &Transaction<'_>) -> Result<u64, AppError> {
    let result = tx.execute("DELETE FROM stocks a WHERE EXISTS(SELECT symbol FROM excluded_symbols WHERE symbol = a.symbol)", &[]).await;
    match result {
        Ok(count) => Ok(count),
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub async fn bulk_update_etf(
    tx: &Transaction<'_>,
    mut update_entities: Vec<String>,
) -> Result<u64, AppError> {
    let remainder = update_entities.len() % *UPDATE_CHUNK_SIZE;
    let quotient = update_entities.len() as f64 / *UPDATE_CHUNK_SIZE as f64;
    let quotient = quotient.ceil() as i32;

    // 쿼리 생성
    let queries = (0..quotient)
        .into_iter()
        .map(|chunk_idx| {
            let range = if chunk_idx == quotient - 1 {
                remainder
            } else {
                *UPDATE_CHUNK_SIZE
            };
            let values_sqls = update_entities
                .drain(..range)
                .into_iter()
                .map(|symbol| format!("({})", to_sql_string(symbol)))
                .collect::<Vec<_>>();

            make_etf_update_sql(values_sqls)
        })
        .collect::<Vec<_>>();

    let stmts = try_join_all::<Vec<_>>(
        queries
            .iter()
            .map(|sql| tx_statement(tx, sql))
            .collect::<Vec<_>>(),
    )
    .await?;
    let results = try_join_all(stmts.iter().map(|stmt| tx_execute(tx, stmt, &[]))).await?;
    let results = results.into_iter().sum::<u64>();

    Ok(results)
}

fn make_etf_update_sql(sql_values: Vec<String>) -> String {
    format!(
        "\
UPDATE stocks AS t1 
SET is_etf = true 
FROM ( 
    VALUES {} 
) AS t2 ( 
    symbol 
) 
WHERE t1.symbol = t2.symbol 
",
        sql_values.join(",")
    )
}
