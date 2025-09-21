use deadpool_postgres::Transaction;
use futures::future::try_join_all;

use crate::database::{tx_execute, tx_statement};
use crate::error::AppError;
use crate::helper::format::{to_sql_string, to_sql_string_from_i16, to_sql_string_from_option_f64};
use crate::UPDATE_CHUNK_SIZE;

pub struct PriceModificationPartial {
    pub symbol: String,
    pub year: i16,
    pub operating_cash_flow: Option<f64>,
    pub free_cash_flow: Option<f64>,
    pub dividends_paid: Option<f64>,
}

pub async fn bulk_update_prices(
    tx: &Transaction<'_>,
    mut update_entities: Vec<PriceModificationPartial>,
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
                .map(|entity| {
                    let PriceModificationPartial {
                        symbol,
                        year,
                        operating_cash_flow,
                        free_cash_flow,
                        dividends_paid,
                    } = entity;

                    format!(
                        "({}, {}, {}, {}, {})",
                        to_sql_string(symbol),
                        to_sql_string_from_i16(year),
                        to_sql_string_from_option_f64(operating_cash_flow),
                        to_sql_string_from_option_f64(free_cash_flow),
                        to_sql_string_from_option_f64(dividends_paid)
                    )
                })
                .collect::<Vec<_>>();

            make_price_update_sql(values_sqls)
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

fn make_price_update_sql(sql_values: Vec<String>) -> String {
    format!(
        "\
UPDATE symbol_yoys AS t1
SET operating_cash_flow = t2.operating_cash_flow,
    free_cash_flow      = t2.free_cash_flow,
    dividends_paid      = t2.dividends_paid
FROM (
    VALUES {}
) AS t2(symbol, year, operating_cash_flow, free_cash_flow, dividends_paid)
WHERE t1.symbol = t2.symbol
    AND t1.year = t2.year
",
        sql_values.join(",")
    )
}
