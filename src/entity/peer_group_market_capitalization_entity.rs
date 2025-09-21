use deadpool_postgres::Transaction;
use futures::future::try_join_all;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::database::{tx_execute, tx_statement};
use crate::error::AppError;
use crate::helper::format::{
    date_to_timeline, to_sql_string, to_sql_string_from_f64, to_sql_string_from_i32,
};
use crate::UPDATE_CHUNK_SIZE;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CalcGroup {
    pub id: String,
    pub peer_code: String,
    pub base_date: String,
    pub total_market_cap: f64,
    pub info: Vec<Info>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Info {
    pub symbol: String,
    pub market_cap: f64,
}

pub async fn bulk_insert_peer_group_market_cap(
    tx: &Transaction<'_>,
    mut new_entities: Vec<CalcGroup>,
) -> Result<u64, AppError> {
    let remainder = new_entities.len() % *UPDATE_CHUNK_SIZE;
    let quotient = new_entities.len() as f64 / *UPDATE_CHUNK_SIZE as f64;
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
            let values_sqls = new_entities
                .drain(..range)
                .into_iter()
                .map(|entity| {
                    let CalcGroup {
                        id,
                        peer_code,
                        base_date,
                        total_market_cap,
                        info,
                    } = entity;

                    let timeline = date_to_timeline(base_date);
                    let info = json!(info).to_string();

                    format!(
                        "({}, {}, {}, {}, {})",
                        to_sql_string(id),
                        to_sql_string(peer_code),
                        to_sql_string_from_i32(timeline),
                        to_sql_string_from_f64(total_market_cap),
                        to_sql_string(info)
                    )
                })
                .collect::<Vec<_>>();

            make_insert_sql(values_sqls)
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

fn make_insert_sql(sql_values: Vec<String>) -> String {
    format!("INSERT INTO peer_group_market_capitalization (id, peer_code, timeline, total_market_cap, info) VALUES {}",
        sql_values.join(",")
    )
}
