use std::collections::HashMap;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde_json::json;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::historical_market_capitalization_entity::get_20years_histories;
use crate::entity::peer_group_market_capitalization_entity::{CalcGroup, Info};
use crate::error::AppError;
use crate::helper::format::date_to_timeline;
use crate::helper::logger::DebugLogger;

const TASK_STEP: u8 = 41;
const TABLE_NAME: &str = "peer_group_market_capitalization";

pub async fn update_peer_group_market_capitalization(
    current_task_step: &mut u8,
) -> Result<(), AppError> {
    let logger = DebugLogger::new("PeerGroup Total Market Capitalization");
    logger.start();

    if *current_task_step < TASK_STEP {
        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        let data = get_20years_histories(&tx).await?;

        let new_entities = make_new_entities(data).await?;

        // Delete all
        let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
        logger.deleted_rows(deleted_count);

        // let inserted_count = bulk_insert_peer_group_market_cap(&tx, new_entities).await?;
        let inserted_count = copy_from_stdin_binary(new_entities, &tx).await?;
        logger.saved_rows(inserted_count);

        // Transaction Commit
        if let Err(e) = tx.commit().await {
            return Err(AppError::TransactionCommit(e.into()));
        }
        *current_task_step += 1;
    }

    logger.end();
    Ok(())
}

async fn make_new_entities(data: Vec<Row>) -> Result<Vec<CalcGroup>, AppError> {
    // ORDER BY base_date, code 임을 기억하고 계산.
    let new_entities =
        data.into_iter()
            .fold(HashMap::<String, CalcGroup>::new(), |mut acc, row| {
                let current_base_date: String = row.get("base_date");
                let current_peer_code: String = row.get("code");
                let current_symbol: String = row.get("symbol");
                let current_market_cap: f64 = row.get("market_cap");

                let key = format!("{}{}", current_base_date, current_peer_code);

                if let Some(element) = acc.get_mut(&key) {
                    // 같은 날짜, 같은 그룹은 누적
                    element.total_market_cap += current_market_cap;
                    element.info.push(Info {
                        symbol: current_symbol,
                        market_cap: current_market_cap,
                    });
                } else {
                    // 없으면 추가
                    acc.insert(
                        key,
                        CalcGroup {
                            id: format!("{}", Uuid::new_v4()),
                            peer_code: current_peer_code,
                            base_date: current_base_date,
                            total_market_cap: current_market_cap,
                            info: vec![Info {
                                symbol: current_symbol,
                                market_cap: current_market_cap,
                            }],
                        },
                    );
                }

                acc
            });
    let new_entities = new_entities.values().cloned().collect::<Vec<CalcGroup>>();

    Ok(new_entities)
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<CalcGroup>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    if results.len() == 0 {
        return Ok(0);
    }

    let columns = PeerGroupMarketCapitalization::default().get_columns(None, None)?;

    let column_names = columns
        .iter()
        .map(|col| col.column_name.clone())
        .collect::<Vec<_>>();
    let column_types = columns
        .iter()
        .map(|col| col.column_type.clone())
        .collect::<Vec<_>>();
    let copy_sql = format!(
        "COPY {} ({}) FROM STDIN BINARY",
        TABLE_NAME,
        column_names.join(", ")
    );

    let mut inserted_count = 0;
    match tx.copy_in(copy_sql.as_str()).await {
        Ok(sink) => {
            let writer = BinaryCopyInWriter::new(sink, &column_types);
            pin_mut!(writer);

            let mut data_iter = results.into_iter();
            while let Some(d) = data_iter.next() {
                let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(5);

                row.push(&d.id);
                row.push(&d.peer_code);

                let timeline = date_to_timeline(d.base_date);
                row.push(&timeline);

                row.push(&d.total_market_cap);

                let info = json!(d.info).to_string();
                row.push(&info);

                if let Err(e) = writer.as_mut().write(&row).await {
                    return Err(AppError::CopyWriter(e.into()));
                }
            }

            match writer.finish().await {
                Ok(len) => {
                    inserted_count += len;
                }
                Err(e) => return Err(AppError::CopyWriterFinish(e.into())),
            }
        }
        Err(e) => return Err(AppError::CopySink(e.into())),
    }

    Ok(inserted_count)
}

#[derive(Debug, Reflect, Default)]
pub struct PeerGroupMarketCapitalization {
    id: String,
    peer_code: String,
    timeline: i32,
    total_market_cap: f64,
    info: String, // JSON 타입 이지만 문자열로 저정하면 PG가 변환 저장 하는 듯
}

impl PgCopyStream for PeerGroupMarketCapitalization {}
