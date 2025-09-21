use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::database::{CopyStreamColumn, DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::stocks_entity::get_stocks;
use crate::error::AppError;
use crate::helper::date::convert_date_to_quarter;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter;

const TASK_STEP: u8 = 20;
const TABLE_NAME: &str = "symbol_ownerships";

pub async fn update_symbol_ownerships(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Symbol Ownerships");
    logger.start();

    if *current_task_step < TASK_STEP {
        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // 종목 조회
        let stocks = get_stocks(&tx, None, None).await?;

        let api_urls = make_api_urls(stocks);

        // API Response
        let results: Vec<Vec<ApiResponse>> = fetch_iter(api_urls).await;

        // Delete all
        let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
        logger.deleted_rows(deleted_count);

        // Copy
        let inserted_count = copy_from_stdin_binary(results, &tx).await?;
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

fn make_api_urls(stocks: Vec<Row>) -> Vec<String> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_SYMBOL_OWNERSHIP_URL").unwrap();

    // 종목별로 API를 생성함
    stocks
        .into_iter()
        .map(|row| {
            let symbol: String = row.get("symbol");
            format!("{fmp_url}?symbol={symbol}&apikey={api_key}")
        })
        .collect::<Vec<_>>()
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<Vec<ApiResponse>>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    // 추가적인 컬럼
    let additional_columns = Some(vec![CopyStreamColumn {
        column_name: String::from("id"),
        column_type: Type::VARCHAR,
    }]);
    let columns = ApiResponse::default().get_columns(additional_columns, None)?;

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

            let mut result_iter = results.into_iter();
            while let Some(data) = result_iter.next() {
                if !data.is_empty() {
                    let mut data_iter = data.into_iter();
                    while let Some(d) = data_iter.next() {
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(37);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        row.push(&d.symbol);
                        row.push(&d.cik);

                        let quarter = convert_date_to_quarter(&d.quarter);
                        row.push(&quarter);

                        row.push(&d.investors_holding);
                        row.push(&d.last_investors_holding);
                        row.push(&d.investors_holding_change);
                        row.push(&d.number_of_13f_shares);
                        row.push(&d.last_number_of_13f_shares);
                        row.push(&d.number_of_13f_shares_change);
                        row.push(&d.total_invested);
                        row.push(&d.last_total_invested);
                        row.push(&d.total_invested_change);
                        row.push(&d.ownership_percent);
                        row.push(&d.last_ownership_percent);
                        row.push(&d.ownership_percent_change);
                        row.push(&d.new_positions);
                        row.push(&d.last_new_positions);
                        row.push(&d.new_positions_change);
                        row.push(&d.increased_positions);
                        row.push(&d.last_increased_positions);
                        row.push(&d.increased_positions_change);
                        row.push(&d.closed_positions);
                        row.push(&d.last_closed_positions);
                        row.push(&d.closed_positions_change);
                        row.push(&d.reduced_positions);
                        row.push(&d.last_reduced_positions);
                        row.push(&d.reduced_positions_change);
                        row.push(&d.total_calls);
                        row.push(&d.last_total_calls);
                        row.push(&d.total_calls_change);
                        row.push(&d.total_puts);
                        row.push(&d.last_total_puts);
                        row.push(&d.total_puts_change);
                        row.push(&d.put_call_ratio);
                        row.push(&d.last_put_call_ratio);
                        row.push(&d.put_call_ratio_change);

                        if let Err(e) = writer.as_mut().write(&row).await {
                            return Err(AppError::CopyWriter(e.into()));
                        }
                    }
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

#[derive(Serialize, Deserialize, Debug, Reflect, Default)]
#[serde(rename_all = "camelCase")]
struct ApiResponse {
    symbol: String,
    cik: String,

    #[serde(alias = "date")]
    quarter: String,

    investors_holding: Option<f64>,
    last_investors_holding: Option<f64>,
    investors_holding_change: Option<f64>,

    #[serde(alias = "numberOf13Fshares")]
    number_of_13f_shares: Option<f64>,

    #[serde(alias = "lastNumberOf13Fshares")]
    last_number_of_13f_shares: Option<f64>,

    #[serde(alias = "numberOf13FsharesChange")]
    number_of_13f_shares_change: Option<f64>,

    total_invested: Option<f64>,
    last_total_invested: Option<f64>,
    total_invested_change: Option<f64>,
    ownership_percent: Option<f64>,
    last_ownership_percent: Option<f64>,
    ownership_percent_change: Option<f64>,
    new_positions: Option<f64>,
    last_new_positions: Option<f64>,
    new_positions_change: Option<f64>,
    increased_positions: Option<f64>,
    last_increased_positions: Option<f64>,
    increased_positions_change: Option<f64>,
    closed_positions: Option<f64>,
    last_closed_positions: Option<f64>,
    closed_positions_change: Option<f64>,
    reduced_positions: Option<f64>,
    last_reduced_positions: Option<f64>,
    reduced_positions_change: Option<f64>,
    total_calls: Option<f64>,
    last_total_calls: Option<f64>,
    total_calls_change: Option<f64>,
    total_puts: Option<f64>,
    last_total_puts: Option<f64>,
    total_puts_change: Option<f64>,
    put_call_ratio: Option<f64>,
    last_put_call_ratio: Option<f64>,
    put_call_ratio_change: Option<f64>,
}

impl PgCopyStream for ApiResponse {}
