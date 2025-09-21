use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::stocks_entity::get_stocks;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter;

const TASK_STEP: u8 = 39;
const TABLE_NAME: &str = "historical_prices";

pub async fn update_historical_prices(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Historical Prices");
    logger.start();

    if *current_task_step < TASK_STEP {
        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // 종목 조회
        let stocks = get_stocks(&tx, None, None).await?;

        let api_urls = make_api_urls(stocks);

        // API Response
        let results: Vec<ApiResponse> = fetch_iter(api_urls).await;
        let results = results
            .into_iter()
            .filter(|resp| resp.symbol.is_some() && resp.historical.is_some())
            .collect::<Vec<_>>();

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
    let fmp_url = env::var("FMP_HISTORICAL_PRICE_FULL_URL").unwrap();

    // 종목별로 API를 생성함
    stocks
        .into_iter()
        .map(|row| {
            let symbol: String = row.get("symbol");
            format!("{fmp_url}/{symbol}?apikey={api_key}&from=1990-01-01")
        })
        .collect::<Vec<_>>()
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<ApiResponse>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    let columns = NewEntity::default().get_columns(None, None)?;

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
                let symbol = data.symbol.unwrap();
                let historical_data = data.historical.unwrap();

                if !historical_data.is_empty() {
                    let mut historical_iter = historical_data.into_iter();
                    while let Some(historical) = historical_iter.next() {
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(14);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        row.push(&symbol);

                        row.push(&historical.date);
                        row.push(&historical.open);
                        row.push(&historical.high);
                        row.push(&historical.low);
                        row.push(&historical.close);
                        row.push(&historical.adj_close);
                        row.push(&historical.volume);
                        row.push(&historical.unadjusted_volume);
                        row.push(&historical.change);
                        row.push(&historical.change_percent);
                        row.push(&historical.change_over_time);
                        row.push(&historical.vwap);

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

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponse {
    symbol: Option<String>,
    historical: Option<Vec<Historical>>,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct Historical {
    date: Option<String>,
    open: Option<f64>,
    high: Option<f64>,
    low: Option<f64>,
    close: Option<f64>,
    adj_close: Option<f64>,
    volume: Option<f64>,
    unadjusted_volume: Option<f64>,
    change: Option<f64>,
    change_percent: Option<f64>,
    change_over_time: Option<f64>,
    vwap: Option<f64>,
    // label: Option<String>,
}

#[derive(Debug, Reflect, Default)]
struct NewEntity {
    id: String,
    symbol: String,
    hist_date: Option<String>,
    hist_open: Option<f64>,
    high: Option<f64>,
    low: Option<f64>,
    hist_close: Option<f64>,
    adj_close: Option<f64>,
    volume: Option<f64>,
    unadj_volume: Option<f64>,
    change: Option<f64>,
    change_percent: Option<f64>,
    change_over_time: Option<f64>,
    vwap: Option<f64>,
}

impl PgCopyStream for NewEntity {}
