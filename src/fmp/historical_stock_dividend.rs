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
use crate::helper::date::convert_date_to_quarter;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter;

const TASK_STEP: u8 = 35;
const TABLE_NAME: &str = "historical_stock_dividends";

pub async fn update_historical_stock_dividends(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Historical Stock Dividends");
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
    let fmp_url = env::var("FMP_HISTORICAL_STOCK_DIVIDEND_URL").unwrap();

    // 종목별로 API를 생성함
    stocks
        .into_iter()
        .map(|row| {
            let symbol: String = row.get("symbol");
            format!("{fmp_url}/{symbol}?apikey={api_key}")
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
                if !data.historical.is_empty() {
                    let mut historical_iter = data.historical.into_iter();
                    while let Some(historical) = historical_iter.next() {
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(10);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        row.push(&data.symbol);
                        row.push(&historical.dividend_date);

                        let quarter = convert_date_to_quarter(&historical.dividend_date);
                        row.push(&quarter);

                        row.push(&historical.label);
                        row.push(&historical.adj_dividend);
                        row.push(&historical.dividend);
                        row.push(&historical.record_date);
                        row.push(&historical.payment_date);
                        row.push(&historical.declaration_date);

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
    symbol: String,
    historical: Vec<Historical>,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct Historical {
    #[serde(alias = "date")]
    dividend_date: String,
    label: Option<String>,
    adj_dividend: Option<f64>,
    dividend: Option<f64>,
    record_date: Option<String>,
    payment_date: Option<String>,
    declaration_date: Option<String>,
}

#[derive(Debug, Reflect, Default)]
struct NewEntity {
    id: String,
    symbol: String,
    dividend_date: String,
    quarter: String,
    label: Option<String>,
    adj_dividend: Option<f64>,
    dividend: Option<f64>,
    record_date: Option<String>,
    payment_date: Option<String>,
    declaration_date: Option<String>,
}

impl PgCopyStream for NewEntity {}
