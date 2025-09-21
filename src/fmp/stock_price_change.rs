use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::Row;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::stocks_entity::get_stocks;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter;

const TABLE_NAME: &str = "stock_price_changes";

pub async fn update_stock_price_changes() -> Result<(), AppError> {
    let logger = DebugLogger::new("Stock Price Changes");
    logger.start();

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

    logger.end();
    Ok(())
}

fn make_api_urls(mut stocks: Vec<Row>) -> Vec<String> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_STOCK_PRICE_CHANGE_URL").unwrap();

    // 종목 100개씩 API를 생성함
    let mut api_urls = vec![];
    let max = 100;
    while !stocks.is_empty() {
        let range = if stocks.len() < max {
            stocks.len()
        } else {
            max
        };
        let symbols = stocks
            .drain(..range)
            .map(|row| row.get("symbol"))
            .collect::<Vec<String>>();

        api_urls.push(format!("{fmp_url}/{}?apikey={api_key}", symbols.join(",")));
    }

    api_urls
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<Vec<ApiResponse>>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    let columns = ApiResponse::default().get_columns(None, None)?;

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
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(12);

                        row.push(&d.symbol);
                        row.push(&d.day1);
                        row.push(&d.day5);
                        row.push(&d.month1);
                        row.push(&d.month3);
                        row.push(&d.month6);
                        row.push(&d.year_to_date);
                        row.push(&d.year1);
                        row.push(&d.year3);
                        row.push(&d.year5);
                        row.push(&d.year10);
                        row.push(&d.max_date);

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

    #[serde(alias = "1D")]
    day1: Option<f64>,

    #[serde(alias = "5D")]
    day5: Option<f64>,

    #[serde(alias = "1M")]
    month1: Option<f64>,

    #[serde(alias = "3M")]
    month3: Option<f64>,

    #[serde(alias = "6M")]
    month6: Option<f64>,

    #[serde(alias = "ytd")]
    year_to_date: Option<f64>,

    #[serde(alias = "1Y")]
    year1: Option<f64>,

    #[serde(alias = "3Y")]
    year3: Option<f64>,

    #[serde(alias = "5Y")]
    year5: Option<f64>,

    #[serde(alias = "10Y")]
    year10: Option<f64>,

    #[serde(alias = "max")]
    max_date: Option<f64>,
}

impl PgCopyStream for ApiResponse {}
