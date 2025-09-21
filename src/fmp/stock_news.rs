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
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter_tuple;

const TABLE_NAME: &str = "stock_news";

pub async fn update_stock_news() -> Result<(), AppError> {
    let logger = DebugLogger::new("Stock News");
    logger.start();

    let mut db_connector = DBConnector::build().await?;

    // Transaction
    let tx = db_connector.transaction().await?;

    // 종목 조회
    let stocks = get_stocks(&tx, None, None).await?;

    let api_tuples = make_api_tuples(&stocks);

    // API Response
    let results: Vec<(String, Vec<ApiResponse>)> = fetch_iter_tuple(api_tuples).await;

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

pub fn make_api_tuples(stocks: &[Row]) -> Vec<(String, String)> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_STOCK_NEWS_URL").unwrap();

    // 종목별로 API를 생성함
    stocks
        .iter()
        .map(|row| {
            let symbol: String = row.get("symbol");
            (
                symbol.clone(),
                format!("{fmp_url}?apikey={api_key}&limit=50&tickers={symbol}"),
            )
        })
        .collect::<Vec<_>>()
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<(String, Vec<ApiResponse>)>,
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
                if !data.1.is_empty() {
                    let mut data_iter = data.1.into_iter();
                    while let Some(d) = data_iter.next() {
                        if d.published_date.is_some()
                            && d.title.is_some()
                            && d.summary.is_some()
                            && d.detail_url.is_some()
                        {
                            let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(7);

                            let id = format!("{}", Uuid::new_v4());
                            row.push(&id);

                            // tuple.0 = symbol
                            row.push(&data.0);

                            let published_date = d.published_date.unwrap();
                            row.push(&published_date);

                            let title = d.title.unwrap();
                            row.push(&title);

                            let summary = d.summary.unwrap();
                            row.push(&summary);

                            row.push(&d.thumbnail_image_url);

                            let detail_url = d.detail_url.unwrap();
                            row.push(&detail_url);

                            if let Err(e) = writer.as_mut().write(&row).await {
                                return Err(AppError::CopyWriter(e.into()));
                            }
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
    symbol: Option<String>,
    published_date: Option<String>,
    title: Option<String>,

    #[serde(alias = "text")]
    summary: Option<String>,

    #[serde(alias = "image")]
    thumbnail_image_url: Option<String>,

    #[serde(alias = "url")]
    detail_url: Option<String>,
}

impl PgCopyStream for ApiResponse {}
