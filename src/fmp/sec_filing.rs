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

const TASK_STEP: u8 = 40;
const TABLE_NAME: &str = "sec_filings";

pub async fn update_sec_filings(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("SEC Filings");
    logger.start();

    if *current_task_step < TASK_STEP {
        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // 종목 조회
        let stocks = get_stocks(&tx, None, None).await?;

        let api_tuples = make_api_tuples(stocks);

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
        *current_task_step += 1;
    }

    logger.end();
    Ok(())
}

fn make_api_tuples(stocks: Vec<Row>) -> Vec<(String, String)> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_SEC_FILING_URL").unwrap();

    // 종목별로 API를 생성함
    let mut api_urls = Vec::with_capacity(stocks.len() * 2);
    stocks.into_iter().for_each(|row| {
        let symbol: String = row.get("symbol");
        api_urls.push((
            "10-K".to_string(),
            format!("{fmp_url}/{symbol}?apikey={api_key}&page=0&type=10-K"),
        ));
        api_urls.push((
            "10-Q".to_string(),
            format!("{fmp_url}/{symbol}?apikey={api_key}&page=0&type=10-Q"),
        ));
        api_urls.push((
            "8-K".to_string(),
            format!("{fmp_url}/{symbol}?apikey={api_key}&page=0&type=8-K"),
        ));
        api_urls.push((
            "ALL".to_string(),
            format!("{fmp_url}/{symbol}?apikey={api_key}&page=0"),
        ));
    });

    api_urls
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<(String, Vec<ApiResponse>)>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    // 추가적인 컬럼
    let additional_columns = Some(vec![
        CopyStreamColumn {
            column_name: String::from("id"),
            column_type: Type::VARCHAR,
        },
        CopyStreamColumn {
            column_name: String::from("api_type"),
            column_type: Type::VARCHAR,
        },
    ]);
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
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(8);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        // tuple.0 = api_type
                        row.push(&data.0);

                        row.push(&d.symbol);
                        row.push(&d.filling_date);
                        row.push(&d.accepted_date);
                        row.push(&d.sec_type);
                        row.push(&d.link);
                        row.push(&d.final_link);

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
    filling_date: String,
    accepted_date: String,

    #[serde(alias = "type")]
    sec_type: Option<String>,

    link: Option<String>,
    final_link: Option<String>,
}

impl PgCopyStream for ApiResponse {}
