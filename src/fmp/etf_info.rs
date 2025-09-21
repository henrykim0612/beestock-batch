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
use crate::entity::stocks_entity::get_stocks_etf_only;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter_tuple;

const TASK_STEP: u8 = 25;
const TABLE_NAME: &str = "etf_info";

pub async fn update_etf_info(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("ETF Information");
    logger.start();

    if *current_task_step < TASK_STEP {
        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // 미국 ETF 종목만
        let etf_stocks = get_stocks_etf_only(&tx).await?;

        let api_tuples = make_api_tuples(&etf_stocks);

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

pub fn make_api_tuples(stocks: &[Row]) -> Vec<(String, String)> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_ETF_INFO_URL").unwrap();

    // 종목별로 API를 생성함
    stocks
        .iter()
        .map(|row| {
            let symbol: String = row.get("symbol");
            (
                symbol.clone(),
                format!("{fmp_url}?symbol={symbol}&apikey={api_key}"),
            )
        })
        .collect::<Vec<_>>()
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<(String, Vec<ApiResponse>)>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    let columns = EtfInfoEntity::default().get_columns(None, None)?;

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
                // tuple.1 = 결과값
                if !data.1.is_empty() {
                    let mut data_iter = data.1.into_iter();
                    while let Some(d) = data_iter.next() {
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(7);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        // tuple.0 = symbol
                        row.push(&data.0);
                        row.push(&d.website);
                        row.push(&d.asset_class);
                        row.push(&d.etf_company);
                        row.push(&d.expense_ratio);
                        row.push(&d.holdings_count);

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
pub struct ApiResponse {
    website: Option<String>,
    asset_class: Option<String>,
    etf_company: Option<String>,
    expense_ratio: Option<f64>,
    holdings_count: Option<f64>,
}

#[derive(Debug, Reflect, Default)]
pub struct EtfInfoEntity {
    id: String,
    etf_symbol: String,
    website: Option<String>,
    asset_class: Option<String>,
    etf_company: Option<String>,
    expense_ratio: Option<f64>,
    holdings_count: Option<f64>,
}
impl PgCopyStream for EtfInfoEntity {}
