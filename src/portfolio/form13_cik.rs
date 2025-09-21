use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{de, Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch;

const TABLE_NAME: &str = "form13_ciks";

pub async fn update_form13_ciks() -> Result<(), AppError> {
    let logger = DebugLogger::new("Form13 CIKs");
    logger.start();

    let mut results: Vec<ApiResponse> = fetch_from_fmp().await;
    results.dedup_by(|a, b| a.cik.eq(&b.cik)); // 중복된 값이 존재함

    let mut db_connector = DBConnector::build().await?;

    // Transaction
    let tx = db_connector.transaction().await?;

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

async fn fetch_from_fmp<T>() -> T
where
    T: de::DeserializeOwned,
{
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_FORM13_CIK_URL").unwrap();
    let url = format!("{fmp_url}?apikey={api_key}");
    fetch::<T>(url).await.unwrap()
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<ApiResponse>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    if results.len() == 0 {
        return Ok(0);
    }
    // 추가적인 컬럼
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

            let mut data_iter = results.into_iter();
            while let Some(d) = data_iter.next() {
                let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(2);
                row.push(&d.cik);
                row.push(&d.name);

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

#[derive(Serialize, Deserialize, Debug, Reflect, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ApiResponse {
    cik: String,
    name: String,
}

impl PgCopyStream for ApiResponse {}
