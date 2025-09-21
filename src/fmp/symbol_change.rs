use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{de, Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::database::{CopyStreamColumn, DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch;

const TASK_STEP: u8 = 19;
const TABLE_NAME: &str = "symbol_changes";

pub async fn update_symbol_changes(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Symbol Changes");
    logger.start();

    if *current_task_step < TASK_STEP {
        let results: Vec<ApiResponse> = fetch_from_fmp().await;

        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // Delete all
        let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
        logger.deleted_rows(deleted_count);

        // Copy
        let inserted_count = copy_from_stdin_binary(results, &tx).await?;
        logger.saved_rows(inserted_count);

        // 피어그룹의 Symbol이  현재 Stocks 테이블의 Symbol과 일치하지 않는 것은 제거
        let deleted_count = delete_from(
            &tx,
            "peer_groups pg",
            Some("AND NOT EXISTS(SELECT symbol FROM stocks WHERE symbol = pg.symbol)"),
        )
        .await?;
        logger.append(format!(
            "{deleted_count} rows filtered: PeerGroups 와 Stocks 종목 불일치"
        ));

        // Transaction Commit
        if let Err(e) = tx.commit().await {
            return Err(AppError::TransactionCommit(e.into()));
        }
        *current_task_step += 1;
    }

    logger.end();
    Ok(())
}

// Symbol changes
async fn fetch_from_fmp<T>() -> T
where
    T: de::DeserializeOwned,
{
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_SYMBOL_CHANGE_URL").unwrap();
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

            let mut data_iter = results.into_iter();
            while let Some(d) = data_iter.next() {
                let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(5);
                let id = format!("{}", Uuid::new_v4());
                row.push(&id);
                row.push(&d.changed_date);
                row.push(&d.name);
                row.push(&d.old_symbol);
                row.push(&d.new_symbol);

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

#[derive(Serialize, Deserialize, Debug, Reflect, Default)]
#[serde(rename_all = "camelCase")]
struct ApiResponse {
    #[serde(alias = "date")]
    changed_date: String,

    name: String,
    old_symbol: String,
    new_symbol: String,
}

impl PgCopyStream for ApiResponse {}
