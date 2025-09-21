use std::env;

use bevy_reflect::Reflect;
use chrono::{DateTime, Local, Months};
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::database::{CopyStreamColumn, DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter;

const TASK_STEP: u8 = 4;
const TABLE_NAME: &str = "stock_dividend_calendars";

pub async fn update_stock_dividend_calendars(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Stock Dividend Calendar");
    logger.start();

    if *current_task_step < TASK_STEP {
        // API 조회 날짜
        let api_urls = get_calendar_range_urls();

        let results: Vec<Vec<ApiResponse>> = fetch_iter(api_urls).await;

        // 데이터 없음
        if results[0].len() == 0 && results[1].len() == 0 && results[2].len() == 0 {
            logger.no_api_data();
            logger.end();
            return Ok(());
        }

        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // Delete all
        let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
        logger.deleted_rows(deleted_count);

        // Copy
        let inserted_count = copy_from_stdin_binary(results, &tx).await?;
        logger.saved_rows(inserted_count);

        logger.append("미국만 남기고 제거".to_string());
        let deleted_count = delete_from(&tx, "stock_dividend_calendars sc", Some("AND NOT EXISTS( SELECT symbol FROM stocks WHERE symbol = sc.symbol AND nation = 'AM' )")).await?;
        logger.deleted_rows(deleted_count);

        // Transaction Commit
        if let Err(e) = tx.commit().await {
            return Err(AppError::TransactionCommit(e.into()));
        }
        *current_task_step += 1;
    }

    logger.end();
    Ok(())
}

// 2달 전 ~ 현재, 현재 ~ 2달 후, 2달 후 ~ 4달 후
fn get_calendar_range_urls() -> Vec<String> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_STOCK_DIVIDEND_CALENDAR_URL").unwrap();
    let local: DateTime<Local> = Local::now();
    let format = "%Y-%m-%d";
    vec![
        format!(
            "{}?apikey={}&from={}&to={}",
            fmp_url,
            api_key,
            local.format(format),
            local
                .checked_sub_months(Months::new(2))
                .unwrap()
                .format(format)
        ),
        format!(
            "{}?apikey={}&from={}&to={}",
            fmp_url,
            api_key,
            local.format(format),
            local
                .checked_add_months(Months::new(2))
                .unwrap()
                .format(format)
        ),
        format!(
            "{}?apikey={}&from={}&to={}",
            fmp_url,
            api_key,
            local
                .checked_add_months(Months::new(2))
                .unwrap()
                .format(format),
            local
                .checked_add_months(Months::new(4))
                .unwrap()
                .format(format)
        ),
    ]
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
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(9);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        row.push(&d.symbol);
                        row.push(&d.calendar_date);
                        row.push(&d.label);
                        row.push(&d.adj_dividend);
                        row.push(&d.dividend);
                        row.push(&d.record_date);
                        row.push(&d.payment_date);
                        row.push(&d.declaration_date);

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

    #[serde(alias = "date")]
    calendar_date: String,

    label: Option<String>,
    adj_dividend: Option<f64>,
    dividend: Option<f64>,
    record_date: Option<String>,
    payment_date: Option<String>,
    declaration_date: Option<String>,
}

impl PgCopyStream for ApiResponse {}
