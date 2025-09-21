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
use crate::entity::stocks_entity::get_stocks_without_etf;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter;

const TASK_STEP: u8 = 27;
const TABLE_NAME: &str = "symbol_updown_grades";

pub async fn update_symbol_up_down_grades(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Symbol Up-Down Grades");
    logger.start();

    if *current_task_step < TASK_STEP {
        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // 종목 조회
        let stocks = get_stocks_without_etf(&tx, None, None).await?;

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
    let fmp_url = env::var("FMP_SYMBOL_UPDOWN_GRADE_URL").unwrap();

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
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(12);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        row.push(&d.symbol);
                        row.push(&d.published_date);
                        row.push(&d.news_url);
                        row.push(&d.news_title);
                        row.push(&d.news_base_url);
                        row.push(&d.news_publisher);
                        row.push(&d.new_grade);
                        row.push(&d.previous_grade);
                        row.push(&d.grading_company);
                        row.push(&d.action);
                        row.push(&d.price_when_posted);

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
    published_date: Option<String>,

    #[serde(alias = "newsURL")]
    news_url: Option<String>,

    #[serde(alias = "newsTitle")]
    news_title: Option<String>,

    #[serde(alias = "newsBaseURL")]
    news_base_url: Option<String>,

    news_publisher: Option<String>,
    new_grade: Option<String>,
    previous_grade: Option<String>,
    grading_company: Option<String>,
    action: Option<String>,
    price_when_posted: Option<f64>,
}

impl PgCopyStream for ApiResponse {}
