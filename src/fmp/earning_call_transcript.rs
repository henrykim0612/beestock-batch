use std::collections::HashMap;
use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::database::{CopyStreamColumn, DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::earning_call_transcripts_entity::get_earning_call_transcripts;
use crate::entity::stocks_entity::get_stocks_without_etf;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::{fetch_iter, fetch_iter_tuple};

const TABLE_NAME: &str = "earning_call_transcripts";

pub async fn update_earning_call_transcripts() -> Result<(), AppError> {
    let logger = DebugLogger::new("Earning Call Transcripts");
    logger.start();

    let mut db_connector = DBConnector::build().await?;

    // Transaction
    let tx = db_connector.transaction().await?;

    // 종목 조회
    let stocks = get_stocks_without_etf(&tx, None, None).await?;

    // 가지고 있는 종목의 Transcript 날짜
    let available_api_tuples = make_available_api_tuples(stocks);
    let results: Vec<(String, Vec<Value>)> = fetch_iter_tuple(available_api_tuples).await;

    // 현재 적재된 데이터 조회
    let already_transcripts = get_earning_call_transcripts(&tx, None, None).await?;
    let already_transcripts = vector_to_hashmap(already_transcripts);

    // 날짜 결과값으로 실제 API를 생성
    let api_urls = make_api_urls(results, already_transcripts);

    let results: Vec<Vec<ApiResponse>> = fetch_iter(api_urls).await;

    // 결과값 배열에 1개씩만 들어있어서 Flatten 적용
    let results = results.into_iter().flatten().collect::<Vec<_>>();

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

fn make_available_api_tuples(stocks: Vec<Row>) -> Vec<(String, String)> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_AVAILABLE_EARNING_CALL_TRANSCRIPT_URL").unwrap();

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

fn vector_to_hashmap(already_transcripts: Vec<Row>) -> HashMap<String, bool> {
    let mut results: HashMap<String, bool> = HashMap::new();

    if already_transcripts.is_empty() {
        return results;
    }

    already_transcripts.into_iter().for_each(|row| {
        let symbol: String = row.get("symbol");
        let year: i16 = row.get("year");
        let quarter: i16 = row.get("quarter");
        results.insert(make_transcript_key(&symbol[..], &year, &quarter), true);
    });

    results
}

fn make_transcript_key(symbol: &str, year: &i16, quarter: &i16) -> String {
    format!("{symbol}{year}{quarter}")
}

fn make_api_urls(
    available_resp: Vec<(String, Vec<Value>)>,
    already_transcripts: HashMap<String, bool>,
) -> Vec<String> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_EARNING_CALL_TRANSCRIPT_URL").unwrap();

    let mut results = vec![];
    available_resp.iter().for_each(|tp| {
        tp.1.iter().for_each(|v| {
            if v.is_array() {
                let quarter = v[0].as_u64().unwrap() as i16;
                let year = v[1].as_u64().unwrap() as i16;

                // 이미 적재되어 있는 데이터는 제외
                if !already_transcripts
                    .contains_key(make_transcript_key(&tp.0[..], &year, &quarter).as_str())
                {
                    results.push(format!(
                        "{fmp_url}/{}?apikey={api_key}&year={year}&quarter={quarter}",
                        tp.0
                    ));
                }
            }
        });
    });

    results
}

// Binary Copy
async fn copy_from_stdin_binary(
    data: Vec<ApiResponse>,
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

            if !data.is_empty() {
                let mut data_iter = data.into_iter();
                while let Some(d) = data_iter.next() {
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(6);

                    let id = format!("{}", Uuid::new_v4());
                    row.push(&id);

                    row.push(&d.symbol);
                    row.push(&d.quarter);
                    row.push(&d.year);
                    row.push(&d.transcript_date);
                    row.push(&d.content);

                    if let Err(e) = writer.as_mut().write(&row).await {
                        return Err(AppError::CopyWriter(e.into()));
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
    quarter: i16,
    year: i16,

    #[serde(alias = "date")]
    transcript_date: String,

    content: Option<String>,
}

impl PgCopyStream for ApiResponse {}
