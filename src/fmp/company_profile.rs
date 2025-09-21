use std::collections::HashMap;
use std::env;

use bevy_reflect::Reflect;
use bytes::buf::Reader as BytesBufReader;
use bytes::Bytes;
use csv::Reader;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Deserializer, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;

use crate::database::{CopyStreamColumn, DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::stocks_entity::{bulk_update_etf, exclude_symbols, get_stocks_without_etf};
use crate::error::AppError;
use crate::fmp::etf_country_weighting::{
    make_api_tuples, ApiResponse as EtfCountryWeightingResponse,
};
use crate::helper::format::get_nation;
use crate::helper::logger::DebugLogger;
use crate::http::{fetch_csv_reader, fetch_iter_tuple};

const TASK_STEP: u8 = 18;
const TABLE_NAME: &str = "stocks";

pub async fn update_company_profiles(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Company Profiles");
    logger.start();

    if *current_task_step < TASK_STEP {
        // FMP API

        let api_key = env::var("FMP_API_KEY").unwrap();
        let fmp_url = env::var("FMP_COMPANY_PROFILES_BULK_URL").unwrap();
        let url = format!("{fmp_url}?apikey={api_key}");
        let reader = fetch_csv_reader(url).await?;

        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // Delete all
        let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
        logger.deleted_rows(deleted_count);

        // Copy
        let inserted_count = copy_from_stdin_binary(reader, &tx).await?;
        logger.saved_rows(inserted_count);

        // 삭제 기업
        let deleted_count = exclude_symbols(&tx).await?;
        logger.append(format!("{deleted_count} symbols excluded"));

        // ETF가 아닌 종목을 재확인하여 수정
        let non_etf_symbols = get_stocks_without_etf(&tx, None, None).await?;
        let api_tuples = make_api_tuples(&non_etf_symbols);
        let results: Vec<(String, Vec<EtfCountryWeightingResponse>)> =
            fetch_iter_tuple(api_tuples).await;
        // 값이 있는 것만 필터링
        let update_entities = results
            .into_iter()
            .filter(|tp| !tp.1.is_empty())
            .map(|tp| tp.0)
            .collect::<Vec<_>>();
        let updated_count = bulk_update_etf(&tx, update_entities).await?;
        logger.append(format!("{updated_count} symbols changed to etf symbols"));

        // Transaction Commit
        if let Err(e) = tx.commit().await {
            return Err(AppError::TransactionCommit(e.into()));
        }
        *current_task_step += 1;
    }

    logger.end();
    Ok(())
}

async fn copy_from_stdin_binary(
    mut reader: Reader<BytesBufReader<Bytes>>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    // 추가적인 컬럼
    let additional_columns = Some(vec![CopyStreamColumn {
        column_name: String::from("nation"),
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

            // 중복이 존재해서 필터링이 필요함
            let mut symbol_checker: HashMap<String, bool> = HashMap::new();

            let mut data_iter = reader.deserialize::<ApiResponse>();
            while let Some(record) = data_iter.next() {
                if let Ok(d) = record {
                    let nation = get_nation(&d.symbol[..]);

                    // ETF 는 미국이 아니면 제외
                    let pass = if d.is_etf.unwrap_or(false) && nation.ne("AM") {
                        false
                    } else {
                        if let None = symbol_checker.get(&d.symbol) {
                            symbol_checker.insert(d.symbol.clone(), true);
                            true
                        } else {
                            false
                        }
                    };

                    if pass {
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(24);
                        row.push(&nation);
                        row.push(&d.symbol);
                        row.push(&d.company_name);
                        row.push(&d.currency);
                        row.push(&d.exchange);
                        row.push(&d.exchange_short_name);
                        row.push(&d.industry);
                        row.push(&d.website);
                        row.push(&d.description);
                        row.push(&d.ceo);
                        row.push(&d.sector);
                        row.push(&d.country);
                        row.push(&d.full_time_employees);
                        row.push(&d.address);
                        row.push(&d.city);
                        row.push(&d.state);
                        row.push(&d.ipo_date);
                        row.push(&d.is_etf);
                        row.push(&d.is_actively_trading);
                        row.push(&d.is_fund);
                        row.push(&d.is_adr);

                        row.push(&d.beta);
                        row.push(&d.dcf);
                        row.push(&d.phone);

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
    #[serde(alias = "Symbol", deserialize_with = "trim")]
    symbol: String,

    company_name: Option<String>,
    currency: Option<String>,
    exchange: Option<String>,
    exchange_short_name: Option<String>,
    industry: Option<String>,
    website: Option<String>,
    description: Option<String>,

    #[serde(alias = "CEO")]
    ceo: Option<String>,

    sector: Option<String>,
    country: Option<String>,
    full_time_employees: Option<i32>,
    address: Option<String>,
    city: Option<String>,
    state: Option<String>,
    ipo_date: Option<String>,
    is_etf: Option<bool>,
    is_actively_trading: Option<bool>,
    is_fund: Option<bool>,
    is_adr: Option<bool>,

    #[serde(alias = "Beta")]
    beta: Option<f64>,

    #[serde(alias = "DCF")]
    dcf: Option<f64>,

    phone: Option<String>,
}

impl PgCopyStream for ApiResponse {}

fn trim<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    Ok(format!("{}", s.trim()))
}
