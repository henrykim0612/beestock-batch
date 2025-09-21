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
use crate::helper::date::{convert_date_to_quarter, get_quarter_histories_from_years};
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter;

const TABLE_NAME: &str = "symbol_ownership_percent";

pub async fn update_symbol_ownership_percent() -> Result<(), AppError> {
    let logger = DebugLogger::new("Symbol Ownership Percent");
    logger.start();

    let mut db_connector = DBConnector::build().await?;

    // Transaction
    let tx = db_connector.transaction().await?;

    // 종목 조회
    let stocks = get_stocks(&tx, None, None).await?;

    // 5년전 분기 정보
    let form13_date_histories = get_quarter_histories_from_years(5);

    let api_urls = make_api_urls(stocks, form13_date_histories);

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

fn make_api_urls(stocks: Vec<Row>, form13_date_histories: Vec<String>) -> Vec<String> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_SYMBOL_OWNERSHIP_PERCENT_URL").unwrap();

    // 종목별로 API를 생성함
    stocks
        .into_iter()
        .map(|row| {
            let symbol: String = row.get("symbol");
            form13_date_histories
                .iter()
                .map(|date| {
                    format!("{fmp_url}?symbol={symbol}&date={date}&page=0&apikey={api_key}")
                })
                .collect::<Vec<_>>()
        })
        .flatten()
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
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(40);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        let quarter = convert_date_to_quarter(&d.quarter);
                        row.push(&quarter);

                        row.push(&d.cik);
                        row.push(&d.filing_date);
                        row.push(&d.investor_name);
                        row.push(&d.symbol);
                        row.push(&d.security_name);
                        row.push(&d.type_of_security);
                        row.push(&d.security_cusip);
                        row.push(&d.shares_type);
                        row.push(&d.put_call_share);
                        row.push(&d.investment_discretion);
                        row.push(&d.industry_title);
                        row.push(&d.weight);
                        row.push(&d.last_weight);
                        row.push(&d.change_in_weight);
                        row.push(&d.change_in_weight_percentage);
                        row.push(&d.market_value);
                        row.push(&d.last_market_value);
                        row.push(&d.change_in_market_value);
                        row.push(&d.change_in_market_value_percentage);
                        row.push(&d.shares_number);
                        row.push(&d.last_shares_number);
                        row.push(&d.change_in_shares_number);
                        row.push(&d.change_in_shares_number_percentage);
                        row.push(&d.quarter_end_price);
                        row.push(&d.avg_price_paid);
                        row.push(&d.is_new);
                        row.push(&d.is_sold_out);
                        row.push(&d.ownership);
                        row.push(&d.last_ownership);
                        row.push(&d.change_in_ownership);
                        row.push(&d.change_in_ownership_percentage);
                        row.push(&d.holding_period);
                        row.push(&d.first_added);
                        row.push(&d.performance);
                        row.push(&d.performance_percentage);
                        row.push(&d.last_performance);
                        row.push(&d.change_in_performance);
                        row.push(&d.is_counted_for_performance);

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
    #[serde(alias = "date")]
    quarter: String,

    cik: String,
    filing_date: String,
    investor_name: String,
    symbol: String,
    security_name: String,
    type_of_security: Option<String>,
    security_cusip: Option<String>,
    shares_type: Option<String>,
    put_call_share: Option<String>,
    investment_discretion: Option<String>,
    industry_title: Option<String>,
    weight: Option<f64>,
    last_weight: Option<f64>,
    change_in_weight: Option<f64>,
    change_in_weight_percentage: Option<f64>,
    market_value: Option<f64>,
    last_market_value: Option<f64>,
    change_in_market_value: Option<f64>,
    change_in_market_value_percentage: Option<f64>,
    shares_number: Option<f64>,
    last_shares_number: Option<f64>,
    change_in_shares_number: Option<f64>,
    change_in_shares_number_percentage: Option<f64>,
    quarter_end_price: Option<f64>,
    avg_price_paid: Option<f64>,
    is_new: Option<bool>,
    is_sold_out: Option<bool>,
    ownership: Option<f64>,
    last_ownership: Option<f64>,
    change_in_ownership: Option<f64>,
    change_in_ownership_percentage: Option<f64>,
    holding_period: Option<f64>,
    first_added: String,
    performance: Option<f64>,
    performance_percentage: Option<f64>,
    last_performance: Option<f64>,
    change_in_performance: Option<f64>,
    is_counted_for_performance: Option<bool>,
}

impl PgCopyStream for ApiResponse {}
