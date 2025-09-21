use std::env;

use bevy_reflect::Reflect;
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
use crate::http::fetch_iter_tuple_with_api_url;
use crate::portfolio::PortfolioHoldingsSummaryPiece;

const TABLE_NAME: &str = "portfolio_holdings_compositions";

pub async fn update_portfolio_holdings_compositions(
    portfolio_holdings_summary_pieces: &Vec<PortfolioHoldingsSummaryPiece>,
) -> Result<(), AppError> {
    let logger = DebugLogger::new("Portfolio Holdings Compositions");
    logger.start();

    let api_tuples = make_api_tuples(&portfolio_holdings_summary_pieces);

    // API Response
    let results: Vec<(String, Vec<ApiResponse>, String)> =
        fetch_iter_tuple_with_api_url(api_tuples).await;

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

fn make_api_tuples(summary_pieces: &Vec<PortfolioHoldingsSummaryPiece>) -> Vec<(String, String)> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_PORTFOLIO_HOLDINGS_COMPOSITION_URL").unwrap();

    let mut results: Vec<(String, String)> = vec![];

    // 종목별로 API를 생성함
    summary_pieces.iter().for_each(|row| {
        // 페이지 하나당 최다 50개(FMP 공식기준)
        // 2024.07.05: API를 확인해 보니 50개에서 100개로 API가 변경되어 있음..
        let page_count = (row.portfolio_size as f32 + row.securities_removed as f32) / 100_f32;
        let cik = &row.cik;
        let base_date = &row.base_date;

        for page in 0..page_count.ceil() as i32 {
            results.push((
                row.portfolio_holdings_summary_id.clone(),
                format!("{fmp_url}?cik={cik}&date={base_date}&page={page}&apikey={api_key}"),
            ));
        }
    });

    results
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<(String, Vec<ApiResponse>, String)>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    // 추가적인 컬럼
    let additional_columns = Some(vec![
        CopyStreamColumn {
            column_name: String::from("id"),
            column_type: Type::VARCHAR,
        },
        CopyStreamColumn {
            column_name: String::from("portfolio_holdings_summary_id"),
            column_type: Type::VARCHAR,
        },
        CopyStreamColumn {
            column_name: String::from("api_url"),
            column_type: Type::VARCHAR,
        },
        CopyStreamColumn {
            column_name: String::from("market_price"),
            column_type: Type::FLOAT8,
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
                        // "IN BEEEDU 0 01/15/2025" 식으로
                        // Symbol 이 이상하게 들어가 있는 데이터는 제외시킴
                        let symbol = d.symbol.unwrap_or("".to_string());
                        // shares_type 값이 이상하게 들어간 것들도 많음..5자리에서 20자리로 변경
                        let shares_type = d.shares_type.unwrap_or("".to_string()).trim().to_owned();

                        if !symbol.is_empty() {
                            let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(42);

                            let id = format!("{}", Uuid::new_v4());
                            row.push(&id);

                            // tuple.0 = holdings_summary_id
                            row.push(&data.0);
                            row.push(&data.2);

                            let market_price = {
                                let shares = d.shares.unwrap_or(0.00);
                                if shares > 0.00 {
                                    d.market_value.clone()
                                } else {
                                    Some(0.00)
                                }
                            };
                            row.push(&market_price);

                            row.push(&symbol);
                            row.push(&d.symbol_name);
                            row.push(&d.shares);
                            row.push(&d.market_value);
                            row.push(&d.base_date);
                            row.push(&d.cik);
                            row.push(&d.filing_date);
                            row.push(&d.investor_name);
                            row.push(&d.type_of_security);
                            row.push(&d.security_cusip);
                            row.push(&shares_type);
                            row.push(&d.put_call_share);
                            row.push(&d.investment_discretion);
                            row.push(&d.industry_title);
                            row.push(&d.weight);
                            row.push(&d.last_weight);
                            row.push(&d.change_in_weight);
                            row.push(&d.change_in_weight_percentage);
                            row.push(&d.last_market_value);
                            row.push(&d.change_in_market_value);
                            row.push(&d.change_in_market_value_percentage);
                            row.push(&d.last_shares);
                            row.push(&d.change_in_shares);
                            row.push(&d.change_in_shares_percentage);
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

    #[serde(alias = "securityName")]
    symbol_name: String,

    #[serde(alias = "sharesNumber")]
    shares: Option<f64>,

    market_value: Option<f64>,

    #[serde(alias = "date")]
    base_date: String,

    cik: String,
    filing_date: Option<String>,
    investor_name: Option<String>,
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
    last_market_value: Option<f64>,
    change_in_market_value: Option<f64>,
    change_in_market_value_percentage: Option<f64>,

    #[serde(alias = "lastSharesNumber")]
    last_shares: Option<f64>,

    #[serde(alias = "changeInSharesNumber")]
    change_in_shares: Option<f64>,

    #[serde(alias = "changeInSharesNumberPercentage")]
    change_in_shares_percentage: Option<f64>,

    quarter_end_price: Option<f64>,
    avg_price_paid: Option<f64>,
    is_new: Option<bool>,
    is_sold_out: Option<bool>,
    ownership: Option<f64>,
    last_ownership: Option<f64>,
    change_in_ownership: Option<f64>,
    change_in_ownership_percentage: Option<f64>,
    holding_period: Option<i16>,
    first_added: Option<String>,
    performance: Option<f64>,
    performance_percentage: Option<f64>,
    last_performance: Option<f64>,
    change_in_performance: Option<f64>,
    is_counted_for_performance: Option<bool>,
}

impl PgCopyStream for ApiResponse {}
