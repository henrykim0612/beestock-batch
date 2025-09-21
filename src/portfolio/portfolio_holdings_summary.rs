use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::database::{CopyStreamColumn, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::portfolio_holdings_summaries_entity::update_is_daily;
use crate::error::AppError;
use crate::helper::date::convert_date_to_quarter;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter;
use crate::portfolio::PortfolioHoldingsSummaryPiece;

const TABLE_NAME: &str = "portfolio_holdings_summaries";

pub async fn update_portfolio_holdings_summaries(
    tx: &Transaction<'_>,
    portfolios: &[Row],
) -> Result<Vec<PortfolioHoldingsSummaryPiece>, AppError> {
    let logger = DebugLogger::new("Portfolio Holdings Summaries");
    logger.start();

    let api_urls = make_api_urls(&portfolios);

    // API Response
    let results: Vec<Vec<ApiResponse>> = fetch_iter(api_urls).await;

    // Delete all
    let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
    logger.deleted_rows(deleted_count);

    // Copy
    let inserted = copy_from_stdin_binary(results, &portfolios, &tx).await?;
    logger.saved_rows(inserted.0);

    logger.end();
    Ok(inserted.1)
}

fn make_api_urls(portfolios: &[Row]) -> Vec<String> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_PORTFOLIO_HOLDINGS_SUMMARY_URL").unwrap();

    // 종목별로 API를 생성함
    portfolios
        .iter()
        .map(|row| {
            let cik: String = row.get("cik");
            format!("{fmp_url}?cik={cik}&apikey={api_key}")
        })
        .collect::<Vec<_>>()
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<Vec<ApiResponse>>,
    portfolios: &[Row],
    tx: &Transaction<'_>,
) -> Result<(u64, Vec<PortfolioHoldingsSummaryPiece>), AppError> {
    let mut portfolio_holdings_summary_pieces: Vec<PortfolioHoldingsSummaryPiece> = vec![];

    // 추가적인 컬럼
    let additional_columns = Some(vec![
        CopyStreamColumn {
            column_name: String::from("id"),
            column_type: Type::VARCHAR,
        },
        CopyStreamColumn {
            column_name: String::from("portfolio_id"),
            column_type: Type::VARCHAR,
        },
        CopyStreamColumn {
            column_name: String::from("quarter"),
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
                if !data.is_empty() {
                    let mut found_portfolio_index: Option<usize> = None;

                    let mut data_iter = data.into_iter();
                    while let Some(d) = data_iter.next() {
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(35);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        // Portfolio_id 를 찾음
                        if let None = found_portfolio_index {
                            found_portfolio_index = find_portfolio_index(&portfolios, &d.cik);
                        }
                        let portfolio_id: String =
                            portfolios[found_portfolio_index.unwrap()].get("id");
                        row.push(&portfolio_id);

                        // 분기
                        let quarter = convert_date_to_quarter(&d.base_date);
                        row.push(&quarter);

                        row.push(&d.base_date);
                        row.push(&d.cik);
                        row.push(&d.portfolio_size);
                        row.push(&d.securities_added);
                        row.push(&d.securities_removed);
                        row.push(&d.market_value);
                        row.push(&d.previous_market_value);
                        row.push(&d.change_in_market_value);
                        row.push(&d.change_in_market_value_percentage);
                        row.push(&d.average_holding_period);
                        row.push(&d.average_holding_period_top10);
                        row.push(&d.average_holding_period_top20);
                        row.push(&d.turnover);
                        row.push(&d.turnover_alternate_sell);
                        row.push(&d.turnover_alternate_buy);
                        row.push(&d.performance);
                        row.push(&d.performance_percentage);
                        row.push(&d.last_performance);
                        row.push(&d.change_in_performance);
                        row.push(&d.performance_1year);
                        row.push(&d.performance_percentage_1year);
                        row.push(&d.performance_3year);
                        row.push(&d.performance_percentage_3year);
                        row.push(&d.performance_5year);
                        row.push(&d.performance_percentage_5year);
                        row.push(&d.performance_since_inception);
                        row.push(&d.performance_since_inception_percentage);
                        row.push(&d.performance_relative_to_sp500_percentage);
                        row.push(&d.performance_1year_relative_to_sp500_percentage);
                        row.push(&d.performance_3year_relative_to_sp500_percentage);
                        row.push(&d.performance_5year_relative_to_sp500_percentage);
                        row.push(&d.performance_since_inception_relative_to_sp500_percentage);

                        if let Err(e) = writer.as_mut().write(&row).await {
                            return Err(AppError::CopyWriter(e.into()));
                        }

                        // 다음 작업을 위한 정보 저장
                        portfolio_holdings_summary_pieces.push(PortfolioHoldingsSummaryPiece {
                            portfolio_holdings_summary_id: id.clone(),
                            portfolio_id: portfolio_id.clone(),
                            cik: d.cik.clone(),
                            base_date: d.base_date.clone(),
                            portfolio_size: d.portfolio_size.unwrap(),
                            securities_removed: d.securities_removed.unwrap(),
                        });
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

    Ok((inserted_count, portfolio_holdings_summary_pieces))
}

// 포트폴리오 아이디 찾기
fn find_portfolio_index(portfolios: &[Row], resp_cik: &String) -> Option<usize> {
    portfolios.iter().position(|row| {
        let cik: String = row.get("cik");
        cik.eq(resp_cik)
    })
}

#[derive(Serialize, Deserialize, Debug, Reflect, Default)]
#[serde(rename_all = "camelCase")]
struct ApiResponse {
    #[serde(alias = "date")]
    base_date: String,

    cik: String,
    // investor_name: String,
    portfolio_size: Option<i32>,
    securities_added: Option<i32>,
    securities_removed: Option<i32>,
    market_value: Option<f64>,
    previous_market_value: Option<f64>,
    change_in_market_value: Option<f64>,
    change_in_market_value_percentage: Option<f64>,
    average_holding_period: Option<f64>,

    #[serde(alias = "averageHoldingPeriodTop10")]
    average_holding_period_top10: Option<f64>,

    #[serde(alias = "averageHoldingPeriodTop20")]
    average_holding_period_top20: Option<f64>,

    turnover: Option<f64>,
    turnover_alternate_sell: Option<f64>,
    turnover_alternate_buy: Option<f64>,
    performance: Option<f64>,
    performance_percentage: Option<f64>,
    last_performance: Option<f64>,
    change_in_performance: Option<f64>,

    #[serde(alias = "performance1year")]
    performance_1year: Option<f64>,

    #[serde(alias = "performancePercentage1year")]
    performance_percentage_1year: Option<f64>,

    #[serde(alias = "performance3year")]
    performance_3year: Option<f64>,

    #[serde(alias = "performancePercentage3year")]
    performance_percentage_3year: Option<f64>,

    #[serde(alias = "performance5year")]
    performance_5year: Option<f64>,

    #[serde(alias = "performancePercentage5year")]
    performance_percentage_5year: Option<f64>,

    performance_since_inception: Option<f64>,
    performance_since_inception_percentage: Option<f64>,

    #[serde(alias = "performanceRelativeToSP500Percentage")]
    performance_relative_to_sp500_percentage: Option<f64>,

    #[serde(alias = "performance1yearRelativeToSP500Percentage")]
    performance_1year_relative_to_sp500_percentage: Option<f64>,

    #[serde(alias = "performance3yearRelativeToSP500Percentage")]
    performance_3year_relative_to_sp500_percentage: Option<f64>,

    #[serde(alias = "performance5yearRelativeToSP500Percentage")]
    performance_5year_relative_to_sp500_percentage: Option<f64>,

    #[serde(alias = "performanceSinceInceptionRelativeToSP500Percentage")]
    performance_since_inception_relative_to_sp500_percentage: Option<f64>,
}

impl PgCopyStream for ApiResponse {}

// 최근분기 상태값 수정
pub async fn update_latest_portfolio_holdings_summary(
    tx: &Transaction<'_>,
) -> Result<(), AppError> {
    let logger = DebugLogger::new("최근분기 상태값 수정");
    logger.start();

    let updated_count = update_is_daily(tx).await?;
    logger.saved_rows(updated_count);

    logger.end();
    Ok(())
}
