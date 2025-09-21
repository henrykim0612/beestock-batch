use std::env;

use bevy_reflect::Reflect;
use bytes::buf::Reader as BytesBufReader;
use bytes::Bytes;
use csv::Reader;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::database::{CopyStreamColumn, DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::error::AppError;
use crate::helper::date::{
    convert_period_to_quarter, get_financial_statement_init_year, get_years_from_init_year_to_now,
    make_fmp_urls_from_years,
};
use crate::helper::logger::DebugLogger;
use crate::http::fetch_csv_reader;

const TASK_STEP: u8 = 30;
const TABLE_NAME: &str = "key_metrics";

pub async fn update_key_metrics(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Key Metrics");
    logger.start();

    if *current_task_step < TASK_STEP {
        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // Delete all
        let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
        logger.deleted_rows(deleted_count);

        let api_urls = make_api_urls();

        let mut total_inserted_count: u64 = 0;
        for url in api_urls {
            // logger.append_var(&url);
            let reader = fetch_csv_reader(url).await?;
            // Copy
            let inserted_count = copy_from_stdin_binary(reader, &tx).await?;
            // logger.saved_rows(inserted_count);
            total_inserted_count += inserted_count;
        }
        logger.total_saved_rows(total_inserted_count);

        // Transaction Commit
        if let Err(e) = tx.commit().await {
            return Err(AppError::TransactionCommit(e.into()));
        }
        *current_task_step += 1;
    }

    logger.end();
    Ok(())
}

// 기준 년도 ~ 현재 년도까지 API 생성
fn make_api_urls() -> Vec<String> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_KEY_METRICS_URL").unwrap();
    let init_year = get_financial_statement_init_year(None);
    let years = get_years_from_init_year_to_now(init_year);

    make_fmp_urls_from_years(years.len() * 2, &api_key[..], &fmp_url[..], years)
}

async fn copy_from_stdin_binary(
    mut reader: Reader<BytesBufReader<Bytes>>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    // 추가적인 컬럼
    let additional_columns = Some(vec![
        CopyStreamColumn {
            column_name: String::from("id"),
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

            let mut data_iter = reader.deserialize::<ApiResponse>();
            while let Some(record) = data_iter.next() {
                if let Ok(d) = record {
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(61);

                    let id = format!("{}", Uuid::new_v4());
                    row.push(&id);

                    let quarter = convert_period_to_quarter(&d.period);
                    row.push(&quarter);

                    row.push(&d.symbol);
                    row.push(&d.base_date);
                    row.push(&d.period);
                    row.push(&d.revenue_per_share);
                    row.push(&d.net_income_per_share);
                    row.push(&d.operating_cash_flow_per_share);
                    row.push(&d.free_cash_flow_per_share);
                    row.push(&d.cash_per_share);
                    row.push(&d.book_value_per_share);
                    row.push(&d.tangible_book_value_per_share);
                    row.push(&d.shareholders_equity_per_share);
                    row.push(&d.interest_debt_per_share);
                    row.push(&d.market_cap);
                    row.push(&d.enterprise_value);
                    row.push(&d.pe_ratio);
                    row.push(&d.price_to_sales_ratio);
                    row.push(&d.pocf_ratio);
                    row.push(&d.pfcf_ratio);
                    row.push(&d.pb_ratio);
                    row.push(&d.ptb_ratio);
                    row.push(&d.ev_to_sales);
                    row.push(&d.enterprise_value_over_ebitda);
                    row.push(&d.ev_to_operating_cash_flow);
                    row.push(&d.earnings_yield);
                    row.push(&d.free_cash_flow_yield);
                    row.push(&d.debt_to_equity);
                    row.push(&d.debt_to_assets);
                    row.push(&d.net_debt_to_ebitda);
                    row.push(&d.current_ratio);
                    row.push(&d.interest_coverage);
                    row.push(&d.income_quality);
                    row.push(&d.dividend_yield);
                    row.push(&d.payout_ratio);
                    row.push(&d.sales_general_and_administrative_to_revenue);
                    row.push(&d.research_and_ddevelopement_to_revenue);
                    row.push(&d.intangibles_to_total_assets);
                    row.push(&d.capex_to_operating_cash_flow);
                    row.push(&d.capex_to_revenue);
                    row.push(&d.capex_to_depreciation);
                    row.push(&d.stock_based_compensation_to_revenue);
                    row.push(&d.graham_number);
                    row.push(&d.roic);
                    row.push(&d.return_on_tangible_assets);
                    row.push(&d.graham_net_net);
                    row.push(&d.working_capital);
                    row.push(&d.tangible_asset_value);
                    row.push(&d.net_current_asset_value);
                    row.push(&d.invested_capital);
                    row.push(&d.average_receivables);
                    row.push(&d.average_payables);
                    row.push(&d.average_inventory);
                    row.push(&d.days_sales_outstanding);
                    row.push(&d.days_payables_outstanding);
                    row.push(&d.days_of_inventory_on_hand);
                    row.push(&d.receivables_turnover);
                    row.push(&d.payables_turnover);
                    row.push(&d.inventory_turnover);
                    row.push(&d.roe);
                    row.push(&d.capex_per_share);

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

    #[serde(alias = "date")]
    base_date: String,

    period: String,
    revenue_per_share: Option<f64>,
    net_income_per_share: Option<f64>,
    operating_cash_flow_per_share: Option<f64>,
    free_cash_flow_per_share: Option<f64>,
    cash_per_share: Option<f64>,
    book_value_per_share: Option<f64>,
    tangible_book_value_per_share: Option<f64>,
    shareholders_equity_per_share: Option<f64>,
    interest_debt_per_share: Option<f64>,
    market_cap: Option<f64>,
    enterprise_value: Option<f64>,
    pe_ratio: Option<f64>,
    price_to_sales_ratio: Option<f64>,

    #[serde(alias = "pocfratio")]
    pocf_ratio: Option<f64>,

    #[serde(alias = "pfcfRatio")]
    pfcf_ratio: Option<f64>,

    pb_ratio: Option<f64>,
    ptb_ratio: Option<f64>,
    ev_to_sales: Option<f64>,

    #[serde(alias = "enterpriseValueOverEBITDA")]
    enterprise_value_over_ebitda: Option<f64>,

    ev_to_operating_cash_flow: Option<f64>,
    earnings_yield: Option<f64>,
    free_cash_flow_yield: Option<f64>,
    debt_to_equity: Option<f64>,
    debt_to_assets: Option<f64>,

    #[serde(alias = "netDebtToEBITDA")]
    net_debt_to_ebitda: Option<f64>,

    current_ratio: Option<f64>,
    interest_coverage: Option<f64>,
    income_quality: Option<f64>,
    dividend_yield: Option<f64>,
    payout_ratio: Option<f64>,
    sales_general_and_administrative_to_revenue: Option<f64>,
    research_and_ddevelopement_to_revenue: Option<f64>,
    intangibles_to_total_assets: Option<f64>,
    capex_to_operating_cash_flow: Option<f64>,
    capex_to_revenue: Option<f64>,
    capex_to_depreciation: Option<f64>,
    stock_based_compensation_to_revenue: Option<f64>,
    graham_number: Option<f64>,
    roic: Option<f64>,
    return_on_tangible_assets: Option<f64>,
    graham_net_net: Option<f64>,
    working_capital: Option<f64>,
    tangible_asset_value: Option<f64>,
    net_current_asset_value: Option<f64>,
    invested_capital: Option<f64>,
    average_receivables: Option<f64>,
    average_payables: Option<f64>,
    average_inventory: Option<f64>,
    days_sales_outstanding: Option<f64>,
    days_payables_outstanding: Option<f64>,
    days_of_inventory_on_hand: Option<f64>,
    receivables_turnover: Option<f64>,
    payables_turnover: Option<f64>,
    inventory_turnover: Option<f64>,
    roe: Option<f64>,
    capex_per_share: Option<f64>,
}

impl PgCopyStream for ApiResponse {}
