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

const TASK_STEP: u8 = 13;
const TABLE_NAME: &str = "financial_ratios";

pub async fn update_financial_ratios(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Financial Ratios");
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
    let fmp_url = env::var("FMP_FINANCIAL_RATIO_URL").unwrap();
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
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(59);

                    let id = format!("{}", Uuid::new_v4());
                    row.push(&id);

                    let quarter = convert_period_to_quarter(&d.period);
                    row.push(&quarter);

                    row.push(&d.symbol);
                    row.push(&d.base_date);
                    row.push(&d.period);
                    row.push(&d.current_ratio);
                    row.push(&d.quick_ratio);
                    row.push(&d.cash_ratio);
                    row.push(&d.days_of_sales_outstanding);
                    row.push(&d.days_of_inventory_outstanding);
                    row.push(&d.operating_cycle);
                    row.push(&d.days_of_payables_outstanding);
                    row.push(&d.cash_conversion_cycle);
                    row.push(&d.gross_profit_margin);
                    row.push(&d.operating_profit_margin);
                    row.push(&d.pretax_profit_margin);
                    row.push(&d.net_profit_margin);
                    row.push(&d.effective_tax_rate);
                    row.push(&d.return_on_assets);
                    row.push(&d.return_on_equity);
                    row.push(&d.return_on_capital_employed);
                    row.push(&d.net_income_per_ebt);
                    row.push(&d.ebt_per_ebit);
                    row.push(&d.ebit_per_revenue);
                    row.push(&d.debt_ratio);
                    row.push(&d.debt_equity_ratio);
                    row.push(&d.long_term_debt_to_capitalization);
                    row.push(&d.total_debt_to_capitalization);
                    row.push(&d.interest_coverage);
                    row.push(&d.cash_flow_to_debt_ratio);
                    row.push(&d.company_equity_multiplier);
                    row.push(&d.receivables_turnover);
                    row.push(&d.payables_turnover);
                    row.push(&d.inventory_turnover);
                    row.push(&d.fixed_asset_turnover);
                    row.push(&d.asset_turnover);
                    row.push(&d.operating_cash_flow_per_share);
                    row.push(&d.free_cash_flow_per_share);
                    row.push(&d.cash_per_share);
                    row.push(&d.payout_ratio);
                    row.push(&d.operating_cash_flow_sales_ratio);
                    row.push(&d.free_cash_flow_operating_cash_flow_ratio);
                    row.push(&d.cash_flow_coverage_ratios);
                    row.push(&d.short_term_coverage_ratios);
                    row.push(&d.capital_expenditure_coverage_ratio);
                    row.push(&d.dividend_paid_and_capex_coverage_ratio);
                    row.push(&d.dividend_payout_ratio);
                    row.push(&d.price_book_value_ratio);
                    row.push(&d.price_to_book_ratio);
                    row.push(&d.price_to_sales_ratio);
                    row.push(&d.price_earnings_ratio);
                    row.push(&d.price_to_free_cash_flows_ratio);
                    row.push(&d.price_to_operating_cash_flows_ratio);
                    row.push(&d.price_cash_flow_ratio);
                    row.push(&d.price_earnings_to_growth_ratio);
                    row.push(&d.price_sales_ratio);
                    row.push(&d.dividend_yield);
                    row.push(&d.enterprise_value_multiple);
                    row.push(&d.price_fair_value);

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
    current_ratio: Option<f64>,
    quick_ratio: Option<f64>,
    cash_ratio: Option<f64>,
    days_of_sales_outstanding: Option<f64>,
    days_of_inventory_outstanding: Option<f64>,
    operating_cycle: Option<f64>,
    days_of_payables_outstanding: Option<f64>,
    cash_conversion_cycle: Option<f64>,
    gross_profit_margin: Option<f64>,
    operating_profit_margin: Option<f64>,
    pretax_profit_margin: Option<f64>,
    net_profit_margin: Option<f64>,
    effective_tax_rate: Option<f64>,
    return_on_assets: Option<f64>,
    return_on_equity: Option<f64>,
    return_on_capital_employed: Option<f64>,
    net_income_per_ebt: Option<f64>,
    ebt_per_ebit: Option<f64>,
    ebit_per_revenue: Option<f64>,
    debt_ratio: Option<f64>,
    debt_equity_ratio: Option<f64>,
    long_term_debt_to_capitalization: Option<f64>,
    total_debt_to_capitalization: Option<f64>,
    interest_coverage: Option<f64>,
    cash_flow_to_debt_ratio: Option<f64>,
    company_equity_multiplier: Option<f64>,
    receivables_turnover: Option<f64>,
    payables_turnover: Option<f64>,
    inventory_turnover: Option<f64>,
    fixed_asset_turnover: Option<f64>,
    asset_turnover: Option<f64>,
    operating_cash_flow_per_share: Option<f64>,
    free_cash_flow_per_share: Option<f64>,
    cash_per_share: Option<f64>,
    payout_ratio: Option<f64>,
    operating_cash_flow_sales_ratio: Option<f64>,
    free_cash_flow_operating_cash_flow_ratio: Option<f64>,
    cash_flow_coverage_ratios: Option<f64>,
    short_term_coverage_ratios: Option<f64>,
    capital_expenditure_coverage_ratio: Option<f64>,
    dividend_paid_and_capex_coverage_ratio: Option<f64>,
    dividend_payout_ratio: Option<f64>,
    price_book_value_ratio: Option<f64>,
    price_to_book_ratio: Option<f64>,
    price_to_sales_ratio: Option<f64>,
    price_earnings_ratio: Option<f64>,
    price_to_free_cash_flows_ratio: Option<f64>,
    price_to_operating_cash_flows_ratio: Option<f64>,
    price_cash_flow_ratio: Option<f64>,
    price_earnings_to_growth_ratio: Option<f64>,
    price_sales_ratio: Option<f64>,
    dividend_yield: Option<f64>,
    enterprise_value_multiple: Option<f64>,
    price_fair_value: Option<f64>,
}

impl PgCopyStream for ApiResponse {}
