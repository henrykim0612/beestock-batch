use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::stocks_entity::get_stocks_without_etf;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::{fetch_iter, string_to_none, StringOrNumber};

const TASK_STEP: u8 = 32;
const TABLE_NAME: &str = "advanced_discounted_cash_flows";

pub async fn update_advanced_discounted_cash_flows(
    current_task_step: &mut u8,
) -> Result<(), AppError> {
    let logger = DebugLogger::new("Advanced Discounted Cash Flows");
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
    let fmp_url = env::var("FMP_ADVANCED_DISCOUNTED_CASH_FLOW_URL").unwrap();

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
    let columns = Entity::default().get_columns(None, None)?;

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
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(48);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        row.push(&d.symbol);
                        row.push(&d.year);
                        row.push(&d.revenue);

                        let revenue_percentage = string_to_none(d.revenue_percentage);
                        row.push(&revenue_percentage);

                        row.push(&d.ebitda);

                        let ebitda_percentage = string_to_none(d.ebitda_percentage);
                        row.push(&ebitda_percentage);

                        row.push(&d.ebit);

                        let ebit_percentage = string_to_none(d.ebit_percentage);
                        row.push(&ebit_percentage);

                        row.push(&d.depreciation);

                        let depreciation_percentage = string_to_none(d.depreciation_percentage);
                        row.push(&depreciation_percentage);

                        row.push(&d.total_cash);

                        let total_cash_percentage = string_to_none(d.total_cash_percentage);
                        row.push(&total_cash_percentage);

                        row.push(&d.receivables);

                        let receivables_percentage = string_to_none(d.receivables_percentage);
                        row.push(&receivables_percentage);

                        row.push(&d.inventories);

                        let inventories_percentage = string_to_none(d.inventories_percentage);
                        row.push(&inventories_percentage);

                        row.push(&d.payable);

                        let payable_percentage = string_to_none(d.payable_percentage);
                        row.push(&payable_percentage);

                        row.push(&d.capital_expenditure);

                        let capital_expenditure_percentage =
                            string_to_none(d.capital_expenditure_percentage);
                        row.push(&capital_expenditure_percentage);

                        row.push(&d.price);
                        row.push(&d.beta);
                        row.push(&d.diluted_shares_outstanding);

                        let cost_of_debt = string_to_none(d.cost_of_debt);
                        row.push(&cost_of_debt);

                        row.push(&d.tax_rate);
                        row.push(&d.after_tax_cost_of_debt);
                        row.push(&d.risk_free_rate);
                        row.push(&d.market_risk_premium);
                        row.push(&d.cost_of_equity);
                        row.push(&d.total_debt);
                        row.push(&d.total_equity);
                        row.push(&d.total_capital);
                        row.push(&d.debt_weighting);
                        row.push(&d.equity_weighting);

                        let wacc = string_to_none(d.wacc);
                        row.push(&wacc);

                        row.push(&d.tax_rate_cash);
                        row.push(&d.ebiat);
                        row.push(&d.ufcf);
                        row.push(&d.sum_pv_ufcf);
                        row.push(&d.long_term_growth_rate);
                        row.push(&d.terminal_value);
                        row.push(&d.present_terminal_value);
                        row.push(&d.enterprise_value);
                        row.push(&d.net_debt);
                        row.push(&d.equity_value);
                        row.push(&d.equity_value_per_share);
                        row.push(&d.free_cash_flow_t1);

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

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponse {
    symbol: String,
    year: String,
    revenue: Option<f64>,
    revenue_percentage: Option<StringOrNumber>,
    ebitda: Option<f64>,
    ebitda_percentage: Option<StringOrNumber>,
    ebit: Option<f64>,
    ebit_percentage: Option<StringOrNumber>,
    depreciation: Option<f64>,
    depreciation_percentage: Option<StringOrNumber>,
    total_cash: Option<f64>,
    total_cash_percentage: Option<StringOrNumber>,
    receivables: Option<f64>,
    receivables_percentage: Option<StringOrNumber>,
    inventories: Option<f64>,
    inventories_percentage: Option<StringOrNumber>,
    payable: Option<f64>,
    payable_percentage: Option<StringOrNumber>,
    capital_expenditure: Option<f64>,
    capital_expenditure_percentage: Option<StringOrNumber>,
    price: Option<f64>,
    beta: Option<f64>,
    diluted_shares_outstanding: Option<f64>,

    #[serde(alias = "costofDebt")]
    cost_of_debt: Option<StringOrNumber>,

    tax_rate: Option<f64>,
    after_tax_cost_of_debt: Option<f64>,
    risk_free_rate: Option<f64>,
    market_risk_premium: Option<f64>,
    cost_of_equity: Option<f64>,
    total_debt: Option<f64>,
    total_equity: Option<f64>,
    total_capital: Option<f64>,
    debt_weighting: Option<f64>,
    equity_weighting: Option<f64>,
    wacc: Option<StringOrNumber>,
    tax_rate_cash: Option<f64>,
    ebiat: Option<f64>,
    ufcf: Option<f64>,
    sum_pv_ufcf: Option<f64>,
    long_term_growth_rate: Option<f64>,
    terminal_value: Option<f64>,
    present_terminal_value: Option<f64>,
    enterprise_value: Option<f64>,
    net_debt: Option<f64>,
    equity_value: Option<f64>,
    equity_value_per_share: Option<f64>,
    free_cash_flow_t1: Option<f64>,
}

#[derive(Debug, Reflect, Default)]
struct Entity {
    id: String,
    symbol: String,
    year: String,
    revenue: Option<f64>,
    revenue_percentage: Option<f64>,
    ebitda: Option<f64>,
    ebitda_percentage: Option<f64>,
    ebit: Option<f64>,
    ebit_percentage: Option<f64>,
    depreciation: Option<f64>,
    depreciation_percentage: Option<f64>,
    total_cash: Option<f64>,
    total_cash_percentage: Option<f64>,
    receivables: Option<f64>,
    receivables_percentage: Option<f64>,
    inventories: Option<f64>,
    inventories_percentage: Option<f64>,
    payable: Option<f64>,
    payable_percentage: Option<f64>,
    capital_expenditure: Option<f64>,
    capital_expenditure_percentage: Option<f64>,
    price: Option<f64>,
    beta: Option<f64>,
    diluted_shares_outstanding: Option<f64>,
    cost_of_debt: Option<f64>,
    tax_rate: Option<f64>,
    after_tax_cost_of_debt: Option<f64>,
    risk_free_rate: Option<f64>,
    market_risk_premium: Option<f64>,
    cost_of_equity: Option<f64>,
    total_debt: Option<f64>,
    total_equity: Option<f64>,
    total_capital: Option<f64>,
    debt_weighting: Option<f64>,
    equity_weighting: Option<f64>,
    wacc: Option<f64>,
    tax_rate_cash: Option<f64>,
    ebiat: Option<f64>,
    ufcf: Option<f64>,
    sum_pv_ufcf: Option<f64>,
    long_term_growth_rate: Option<f64>,
    terminal_value: Option<f64>,
    present_terminal_value: Option<f64>,
    enterprise_value: Option<f64>,
    net_debt: Option<f64>,
    equity_value: Option<f64>,
    equity_value_per_share: Option<f64>,
    free_cash_flow_t1: Option<f64>,
}

impl PgCopyStream for Entity {}
