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

const TASK_STEP: u8 = 12;
const TABLE_NAME: &str = "cash_flow_statements";

pub async fn update_cash_flow_statements(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Cash Flow Statements");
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
    let fmp_url = env::var("FMP_CASH_FLOW_STATEMENT_URL").unwrap();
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
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(42);

                    let id = format!("{}", Uuid::new_v4());
                    row.push(&id);

                    let quarter = convert_period_to_quarter(&d.period);
                    row.push(&quarter);

                    row.push(&d.symbol);
                    row.push(&d.base_date);
                    row.push(&d.reported_currency);
                    row.push(&d.cik);
                    row.push(&d.filling_date);
                    row.push(&d.accepted_date);
                    row.push(&d.calendar_year);
                    row.push(&d.period);
                    row.push(&d.net_income);
                    row.push(&d.depreciation_and_amortization);
                    row.push(&d.deferred_income_tax);
                    row.push(&d.stock_based_compensation);
                    row.push(&d.change_in_working_capital);
                    row.push(&d.accounts_receivables);
                    row.push(&d.inventory);
                    row.push(&d.accounts_payables);
                    row.push(&d.other_working_capital);
                    row.push(&d.other_non_cash_items);
                    row.push(&d.net_cash_provided_by_operating_activites);
                    row.push(&d.investments_in_property_plant_and_equipment);
                    row.push(&d.acquisitions_net);
                    row.push(&d.purchases_of_investments);
                    row.push(&d.sales_maturities_of_investments);
                    row.push(&d.other_investing_activites);
                    row.push(&d.net_cash_used_for_investing_activites);
                    row.push(&d.debt_repayment);
                    row.push(&d.common_stock_issued);
                    row.push(&d.common_stock_repurchased);
                    row.push(&d.dividends_paid);
                    row.push(&d.other_financing_activites);
                    row.push(&d.net_cash_used_provided_by_financing_activities);
                    row.push(&d.effect_of_forex_changes_on_cash);
                    row.push(&d.net_change_in_cash);
                    row.push(&d.cash_at_end_of_period);
                    row.push(&d.cash_at_beginning_of_period);
                    row.push(&d.operating_cash_flow);
                    row.push(&d.capital_expenditure);
                    row.push(&d.free_cash_flow);
                    row.push(&d.link);
                    row.push(&d.final_link);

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
    reported_currency: Option<String>,
    cik: Option<String>,
    filling_date: Option<String>,
    accepted_date: Option<String>,
    calendar_year: i16,
    period: String,
    net_income: Option<f64>,
    depreciation_and_amortization: Option<f64>,
    deferred_income_tax: Option<f64>,
    stock_based_compensation: Option<f64>,
    change_in_working_capital: Option<f64>,
    accounts_receivables: Option<f64>,
    inventory: Option<f64>,
    accounts_payables: Option<f64>,
    other_working_capital: Option<f64>,
    other_non_cash_items: Option<f64>,
    net_cash_provided_by_operating_activites: Option<f64>,
    investments_in_property_plant_and_equipment: Option<f64>,
    acquisitions_net: Option<f64>,
    purchases_of_investments: Option<f64>,
    sales_maturities_of_investments: Option<f64>,
    other_investing_activites: Option<f64>,
    net_cash_used_for_investing_activites: Option<f64>,
    debt_repayment: Option<f64>,
    common_stock_issued: Option<f64>,
    common_stock_repurchased: Option<f64>,
    dividends_paid: Option<f64>,
    other_financing_activites: Option<f64>,
    net_cash_used_provided_by_financing_activities: Option<f64>,
    effect_of_forex_changes_on_cash: Option<f64>,
    net_change_in_cash: Option<f64>,
    cash_at_end_of_period: Option<f64>,
    cash_at_beginning_of_period: Option<f64>,
    operating_cash_flow: Option<f64>,
    capital_expenditure: Option<f64>,
    free_cash_flow: Option<f64>,
    link: Option<String>,
    final_link: Option<String>,
}

impl PgCopyStream for ApiResponse {}
