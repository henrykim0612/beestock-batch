use std::env;

use bevy_reflect::Reflect;
use bytes::buf::Reader as BytesBufReader;
use bytes::Bytes;
use csv::Reader;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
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

const TASK_STEP: u8 = 10;
const TABLE_NAME: &str = "income_statements";

pub async fn update_income_statements(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Income statements");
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
    let fmp_url = env::var("FMP_INCOME_STATEMENT_URL").unwrap();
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
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(39);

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
                    row.push(&d.revenue);
                    row.push(&d.cost_of_revenue);
                    row.push(&d.gross_profit);
                    row.push(&d.gross_profit_ratio);
                    row.push(&d.research_and_development_expenses);
                    row.push(&d.general_and_administrative_expenses);
                    row.push(&d.selling_and_marketing_expenses);
                    row.push(&d.selling_general_and_administrative_expenses);

                    // 자체계산 처리
                    let other_expenses: Option<f64> = if d.revenue != None
                        && d.cost_and_expenses != None
                        && d.operating_income != None
                        && d.other_expenses != None
                    {
                        let a = Decimal::from_f64(d.revenue.unwrap()).unwrap();
                        let b = Decimal::from_f64(d.cost_and_expenses.unwrap()).unwrap();
                        let c = Decimal::from_f64(d.operating_income.unwrap()).unwrap();
                        let d = Decimal::from_f64(d.other_expenses.unwrap()).unwrap();

                        Some((a + b + c + d).to_f64().unwrap())
                    } else {
                        None
                    };
                    row.push(&other_expenses);

                    row.push(&d.operating_expenses);
                    row.push(&d.cost_and_expenses);
                    row.push(&d.interest_expense);
                    row.push(&d.depreciation_and_amortization);
                    row.push(&d.ebitda);
                    row.push(&d.ebitda_ratio);
                    row.push(&d.operating_income);
                    row.push(&d.operating_income_ratio);
                    row.push(&d.total_other_income_expenses_net);
                    row.push(&d.income_before_tax);
                    row.push(&d.income_before_tax_ratio);

                    // 자체계산 처리
                    let income_tax_expense: Option<f64> = if d.income_before_tax != None
                        && d.income_tax_expense != None
                        && d.net_income != None
                    {
                        let a = Decimal::from_f64(d.income_before_tax.unwrap()).unwrap();
                        let b = Decimal::from_f64(d.income_tax_expense.unwrap()).unwrap();
                        let c = Decimal::from_f64(d.net_income.unwrap()).unwrap();
                        Some((a + b - c + b).to_f64().unwrap())
                    } else {
                        None
                    };
                    row.push(&income_tax_expense);

                    row.push(&d.net_income);
                    row.push(&d.net_income_ratio);
                    row.push(&d.eps);
                    row.push(&d.eps_diluted);
                    row.push(&d.weighted_average_shs_out);
                    row.push(&d.weighted_average_shs_out_dil);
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
    revenue: Option<f64>,
    cost_of_revenue: Option<f64>,
    gross_profit: Option<f64>,
    gross_profit_ratio: Option<f64>,

    #[serde(alias = "ResearchAndDevelopmentExpenses")]
    research_and_development_expenses: Option<f64>,

    #[serde(alias = "GeneralAndAdministrativeExpenses")]
    general_and_administrative_expenses: Option<f64>,

    #[serde(alias = "SellingAndMarketingExpenses")]
    selling_and_marketing_expenses: Option<f64>,

    #[serde(alias = "SellingGeneralAndAdministrativeExpenses")]
    selling_general_and_administrative_expenses: Option<f64>,

    other_expenses: Option<f64>,
    operating_expenses: Option<f64>,
    cost_and_expenses: Option<f64>,
    interest_expense: Option<f64>,
    depreciation_and_amortization: Option<f64>,

    #[serde(alias = "EBITDA")]
    ebitda: Option<f64>,

    #[serde(alias = "EBITDARatio")]
    ebitda_ratio: Option<f64>,

    operating_income: Option<f64>,
    operating_income_ratio: Option<f64>,
    total_other_income_expenses_net: Option<f64>,
    income_before_tax: Option<f64>,
    income_before_tax_ratio: Option<f64>,
    income_tax_expense: Option<f64>,
    net_income: Option<f64>,
    net_income_ratio: Option<f64>,

    #[serde(alias = "EPS")]
    eps: Option<f64>,

    #[serde(alias = "EPSDiluted")]
    eps_diluted: Option<f64>,

    weighted_average_shs_out: Option<f64>,
    weighted_average_shs_out_dil: Option<f64>,
    link: Option<String>,
    final_link: Option<String>,
}

impl PgCopyStream for ApiResponse {}
