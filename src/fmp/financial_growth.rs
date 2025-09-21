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

const TASK_STEP: u8 = 14;
const TABLE_NAME: &str = "financial_growths";

pub async fn update_financial_growths(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Financial Growths");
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
    let fmp_url = env::var("FMP_FINANCIAL_GROWTH_URL").unwrap();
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
                    row.push(&d.period);
                    row.push(&d.revenue_growth);
                    row.push(&d.gross_profit_growth);
                    row.push(&d.ebit_growth);
                    row.push(&d.operating_income_growth);
                    row.push(&d.net_income_growth);
                    row.push(&d.eps_growth);
                    row.push(&d.eps_diluted_growth);
                    row.push(&d.weighted_average_shares_growth);
                    row.push(&d.weighted_average_shares_diluted_growth);
                    row.push(&d.dividends_per_share_growth);
                    row.push(&d.operating_cash_flow_growth);
                    row.push(&d.free_cash_flow_growth);
                    row.push(&d.ten_y_revenue_growth_per_share);
                    row.push(&d.five_y_revenue_growth_per_share);
                    row.push(&d.three_y_revenue_growth_per_share);
                    row.push(&d.ten_y_operating_cf_growth_per_share);
                    row.push(&d.five_y_operating_cf_growth_per_share);
                    row.push(&d.three_y_operating_cf_growth_per_share);
                    row.push(&d.ten_y_net_income_growth_per_share);
                    row.push(&d.five_y_net_income_growth_per_share);
                    row.push(&d.three_y_net_income_growth_per_share);
                    row.push(&d.ten_y_share_holders_equity_growth_per_share);
                    row.push(&d.five_y_share_holders_equity_growth_per_share);
                    row.push(&d.three_y_share_holders_equity_growth_per_share);
                    row.push(&d.ten_y_dividend_per_share_growth_per_share);
                    row.push(&d.five_y_dividend_per_share_growth_per_share);
                    row.push(&d.three_y_dividend_per_share_growth_per_share);
                    row.push(&d.receivables_growth);
                    row.push(&d.inventory_growth);
                    row.push(&d.asset_growth);
                    row.push(&d.book_value_per_share_growth);
                    row.push(&d.debt_growth);
                    row.push(&d.rd_expense_growth);
                    row.push(&d.sga_expenses_growth);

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
    revenue_growth: Option<f64>,
    gross_profit_growth: Option<f64>,

    #[serde(alias = "EBITGrowth")]
    ebit_growth: Option<f64>,

    operating_income_growth: Option<f64>,
    net_income_growth: Option<f64>,

    #[serde(alias = "EPSGrowth")]
    eps_growth: Option<f64>,

    #[serde(alias = "EPSDilutedGrowth")]
    eps_diluted_growth: Option<f64>,

    weighted_average_shares_growth: Option<f64>,
    weighted_average_shares_diluted_growth: Option<f64>,

    #[serde(alias = "dividendsperShareGrowth")]
    dividends_per_share_growth: Option<f64>,

    operating_cash_flow_growth: Option<f64>,
    free_cash_flow_growth: Option<f64>,

    #[serde(alias = "tenYRevenueGrowthPerShare")]
    ten_y_revenue_growth_per_share: Option<f64>,

    #[serde(alias = "fiveYRevenueGrowthPerShare")]
    five_y_revenue_growth_per_share: Option<f64>,

    #[serde(alias = "threeYRevenueGrowthPerShare")]
    three_y_revenue_growth_per_share: Option<f64>,

    #[serde(alias = "tenYOperatingCFGrowthPerShare")]
    ten_y_operating_cf_growth_per_share: Option<f64>,

    #[serde(alias = "fiveYOperatingCFGrowthPerShare")]
    five_y_operating_cf_growth_per_share: Option<f64>,

    #[serde(alias = "threeYOperatingCFGrowthPerShare")]
    three_y_operating_cf_growth_per_share: Option<f64>,

    #[serde(alias = "tenYNetIncomeGrowthPerShare")]
    ten_y_net_income_growth_per_share: Option<f64>,

    #[serde(alias = "fiveYNetIncomeGrowthPerShare")]
    five_y_net_income_growth_per_share: Option<f64>,

    #[serde(alias = "threeYNetIncomeGrowthPerShare")]
    three_y_net_income_growth_per_share: Option<f64>,

    #[serde(alias = "tenYShareholdersEquityGrowthPerShare")]
    ten_y_share_holders_equity_growth_per_share: Option<f64>,

    #[serde(alias = "fiveYShareholdersEquityGrowthPerShare")]
    five_y_share_holders_equity_growth_per_share: Option<f64>,

    #[serde(alias = "threeYShareholdersEquityGrowthPerShare")]
    three_y_share_holders_equity_growth_per_share: Option<f64>,

    #[serde(alias = "tenYDividendperShareGrowthPerShare")]
    ten_y_dividend_per_share_growth_per_share: Option<f64>,

    #[serde(alias = "fiveYDividendperShareGrowthPerShare")]
    five_y_dividend_per_share_growth_per_share: Option<f64>,

    #[serde(alias = "threeYDividendperShareGrowthPerShare")]
    three_y_dividend_per_share_growth_per_share: Option<f64>,

    receivables_growth: Option<f64>,
    inventory_growth: Option<f64>,
    asset_growth: Option<f64>,

    #[serde(alias = "bookValueperShareGrowth")]
    book_value_per_share_growth: Option<f64>,

    debt_growth: Option<f64>,

    #[serde(alias = "RDExpenseGrowth")]
    rd_expense_growth: Option<f64>,

    #[serde(alias = "SGAExpensesGrowth")]
    sga_expenses_growth: Option<f64>,
}

impl PgCopyStream for ApiResponse {}
