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
use crate::helper::logger::DebugLogger;
use crate::http::fetch_csv_reader;

const TASK_STEP: u8 = 31;
const TABLE_NAME: &str = "key_metrics_ttm";

pub async fn update_key_metrics_ttm(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Key Metrics TTM");
    logger.start();

    if *current_task_step < TASK_STEP {
        // FMP API

        let api_key = env::var("FMP_API_KEY").unwrap();
        let fmp_url = env::var("FMP_KEY_METRICS_TTM_URL").unwrap();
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

            let mut data_iter = reader.deserialize::<ApiResponse>();
            while let Some(record) = data_iter.next() {
                if let Ok(d) = record {
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(62);

                    let id = format!("{}", Uuid::new_v4());
                    row.push(&id);

                    row.push(&d.symbol);
                    row.push(&d.revenue_per_share_ttm);
                    row.push(&d.net_income_per_share_ttm);
                    row.push(&d.operating_cash_flow_per_share_ttm);
                    row.push(&d.free_cash_flow_per_share_ttm);
                    row.push(&d.cash_per_share_ttm);
                    row.push(&d.book_value_per_share_ttm);
                    row.push(&d.tangible_book_value_per_share_ttm);
                    row.push(&d.shareholders_equity_per_share_ttm);
                    row.push(&d.interest_debt_per_share_ttm);
                    row.push(&d.market_cap_ttm);
                    row.push(&d.enterprise_value_ttm);
                    row.push(&d.pe_ratio_ttm);
                    row.push(&d.price_to_sales_ratio_ttm);
                    row.push(&d.pocf_ratio_ttm);
                    row.push(&d.pfcf_ratio_ttm);
                    row.push(&d.pb_ratio_ttm);
                    row.push(&d.ptb_ratio_ttm);
                    row.push(&d.ev_to_sales_ttm);
                    row.push(&d.enterprise_value_over_ebitda_ttm);
                    row.push(&d.ev_to_operating_cash_flow_ttm);
                    row.push(&d.ev_to_free_cash_flow_ttm);
                    row.push(&d.earnings_yield_ttm);
                    row.push(&d.free_cash_flow_yield_ttm);
                    row.push(&d.debt_to_equity_ttm);
                    row.push(&d.debt_to_assets_ttm);
                    row.push(&d.net_debt_to_ebitda_ttm);
                    row.push(&d.current_ratio_ttm);
                    row.push(&d.interest_coverage_ttm);
                    row.push(&d.income_quality_ttm);
                    row.push(&d.dividend_yield_ttm);
                    row.push(&d.dividend_yield_percentage_ttm);
                    row.push(&d.payout_ratio_ttm);
                    row.push(&d.sales_general_and_administrative_to_revenue_ttm);
                    row.push(&d.research_and_developement_to_revenue_ttm);
                    row.push(&d.intangibles_to_total_assets_ttm);
                    row.push(&d.capex_to_operating_cash_flow_ttm);
                    row.push(&d.capex_to_revenue_ttm);
                    row.push(&d.capex_to_depreciation_ttm);
                    row.push(&d.stock_based_compensation_to_revenue_ttm);
                    row.push(&d.graham_number_ttm);
                    row.push(&d.roic_ttm);
                    row.push(&d.return_on_tangible_assets_ttm);
                    row.push(&d.graham_net_net_ttm);
                    row.push(&d.working_capital_ttm);
                    row.push(&d.tangible_asset_value_ttm);
                    row.push(&d.net_current_asset_value_ttm);
                    row.push(&d.invested_capital_ttm);
                    row.push(&d.average_receivables_ttm);
                    row.push(&d.average_payables_ttm);
                    row.push(&d.average_inventory_ttm);
                    row.push(&d.days_sales_outstanding_ttm);
                    row.push(&d.days_payables_outstanding_ttm);
                    row.push(&d.days_of_inventory_on_hand_ttm);
                    row.push(&d.receivables_turnover_ttm);
                    row.push(&d.payables_turnover_ttm);
                    row.push(&d.inventory_turnover_ttm);
                    row.push(&d.roe_ttm);
                    row.push(&d.capex_per_share_ttm);
                    row.push(&d.dividend_per_share_ttm);
                    row.push(&d.debt_to_market_cap_ttm);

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

    #[serde(alias = "revenuePerShareTTM")]
    revenue_per_share_ttm: Option<f64>,

    #[serde(alias = "netIncomePerShareTTM")]
    net_income_per_share_ttm: Option<f64>,

    #[serde(alias = "operatingCashFlowPerShareTTM")]
    operating_cash_flow_per_share_ttm: Option<f64>,

    #[serde(alias = "freeCashFlowPerShareTTM")]
    free_cash_flow_per_share_ttm: Option<f64>,

    #[serde(alias = "cashPerShareTTM")]
    cash_per_share_ttm: Option<f64>,

    #[serde(alias = "bookValuePerShareTTM")]
    book_value_per_share_ttm: Option<f64>,

    #[serde(alias = "tangibleBookValuePerShareTTM")]
    tangible_book_value_per_share_ttm: Option<f64>,

    #[serde(alias = "shareholdersEquityPerShareTTM")]
    shareholders_equity_per_share_ttm: Option<f64>,

    #[serde(alias = "interestDebtPerShareTTM")]
    interest_debt_per_share_ttm: Option<f64>,

    #[serde(alias = "marketCapTTM")]
    market_cap_ttm: Option<f64>,

    #[serde(alias = "enterpriseValueTTM")]
    enterprise_value_ttm: Option<f64>,

    #[serde(alias = "peRatioTTM")]
    pe_ratio_ttm: Option<f64>,

    #[serde(alias = "priceToSalesRatioTTM")]
    price_to_sales_ratio_ttm: Option<f64>,

    #[serde(alias = "pocfratioTTM")]
    pocf_ratio_ttm: Option<f64>,

    #[serde(alias = "pfcfRatioTTM")]
    pfcf_ratio_ttm: Option<f64>,

    #[serde(alias = "pbRatioTTM")]
    pb_ratio_ttm: Option<f64>,

    #[serde(alias = "ptbRatioTTM")]
    ptb_ratio_ttm: Option<f64>,

    #[serde(alias = "evToSalesTTM")]
    ev_to_sales_ttm: Option<f64>,

    #[serde(alias = "enterpriseValueOverEBITDATTM")]
    enterprise_value_over_ebitda_ttm: Option<f64>,

    #[serde(alias = "evToOperatingCashFlowTTM")]
    ev_to_operating_cash_flow_ttm: Option<f64>,

    #[serde(alias = "evToFreeCashFlowTTM")]
    ev_to_free_cash_flow_ttm: Option<f64>,

    #[serde(alias = "earningsYieldTTM")]
    earnings_yield_ttm: Option<f64>,

    #[serde(alias = "freeCashFlowYieldTTM")]
    free_cash_flow_yield_ttm: Option<f64>,

    #[serde(alias = "debtToEquityTTM")]
    debt_to_equity_ttm: Option<f64>,

    #[serde(alias = "debtToAssetsTTM")]
    debt_to_assets_ttm: Option<f64>,

    #[serde(alias = "netDebtToEBITDATTM")]
    net_debt_to_ebitda_ttm: Option<f64>,

    #[serde(alias = "currentRatioTTM")]
    current_ratio_ttm: Option<f64>,

    #[serde(alias = "interestCoverageTTM")]
    interest_coverage_ttm: Option<f64>,

    #[serde(alias = "incomeQualityTTM")]
    income_quality_ttm: Option<f64>,

    #[serde(alias = "dividendYieldTTM")]
    dividend_yield_ttm: Option<f64>,

    #[serde(alias = "dividendYieldPercentageTTM")]
    dividend_yield_percentage_ttm: Option<f64>,

    #[serde(alias = "payoutRatioTTM")]
    payout_ratio_ttm: Option<f64>,

    #[serde(alias = "salesGeneralAndAdministrativeToRevenueTTM")]
    sales_general_and_administrative_to_revenue_ttm: Option<f64>,

    #[serde(alias = "researchAndDevelopementToRevenueTTM")]
    research_and_developement_to_revenue_ttm: Option<f64>,

    #[serde(alias = "intangiblesToTotalAssetsTTM")]
    intangibles_to_total_assets_ttm: Option<f64>,

    #[serde(alias = "capexToOperatingCashFlowTTM")]
    capex_to_operating_cash_flow_ttm: Option<f64>,

    #[serde(alias = "capexToRevenueTTM")]
    capex_to_revenue_ttm: Option<f64>,

    #[serde(alias = "capexToDepreciationTTM")]
    capex_to_depreciation_ttm: Option<f64>,

    #[serde(alias = "stockBasedCompensationToRevenueTTM")]
    stock_based_compensation_to_revenue_ttm: Option<f64>,

    #[serde(alias = "grahamNumberTTM")]
    graham_number_ttm: Option<f64>,

    #[serde(alias = "roicTTM")]
    roic_ttm: Option<f64>,

    #[serde(alias = "returnOnTangibleAssetsTTM")]
    return_on_tangible_assets_ttm: Option<f64>,

    #[serde(alias = "grahamNetNetTTM")]
    graham_net_net_ttm: Option<f64>,

    #[serde(alias = "workingCapitalTTM")]
    working_capital_ttm: Option<f64>,

    #[serde(alias = "tangibleAssetValueTTM")]
    tangible_asset_value_ttm: Option<f64>,

    #[serde(alias = "netCurrentAssetValueTTM")]
    net_current_asset_value_ttm: Option<f64>,

    #[serde(alias = "investedCapitalTTM")]
    invested_capital_ttm: Option<f64>,

    #[serde(alias = "averageReceivablesTTM")]
    average_receivables_ttm: Option<f64>,

    #[serde(alias = "averagePayablesTTM")]
    average_payables_ttm: Option<f64>,

    #[serde(alias = "averageInventoryTTM")]
    average_inventory_ttm: Option<f64>,

    #[serde(alias = "daysSalesOutstandingTTM")]
    days_sales_outstanding_ttm: Option<f64>,

    #[serde(alias = "daysPayablesOutstandingTTM")]
    days_payables_outstanding_ttm: Option<f64>,

    #[serde(alias = "daysOfInventoryOnHandTTM")]
    days_of_inventory_on_hand_ttm: Option<f64>,

    #[serde(alias = "receivablesTurnoverTTM")]
    receivables_turnover_ttm: Option<f64>,

    #[serde(alias = "payablesTurnoverTTM")]
    payables_turnover_ttm: Option<f64>,

    #[serde(alias = "inventoryTurnoverTTM")]
    inventory_turnover_ttm: Option<f64>,

    #[serde(alias = "roeTTM")]
    roe_ttm: Option<f64>,

    #[serde(alias = "capexPerShareTTM")]
    capex_per_share_ttm: Option<f64>,

    #[serde(alias = "dividendPerShareTTM")]
    dividend_per_share_ttm: Option<f64>,

    #[serde(alias = "debtToMarketCapTTM")]
    debt_to_market_cap_ttm: Option<f64>,
}

impl PgCopyStream for ApiResponse {}
