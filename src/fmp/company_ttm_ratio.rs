use std::collections::HashSet;
use std::env;

use bevy_reflect::Reflect;
use bytes::buf::Reader as BytesBufReader;
use bytes::Bytes;
use csv::Reader;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_csv_reader;

const TASK_STEP: u8 = 9;
const TABLE_NAME: &str = "company_ttm_ratios";

pub async fn update_company_ttm_ratios(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Company TTM Ratios");
    logger.start();

    if *current_task_step < TASK_STEP {
        // FMP API

        let api_key = env::var("FMP_API_KEY").unwrap();
        let fmp_url = env::var("FMP_COMPANY_TTM_RATIO_BULK_URL").unwrap();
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
    let columns = ApiResponse::default().get_columns(None, None)?;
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

            // 동일한 종목이 있음.. 어쩔 수 없이 중복 검사 필요
            let mut symbol_hashset = HashSet::new();

            let mut data_iter = reader.deserialize::<ApiResponse>();
            while let Some(record) = data_iter.next() {
                if let Ok(d) = record {
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(59);

                    // 데이터에 ZMMK.TO,CASH.TO,MNY.TO,HISA.NE,NSAV.NE 이렇게 있는 경우를 확인함
                    if !d.symbol.contains(",") && symbol_hashset.get(&d.symbol).is_none() {
                        symbol_hashset.insert(d.symbol.clone());

                        row.push(&d.symbol);
                        row.push(&d.dividend_yiel_ttm);
                        row.push(&d.dividend_yiel_percentage_ttm);
                        row.push(&d.pe_ratio_ttm);
                        row.push(&d.peg_ratio_ttm);
                        row.push(&d.payout_ratio_ttm);
                        row.push(&d.current_ratio_ttm);
                        row.push(&d.quick_ratio_ttm);
                        row.push(&d.cash_ratio_ttm);
                        row.push(&d.days_of_sales_outstanding_ttm);
                        row.push(&d.days_of_inventory_outstanding_ttm);
                        row.push(&d.operating_cycle_ttm);
                        row.push(&d.days_of_payables_outstanding_ttm);
                        row.push(&d.cash_conversion_cycle_ttm);
                        row.push(&d.gross_profit_margin_ttm);
                        row.push(&d.operating_profit_margin_ttm);
                        row.push(&d.pretax_profit_margin_ttm);
                        row.push(&d.net_profit_margin_ttm);
                        row.push(&d.effective_tax_rate_ttm);
                        row.push(&d.return_on_assets_ttm);
                        row.push(&d.return_on_equity_ttm);
                        row.push(&d.return_on_capital_employed_ttm);
                        row.push(&d.net_income_per_ebt_ttm);
                        row.push(&d.ebt_per_ebit_ttm);
                        row.push(&d.ebit_per_revenue_ttm);
                        row.push(&d.debt_ratio_ttm);
                        row.push(&d.debt_equity_ratio_ttm);
                        row.push(&d.long_term_debt_to_capitalization_ttm);
                        row.push(&d.total_debt_to_capitalization_ttm);
                        row.push(&d.interest_coverage_ttm);
                        row.push(&d.cash_flow_to_debt_ratio_ttm);
                        row.push(&d.company_equity_multiplier_ttm);
                        row.push(&d.receivables_turnover_ttm);
                        row.push(&d.payables_turnover_ttm);
                        row.push(&d.inventory_turnover_ttm);
                        row.push(&d.fixed_asset_turnover_ttm);
                        row.push(&d.asset_turnover_ttm);
                        row.push(&d.operating_cash_flow_per_share_ttm);
                        row.push(&d.free_cash_flow_per_share_ttm);
                        row.push(&d.cash_per_share_ttm);
                        row.push(&d.operating_cash_flow_sales_ratio_ttm);
                        row.push(&d.free_cash_flow_operating_cash_flow_ratio_ttm);
                        row.push(&d.cash_flow_coverage_ratios_ttm);
                        row.push(&d.short_term_coverage_ratios_ttm);
                        row.push(&d.capital_expenditure_coverage_ratio_ttm);
                        row.push(&d.dividend_paid_and_capex_coverage_ratio_ttm);
                        row.push(&d.price_book_value_ratio_ttm);
                        row.push(&d.price_to_book_ratio_ttm);
                        row.push(&d.price_to_sales_ratio_ttm);
                        row.push(&d.price_earnings_ratio_ttm);
                        row.push(&d.price_to_free_cash_flows_ratio_ttm);
                        row.push(&d.price_to_operating_cash_flows_ratio_ttm);
                        row.push(&d.price_cash_flow_ratio_ttm);
                        row.push(&d.price_earnings_to_growth_ratio_ttm);
                        row.push(&d.price_sales_ratio_ttm);
                        row.push(&d.dividend_yield_ttm);
                        row.push(&d.enterprise_value_multiple_ttm);
                        row.push(&d.price_fair_value_ttm);
                        row.push(&d.dividend_per_share_ttm);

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
    symbol: String,

    #[serde(alias = "dividendYielTTM")]
    dividend_yiel_ttm: Option<f64>,

    #[serde(alias = "dividendYielPercentageTTM")]
    dividend_yiel_percentage_ttm: Option<f64>,

    #[serde(alias = "peRatioTTM")]
    pe_ratio_ttm: Option<f64>,

    #[serde(alias = "pegRatioTTM")]
    peg_ratio_ttm: Option<f64>,

    #[serde(alias = "payoutRatioTTM")]
    payout_ratio_ttm: Option<f64>,

    #[serde(alias = "currentRatioTTM")]
    current_ratio_ttm: Option<f64>,

    #[serde(alias = "quickRatioTTM")]
    quick_ratio_ttm: Option<f64>,

    #[serde(alias = "cashRatioTTM")]
    cash_ratio_ttm: Option<f64>,

    #[serde(alias = "daysOfSalesOutstandingTTM")]
    days_of_sales_outstanding_ttm: Option<f64>,

    #[serde(alias = "daysOfInventoryOutstandingTTM")]
    days_of_inventory_outstanding_ttm: Option<f64>,

    #[serde(alias = "operatingCycleTTM")]
    operating_cycle_ttm: Option<f64>,

    #[serde(alias = "daysOfPayablesOutstandingTTM")]
    days_of_payables_outstanding_ttm: Option<f64>,

    #[serde(alias = "cashConversionCycleTTM")]
    cash_conversion_cycle_ttm: Option<f64>,

    #[serde(alias = "grossProfitMarginTTM")]
    gross_profit_margin_ttm: Option<f64>,

    #[serde(alias = "operatingProfitMarginTTM")]
    operating_profit_margin_ttm: Option<f64>,

    #[serde(alias = "pretaxProfitMarginTTM")]
    pretax_profit_margin_ttm: Option<f64>,

    #[serde(alias = "netProfitMarginTTM")]
    net_profit_margin_ttm: Option<f64>,

    #[serde(alias = "effectiveTaxRateTTM")]
    effective_tax_rate_ttm: Option<f64>,

    #[serde(alias = "returnOnAssetsTTM")]
    return_on_assets_ttm: Option<f64>,

    #[serde(alias = "returnOnEquityTTM")]
    return_on_equity_ttm: Option<f64>,

    #[serde(alias = "returnOnCapitalEmployedTTM")]
    return_on_capital_employed_ttm: Option<f64>,

    #[serde(alias = "netIncomePerEBTTTM")]
    net_income_per_ebt_ttm: Option<f64>,

    #[serde(alias = "ebtPerEbitTTM")]
    ebt_per_ebit_ttm: Option<f64>,

    #[serde(alias = "ebitPerRevenueTTM")]
    ebit_per_revenue_ttm: Option<f64>,

    #[serde(alias = "debtRatioTTM")]
    debt_ratio_ttm: Option<f64>,

    #[serde(alias = "debtEquityRatioTTM")]
    debt_equity_ratio_ttm: Option<f64>,

    #[serde(alias = "longTermDebtToCapitalizationTTM")]
    long_term_debt_to_capitalization_ttm: Option<f64>,

    #[serde(alias = "totalDebtToCapitalizationTTM")]
    total_debt_to_capitalization_ttm: Option<f64>,

    #[serde(alias = "interestCoverageTTM")]
    interest_coverage_ttm: Option<f64>,

    #[serde(alias = "cashFlowToDebtRatioTTM")]
    cash_flow_to_debt_ratio_ttm: Option<f64>,

    #[serde(alias = "companyEquityMultiplierTTM")]
    company_equity_multiplier_ttm: Option<f64>,

    #[serde(alias = "receivablesTurnoverTTM")]
    receivables_turnover_ttm: Option<f64>,

    #[serde(alias = "payablesTurnoverTTM")]
    payables_turnover_ttm: Option<f64>,

    #[serde(alias = "inventoryTurnoverTTM")]
    inventory_turnover_ttm: Option<f64>,

    #[serde(alias = "fixedAssetTurnoverTTM")]
    fixed_asset_turnover_ttm: Option<f64>,

    #[serde(alias = "assetTurnoverTTM")]
    asset_turnover_ttm: Option<f64>,

    #[serde(alias = "operatingCashFlowPerShareTTM")]
    operating_cash_flow_per_share_ttm: Option<f64>,

    #[serde(alias = "freeCashFlowPerShareTTM")]
    free_cash_flow_per_share_ttm: Option<f64>,

    #[serde(alias = "cashPerShareTTM")]
    cash_per_share_ttm: Option<f64>,

    #[serde(alias = "operatingCashFlowSalesRatioTTM")]
    operating_cash_flow_sales_ratio_ttm: Option<f64>,

    #[serde(alias = "freeCashFlowOperatingCashFlowRatioTTM")]
    free_cash_flow_operating_cash_flow_ratio_ttm: Option<f64>,

    #[serde(alias = "cashFlowCoverageRatiosTTM")]
    cash_flow_coverage_ratios_ttm: Option<f64>,

    #[serde(alias = "shortTermCoverageRatiosTTM")]
    short_term_coverage_ratios_ttm: Option<f64>,

    #[serde(alias = "capitalExpenditureCoverageRatioTTM")]
    capital_expenditure_coverage_ratio_ttm: Option<f64>,

    #[serde(alias = "dividendPaidAndCapexCoverageRatioTTM")]
    dividend_paid_and_capex_coverage_ratio_ttm: Option<f64>,

    #[serde(alias = "priceBookValueRatioTTM")]
    price_book_value_ratio_ttm: Option<f64>,

    #[serde(alias = "priceToBookRatioTTM")]
    price_to_book_ratio_ttm: Option<f64>,

    #[serde(alias = "priceToSalesRatioTTM")]
    price_to_sales_ratio_ttm: Option<f64>,

    #[serde(alias = "priceEarningsRatioTTM")]
    price_earnings_ratio_ttm: Option<f64>,

    #[serde(alias = "priceToFreeCashFlowsRatioTTM")]
    price_to_free_cash_flows_ratio_ttm: Option<f64>,

    #[serde(alias = "priceToOperatingCashFlowsRatioTTM")]
    price_to_operating_cash_flows_ratio_ttm: Option<f64>,

    #[serde(alias = "priceCashFlowRatioTTM")]
    price_cash_flow_ratio_ttm: Option<f64>,

    #[serde(alias = "priceEarningsToGrowthRatioTTM")]
    price_earnings_to_growth_ratio_ttm: Option<f64>,

    #[serde(alias = "priceSalesRatioTTM")]
    price_sales_ratio_ttm: Option<f64>,

    #[serde(alias = "dividendYieldTTM")]
    dividend_yield_ttm: Option<f64>,

    #[serde(alias = "enterpriseValueMultipleTTM")]
    enterprise_value_multiple_ttm: Option<f64>,

    #[serde(alias = "priceFairValueTTM")]
    price_fair_value_ttm: Option<f64>,

    #[serde(alias = "dividendPerShareTTM")]
    dividend_per_share_ttm: Option<f64>,
}

impl PgCopyStream for ApiResponse {}
