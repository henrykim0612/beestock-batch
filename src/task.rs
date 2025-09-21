use crate::error::AppError;
use crate::fmp::advanced_discounted_cash_flow::update_advanced_discounted_cash_flows;
use crate::fmp::advanced_levered_discounted_cash_flows::update_advanced_levered_discounted_cash_flows;
use crate::fmp::balance_sheet::update_balance_sheets;
use crate::fmp::balance_sheet_statement_growth::update_balance_sheet_statement_growths;
use crate::fmp::cash_flow_statement::update_cash_flow_statements;
use crate::fmp::cash_flow_statement_growth::update_cash_flow_statement_growths;
use crate::fmp::company_profile::update_company_profiles;
use crate::fmp::company_ttm_ratio::update_company_ttm_ratios;
use crate::fmp::consensus_of_grade::update_consensus_of_grades;
use crate::fmp::dow_jones_company::update_dow_jones_companies;
use crate::fmp::earning_calendar::update_earning_calendars;
use crate::fmp::earning_call_transcript::update_earning_call_transcripts;
use crate::fmp::economic_calendar::update_economic_calendars;
use crate::fmp::esg_risk_rating::update_esg_risk_ratings;
use crate::fmp::esg_score::update_esg_scores;
use crate::fmp::etf_country_weighting::update_etf_country_weightings;
use crate::fmp::etf_holder::update_etf_holders;
use crate::fmp::etf_info::update_etf_info;
use crate::fmp::etf_sector_weighting::update_etf_sector_weightings;
use crate::fmp::financial_growth::update_financial_growths;
use crate::fmp::financial_ratio::update_financial_ratios;
use crate::fmp::geographical_revenue::update_geographical_revenues;
use crate::fmp::historical_daily_discounted_cash_flow::update_historical_daily_discounted_cash_flows;
use crate::fmp::historical_discounted_cash_flow::update_historical_discounted_cash_flows;
use crate::fmp::historical_market_capitalization::update_historical_market_capitalization;
use crate::fmp::historical_price::update_historical_prices;
use crate::fmp::historical_stock_dividend::update_historical_stock_dividends;
use crate::fmp::income_statement::update_income_statements;
use crate::fmp::income_statement_growth::update_income_statement_growths;
use crate::fmp::ipo_calendar::update_ipo_calendars;
use crate::fmp::key_metrics::update_key_metrics;
use crate::fmp::key_metrics_ttm::update_key_metrics_ttm;
use crate::fmp::nasdaq_company::update_nasdaq_companies;
use crate::fmp::nyse_holiday::update_nyse_holidays_and_trading_hours;
use crate::fmp::sales_revenue::update_sales_revenues;
use crate::fmp::sec_filing::update_sec_filings;
use crate::fmp::sp500_company::update_sp500_companies;
use crate::fmp::stock_dividend_calendar::update_stock_dividend_calendars;
use crate::fmp::stock_news::update_stock_news;
use crate::fmp::stock_split_calendar::update_stock_split_calendars;
use crate::fmp::symbol_change::update_symbol_changes;
use crate::fmp::symbol_ownership::update_symbol_ownerships;
use crate::fmp::symbol_ownership_percent::update_symbol_ownership_percent;
use crate::fmp::symbol_up_down_grade::update_symbol_up_down_grades;
use crate::fmp::symbol_yoy::update_symbol_yoys;
use crate::news::global_news::update_global_news;
use crate::peergroup::peer_group_market_capitalization::update_peer_group_market_capitalization;
use crate::portfolio::update_portfolios;

// 메인 스케줄러 실행
pub async fn do_main_task(current_task_step: &mut u8) -> Result<(), AppError> {
    // Calendars
    let _ = update_nyse_holidays_and_trading_hours(current_task_step).await?;
    let _ = update_ipo_calendars(current_task_step).await?;
    let _ = update_stock_split_calendars(current_task_step).await?;
    let _ = update_stock_dividend_calendars(current_task_step).await;
    let _ = update_economic_calendars(current_task_step).await?;

    // Companies
    let _ = update_sp500_companies(current_task_step).await?;
    let _ = update_nasdaq_companies(current_task_step).await?;
    let _ = update_dow_jones_companies(current_task_step).await?;
    let _ = update_company_ttm_ratios(current_task_step).await?;

    // Financial
    let _ = update_income_statements(current_task_step).await?;
    let _ = update_balance_sheets(current_task_step).await?;
    let _ = update_cash_flow_statements(current_task_step).await?;
    let _ = update_financial_ratios(current_task_step).await?;

    // Growths
    let _ = update_financial_growths(current_task_step).await?;
    let _ = update_income_statement_growths(current_task_step).await?;
    let _ = update_balance_sheet_statement_growths(current_task_step).await?;
    let _ = update_cash_flow_statement_growths(current_task_step).await?;

    // Symbol
    let _ = update_company_profiles(current_task_step).await?;
    let _ = update_symbol_changes(current_task_step).await?;
    let _ = update_symbol_ownerships(current_task_step).await?;
    let _ = update_symbol_yoys(current_task_step).await?;

    // ETF
    let _ = update_etf_holders(current_task_step).await?;
    let _ = update_etf_sector_weightings(current_task_step).await?;
    let _ = update_etf_country_weightings(current_task_step).await?;
    let _ = update_etf_info(current_task_step).await?;

    // Grades
    let _ = update_consensus_of_grades(current_task_step).await?;
    let _ = update_symbol_up_down_grades(current_task_step).await?;

    // ESG
    let _ = update_esg_scores(current_task_step).await?;
    let _ = update_esg_risk_ratings(current_task_step).await?;

    // Metrics
    let _ = update_key_metrics(current_task_step).await?;
    let _ = update_key_metrics_ttm(current_task_step).await?;

    // Advances
    let _ = update_advanced_discounted_cash_flows(current_task_step).await?;
    let _ = update_advanced_levered_discounted_cash_flows(current_task_step).await?;

    // Portfolios
    let _ = update_portfolios(current_task_step).await?;

    // Historical
    let _ = update_historical_stock_dividends(current_task_step).await?;
    let _ = update_historical_daily_discounted_cash_flows(current_task_step).await?;
    let _ = update_historical_discounted_cash_flows(current_task_step).await?;
    let _ = update_historical_market_capitalization(current_task_step).await?;
    let _ = update_historical_prices(current_task_step).await?;

    // SEC
    let _ = update_sec_filings(current_task_step).await?;

    // Peer Group
    let _ = update_peer_group_market_capitalization(current_task_step).await?;

    Ok(())
}

pub async fn do_news_task() -> Result<(), AppError> {
    let _ = update_stock_news().await?;
    let _ = update_global_news().await?;

    Ok(())
}

pub async fn do_interview_task() -> Result<(), AppError> {
    let _ = update_earning_calendars().await?;
    let _ = update_earning_call_transcripts().await?;

    Ok(())
}

pub async fn do_saturday_task() -> Result<(), AppError> {
    let _ = update_symbol_ownership_percent().await?;

    Ok(())
}

pub async fn do_sunday_task() -> Result<(), AppError> {
    let _ = update_geographical_revenues().await?;
    let _ = update_sales_revenues().await?;

    Ok(())
}
