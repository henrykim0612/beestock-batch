use crate::database::DBConnector;
use crate::entity::portfolios_entity::get_portfolios_owned_by_cik;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::portfolio::form13_cik::update_form13_ciks;
use crate::portfolio::portfolio_benchmark::update_portfolio_benchmarks;
use crate::portfolio::portfolio_form13_reports::update_portfolio_form13_reports;
use crate::portfolio::portfolio_holdings_composition::update_portfolio_holdings_compositions;
use crate::portfolio::portfolio_holdings_composition_price::update_portfolio_holdings_composition_prices;
use crate::portfolio::portfolio_holdings_summary::{
    update_latest_portfolio_holdings_summary, update_portfolio_holdings_summaries,
};
use crate::portfolio::portfolio_industry_summary::update_portfolio_industry_summaries;

pub mod form13_cik;
pub mod portfolio_benchmark;
pub mod portfolio_form13_reports;
pub mod portfolio_holdings_composition;
pub mod portfolio_holdings_composition_price;
pub mod portfolio_holdings_summary;
pub mod portfolio_industry_summary;

const TASK_STEP: u8 = 34;

pub async fn update_portfolios(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Portfolios");
    logger.start_parent();

    if *current_task_step < TASK_STEP {
        // Form13 CIK
        let _ = update_form13_ciks().await?;

        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // cik 값이 존재하는 해외 포트폴리오 조회
        let portfolios = get_portfolios_owned_by_cik(&tx, None, None).await?;

        // Portfolio Holdings Summary (분기)
        let portfolio_holdings_summary_pieces =
            update_portfolio_holdings_summaries(&tx, &portfolios).await?;

        // 최근분기 상태값 수정
        let _ = update_latest_portfolio_holdings_summary(&tx).await?;

        // Transaction Commit
        if let Err(e) = tx.commit().await {
            return Err(AppError::TransactionCommit(e.into()));
        }

        // Portfolio Holdings Compositions
        let _ = update_portfolio_holdings_compositions(&portfolio_holdings_summary_pieces).await?;

        // Portfolio Industry Summaries
        let _ = update_portfolio_industry_summaries(&portfolio_holdings_summary_pieces).await?;

        // Portfolio Form13 Final Linkd
        let _ = update_portfolio_form13_reports(&portfolio_holdings_summary_pieces).await?;

        // 평단가, 매수매도금액, 평균매수가 계산
        let _ = update_portfolio_holdings_composition_prices().await?;

        // 포트폴리오 벤치마크 시간가중수익률 계산
        let _ = update_portfolio_benchmarks().await?;

        *current_task_step += 1;
    }

    logger.end_parent();
    Ok(())
}

#[derive(Debug)]
pub struct PortfolioHoldingsSummaryPiece {
    portfolio_holdings_summary_id: String,
    portfolio_id: String,
    cik: String,
    base_date: String,
    portfolio_size: i32,
    securities_removed: i32,
}
