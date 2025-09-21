use rust_decimal::prelude::{FromPrimitive, ToPrimitive, Zero};
use rust_decimal::Decimal;

use crate::database::DBConnector;
use crate::entity::portfolio_holdings_compositions_entity::{
    bulk_update_prices, get_calculating_composition_rows, PriceModificationPartial,
};
use crate::error::AppError;
use crate::helper::logger::DebugLogger;

// 평단가, 매수매도금액, 평균매수가 계산
pub async fn update_portfolio_holdings_composition_prices() -> Result<(), AppError> {
    let logger =
        DebugLogger::new("Portfolio Holdings Compositions: 평단가, 매수매도금액, 평균매수가 계산");
    logger.start();

    let mut db_connector = DBConnector::build().await?;

    // Transaction
    let tx = db_connector.transaction().await?;

    let rows = get_calculating_composition_rows(&tx).await?;

    // 0번째 값을 기본으로 넣어 줌
    let mut prev_pf_id: String = rows[0].get("pf_id");
    let mut prev_quarter: String = rows[0].get("quarter");
    // 이전 계산값 기억 변수
    let mut prev_quarter_symbol_histories: Vec<PrevQuarterSymbolHistory> =
        Vec::with_capacity(rows.len());

    let mut update_entities = Vec::with_capacity(rows.len());
    let mut rows_iter = rows.into_iter();
    while let Some(row) = rows_iter.next() {
        let current_pf_id: String = row.get("pf_id");
        let current_quarter: String = row.get("quarter");
        let current_phc_id: String = row.get("phc_id");
        let current_symbol: String = row.get("symbol");
        let current_shares: f64 = row.get("shares");
        let current_market_value: f64 = row.get("market_value");
        let current_is_sold_out: bool = row.get("is_sold_out");

        if prev_pf_id.ne(&current_pf_id) {
            // 포트폴리오가 바뀜
            prev_pf_id = current_pf_id.clone();
            // 누적 히스토리 변수 초기화
            prev_quarter_symbol_histories.clear();
        } else {
            // 다음 행(같은 포토폴리오)의 분기가 바뀐 경우
            if prev_quarter.ne(&current_quarter) {
                // 이전 값 덮어쓰기
                prev_quarter = current_quarter.clone();
                // 이전 분기에서 전량 매도된 종목은 제외
                prev_quarter_symbol_histories =
                    sold_out_history_filter(prev_quarter_symbol_histories);
            }

            // 이전 분기에 존재하는 현재 종목코드 정보
            let prev_symbol_history =
                find_prev_history(&mut prev_quarter_symbol_histories, &current_symbol);

            let shares_change = calculate_shares_change(&prev_symbol_history, current_shares);

            // 현재 분기의 평단가 = 이전분기 값까지 누적하여 계산(이전 분기에 없으면 현재 값으로만 계산)
            let avg_unit_price: f64 = calculate_avg_unit_price(
                &prev_symbol_history,
                current_market_value,
                current_shares,
            );

            // 매수 또는 매도금액 = +는 매수금액 -는 매도금액
            let ps_amount = calculate_ps_amount(shares_change, avg_unit_price);

            // 평균 매수가 계산용 변수
            let calc_ps_amount = if ps_amount > 0_f64 { ps_amount } else { 0_f64 };
            let calc_shares_change = if shares_change > 0_f64 {
                shares_change
            } else {
                0_f64
            };

            // 평균 매수가는 누적된 이전 분기들의 합을 참조하여 계산해야 함.
            let avg_purchase =
                calculate_avg_purchase(&prev_symbol_history, calc_ps_amount, calc_shares_change);

            // 히스토리 변수 누적하여 갱신
            if let Some(history) = prev_symbol_history {
                modify_prev_symbol_history(
                    history,
                    current_shares,
                    current_market_value,
                    avg_purchase,
                    current_is_sold_out,
                    calc_shares_change,
                    calc_ps_amount,
                );
            } else {
                // 없으면 새로 추가
                prev_quarter_symbol_histories.push(PrevQuarterSymbolHistory {
                    symbol: current_symbol.clone(),
                    shares: current_shares,
                    market_value: current_market_value,
                    ps_amount,
                    shares_change,
                    avg_purchase,
                    is_sold_out: current_is_sold_out,
                })
            }

            // Push
            update_entities.push(PriceModificationPartial {
                id: current_phc_id,
                shares_change,
                avg_unit_price,
                avg_purchase,
                ps_amount,
            });
        }
    }

    let results = bulk_update_prices(&tx, update_entities).await?;
    logger.end_with_saved_rows(results);

    // Transaction Commit
    if let Err(e) = tx.commit().await {
        return Err(AppError::TransactionCommit(e.into()));
    }

    Ok(())
}

struct PrevQuarterSymbolHistory {
    symbol: String,
    shares: f64,
    market_value: f64,
    shares_change: f64,
    ps_amount: f64,
    avg_purchase: f64,
    is_sold_out: bool,
}

// 매도된 종목 제외
fn sold_out_history_filter(
    histories: Vec<PrevQuarterSymbolHistory>,
) -> Vec<PrevQuarterSymbolHistory> {
    histories
        .into_iter()
        .filter(|hist| !hist.is_sold_out)
        .collect()
}

// 현재 행과 일치하는 이력 찾기
fn find_prev_history<'a>(
    histories: &'a mut [PrevQuarterSymbolHistory],
    current_symbol: &str,
) -> Option<&'a mut PrevQuarterSymbolHistory> {
    histories
        .iter_mut()
        .find(|hist| hist.symbol.eq(current_symbol))
}

fn calculate_shares_change(
    prev_symbol_history: &Option<&mut PrevQuarterSymbolHistory>,
    shares: f64,
) -> f64 {
    if let Some(hist) = prev_symbol_history {
        let shares = Decimal::from_f64(shares).unwrap();
        let prev_shares = Decimal::from_f64(hist.shares).unwrap();
        (shares - prev_shares).to_f64().unwrap()
    } else {
        shares
    }
}

fn calculate_avg_unit_price(
    prev_symbol_history: &Option<&mut PrevQuarterSymbolHistory>,
    market_value: f64,
    shares: f64,
) -> f64 {
    if let Some(hist) = prev_symbol_history {
        let market_value = Decimal::from_f64(market_value).unwrap();
        let prev_market_value = Decimal::from_f64(hist.market_value).unwrap();
        let shares = Decimal::from_f64(shares).unwrap();
        let prev_shares = Decimal::from_f64(hist.shares).unwrap();
        if (shares + prev_shares).is_zero() {
            0_f64
        } else {
            ((market_value + prev_market_value) / (shares + prev_shares))
                .to_f64()
                .unwrap()
        }
    } else {
        let market_value = Decimal::from_f64(market_value).unwrap();
        let shares = Decimal::from_f64(shares).unwrap();
        if shares.is_zero() {
            0_f64
        } else {
            (market_value / shares).to_f64().unwrap()
        }
    }
}

fn calculate_ps_amount(shares_change: f64, avg_unit_price: f64) -> f64 {
    let shares_change = Decimal::from_f64(shares_change).unwrap();
    let avg_unit_price = Decimal::from_f64(avg_unit_price).unwrap();
    (shares_change * avg_unit_price).to_f64().unwrap()
}

fn calculate_avg_purchase(
    prev_symbol_history: &Option<&mut PrevQuarterSymbolHistory>,
    calc_ps_amount: f64,
    calc_shares_change: f64,
) -> f64 {
    if calc_ps_amount.is_zero() {
        if let Some(hist) = prev_symbol_history {
            hist.avg_purchase
        } else {
            0_f64
        }
    } else {
        if let Some(hist) = prev_symbol_history {
            let prev_ps_amount = Decimal::from_f64(hist.ps_amount).unwrap();
            let calc_ps_amount = Decimal::from_f64(calc_ps_amount).unwrap();
            let prev_shares_change = Decimal::from_f64(hist.shares_change).unwrap();
            let calc_shares_change = Decimal::from_f64(calc_shares_change).unwrap();
            if (prev_shares_change + calc_shares_change).is_zero() {
                0_f64
            } else {
                ((prev_ps_amount + calc_ps_amount) / (prev_shares_change + calc_shares_change))
                    .to_f64()
                    .unwrap()
            }
        } else {
            let calc_ps_amount = Decimal::from_f64(calc_ps_amount).unwrap();
            let calc_shares_change = Decimal::from_f64(calc_shares_change).unwrap();
            if calc_shares_change.is_zero() {
                0_f64
            } else {
                (calc_ps_amount / calc_shares_change).to_f64().unwrap()
            }
        }
    }
}

fn modify_prev_symbol_history(
    history: &mut PrevQuarterSymbolHistory,
    shares: f64,
    market_value: f64,
    avg_purchase: f64,
    is_sold_out: bool,
    calc_shares_change: f64,
    calc_ps_amount: f64,
) {
    history.shares = shares;
    history.market_value = market_value;
    history.avg_purchase = avg_purchase;
    history.is_sold_out = is_sold_out;
    if 0_f64 > calc_ps_amount {
        history.shares_change = 0_f64;
        history.ps_amount = 0_f64;
    } else {
        history.shares_change += calc_shares_change;
        history.ps_amount += calc_ps_amount;
    }
}
