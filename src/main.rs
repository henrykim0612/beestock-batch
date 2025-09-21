#![allow(dead_code)]

use std::time::Duration;

use anyhow::Result;
use clokwerk::Interval::{Saturday, Sunday};
use clokwerk::{AsyncScheduler, Job, TimeUnits};
use deadpool_postgres::Pool;
use dotenv::dotenv;
use lazy_static::lazy_static;

use crate::database::create_connection_pool;
use crate::logger::init as logger_init;
use crate::mail::send_error_email_v2;
use crate::task::do_main_task;

mod database;
mod entity;
mod error;
mod fmp;
mod helper;
mod http;
mod logger;
mod mail;
mod news;
mod peergroup;
mod portfolio;
mod task;

lazy_static! {
    static ref POOL: Pool = create_connection_pool().unwrap();
    static ref API_BUFFER_SIZE: usize = 40;
    static ref UPDATE_CHUNK_SIZE: usize = 30000;
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();
    let _ = logger_init()?;

    let mut scheduler = AsyncScheduler::new();

    // 매일 수행
    scheduler.every(1.day()).at("16:38:00").run(|| async {
        let mut current_task_step: u8 = 0;
        loop {
            if let Err(e) = do_main_task(&mut current_task_step).await {
                if let Err(err) = send_error_email_v2(&e).await {
                    println!("{}", err);
                }
            } else {
                break;
            }
            tokio::time::sleep(Duration::from_secs(120)).await;
        }
    });

    // News
    scheduler
        .every(1.day())
        .at("08:00:00")
        .and_every(1.day())
        .at("12:00:00")
        .and_every(1.day())
        .at("18:00:00")
        .run(|| async {
            // if let Err(e) = do_news_task().await {
            //     send_error_email(&e, None);
            // }
        });

    // Interview
    scheduler
        .every(1.day())
        .at("19:00:00")
        .repeating_every(1.hour())
        .times(5)
        .run(|| async {
            // if let Err(e) = do_interview_task().await {
            //     send_error_email(&e, None);
            // }
        });

    // 매주 토요일
    scheduler.every(Saturday).at("06:00:00").run(|| async {
        // if let Err(e) = do_saturday_task().await {
        //     send_error_email(&e, None);
        // }
    });

    // 매주 일요일
    scheduler.every(Sunday).at("06:00:00").run(|| async {
        // if let Err(e) = do_sunday_task().await {
        //     send_error_email(&e, None);
        // }
    });

    loop {
        scheduler.run_pending().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
