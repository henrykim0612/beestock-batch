use std::fmt::Debug;

use log::info;

pub struct DebugLogger {
    pub title: String,
}

impl DebugLogger {
    pub fn new(title: &str) -> Self {
        Self {
            title: String::from(title),
        }
    }

    pub fn start(&self) {
        info!(">>>>> {}", self.title);
    }

    pub fn start_parent(&self) {
        info!("##### {}", self.title);
    }

    pub fn start_task(&self, msg: &str) {
        info!("# {}", msg);
    }

    pub fn end(&self) {
        info!("<<<<< {}\n", self.title);
    }

    pub fn end_with_saved_rows(&self, rows: u64) {
        self.saved_rows(rows);
        self.end();
    }

    pub fn end_parent(&self) {
        info!("##### {}\n", self.title);
    }

    pub fn total_saved_rows(&self, rows: u64) {
        info!("Total: {} rows saved", rows);
    }

    pub fn saved_rows(&self, rows: u64) {
        info!("{} rows saved", rows);
    }

    pub fn deleted_rows(&self, rows: u64) {
        info!("{} rows deleted", rows);
    }

    pub fn append(&self, message: String) {
        info!("{}", message);
    }

    pub fn append_var<T>(&self, var: &T)
    where
        T: Debug,
    {
        info!("{:#?}", var);
    }

    pub fn no_api_data(&self) {
        info!("API 조회결과 없음");
    }
}
