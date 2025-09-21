use chrono;

use crate::error::AppError;

pub fn init() -> Result<(), AppError> {
    let path = fern::log_file("log/output.log");
    match path {
        Ok(path) => {
            let logger = fern::Dispatch::new()
                .format(|out, message, record| {
                    out.finish(format_args!(
                        "{}[{}] {}",
                        chrono::Local::now().format("[%Y-%m-%d][%H:%M:%S]"),
                        // record.target(),
                        record.level(),
                        message
                    ))
                })
                .level(log::LevelFilter::Info)
                .chain(std::io::stdout())
                .chain(path)
                .apply();
            match logger {
                Ok(()) => Ok(()),
                Err(e) => {
                    return Err(AppError::SettingLoggerError(e.into()));
                }
            }
        }
        Err(e) => {
            return Err(AppError::IoError(e.into()));
        }
    }
}
