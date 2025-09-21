use chrono::{DateTime, Datelike, Local};

pub fn get_financial_statement_init_year(year: Option<i16>) -> i16 {
    match year {
        Some(y) => y,
        None => 1989,
    }
}

pub fn get_years_from_init_year_to_now(init_year: i16) -> Vec<i16> {
    let local: DateTime<Local> = Local::now();
    let current_year = local.year() as i16;
    let mut years = vec![];
    let mut i = 0;
    while init_year + i <= current_year {
        years.push(init_year + i);
        i += 1;
    }
    years
}

pub fn convert_period_to_quarter(period: &str) -> String {
    if period.contains("FY") {
        "5".to_string()
    } else {
        period.replace("Q", "")
    }
}

pub fn convert_date_to_quarter(date: &str) -> Option<String> {
    let split = date.split("-").collect::<Vec<_>>();
    if split.len() < 3 {
        return None;
    }

    match format!("{}", split[1]).as_str() {
        "01" | "02" | "03" => Some(format!("{}-1", split[0])),
        "04" | "05" | "06" => Some(format!("{}-2", split[0])),
        "07" | "08" | "09" => Some(format!("{}-3", split[0])),
        "10" | "11" | "12" => Some(format!("{}-4", split[0])),
        _ => None,
    }
}

pub fn get_quarter_histories_from_years(years_ago: u8) -> Vec<String> {
    let mut results = vec![];

    let local: DateTime<Local> = Local::now();
    let mut year = local.year();
    let yyyy_mm_dd = local.format("%Y-%m-%d").to_string();

    let current_quarter = convert_date_to_quarter(&yyyy_mm_dd).unwrap();

    let split = current_quarter.split("-").collect::<Vec<_>>();
    let mut q: u8 = format!("{}", split[1]).parse().unwrap();

    results.push(convert_quarter_to_form13_date(current_quarter).unwrap());

    for _ in 0..(years_ago * 4) - 1 {
        if q - 1 == 0 {
            q = 4;
            year = year - 1;
        } else {
            q -= 1;
        }
        let quarter = format!("{}-{}", year, q);
        if let Some(v) = convert_quarter_to_form13_date(quarter) {
            results.push(v);
        }
    }

    results
}

pub fn convert_quarter_to_form13_date(quarter: String) -> Option<String> {
    let split = quarter.split("-").collect::<Vec<_>>();
    match split[1] {
        "1" => Some(format!("{}-03-31", split[0])),
        "2" => Some(format!("{}-06-30", split[0])),
        "3" => Some(format!("{}-09-30", split[0])),
        "4" => Some(format!("{}-12-31", split[0])),
        _ => None,
    }
}

pub fn make_fmp_urls_from_years(
    capacity: usize,
    api_key: &str,
    fmp_url: &str,
    years: Vec<i16>,
) -> Vec<String> {
    let mut api_urls = Vec::with_capacity(capacity);

    years.into_iter().for_each(|year| {
        api_urls.push(format!(
            "{}?apikey={}&year={}&period=annual",
            fmp_url, api_key, year
        ));
        api_urls.push(format!(
            "{}?apikey={}&year={}&period=quarter",
            fmp_url, api_key, year
        ));
    });

    api_urls
}
