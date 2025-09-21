// '12.34%' -> 12.34
pub fn convert_to_f64(weight_percentage: Option<&str>) -> Option<f64> {
    match weight_percentage {
        Some(v) => {
            let split = v.split("%").collect::<Vec<_>>();
            match split[0].parse() {
                Ok(v) => Some(v),
                Err(_) => None,
            }
        }
        None => None,
    }
}

pub fn get_nation(symbol: &str) -> String {
    let split = symbol.split(".").collect::<Vec<_>>();
    if split.len() > 1 {
        split[1].to_string()
    } else {
        "AM".to_string()
    }
}

pub fn to_sql_string_from_option_i16(value: Option<i16>) -> String {
    if let Some(v) = value {
        format!("{}::smallint", v)
    } else {
        "null::smallint".to_string()
    }
}

pub fn to_sql_string_from_i16(value: i16) -> String {
    format!("{}::smallint", value)
}

pub fn to_sql_string_from_option_i32(value: Option<i32>) -> String {
    if let Some(v) = value {
        format!("{}::integer", v)
    } else {
        "null::integer".to_string()
    }
}

pub fn to_sql_string_from_i32(value: i32) -> String {
    format!("{}::integer", value)
}

pub fn to_sql_string_from_option_i64(value: Option<i64>) -> String {
    if let Some(v) = value {
        format!("{}::bigint", v)
    } else {
        "null::bigint".to_string()
    }
}

pub fn to_sql_string_from_i64(value: i64) -> String {
    format!("{}::bigint", value)
}

pub fn to_sql_string_from_option_f32(value: Option<f32>) -> String {
    if let Some(v) = value {
        format!("{}::precision", v)
    } else {
        "null::precision".to_string()
    }
}

pub fn to_sql_string_from_f32(value: f32) -> String {
    format!("{}::precision", value)
}

pub fn to_sql_string_from_option_f64(value: Option<f64>) -> String {
    if let Some(v) = value {
        format!("{}::double precision", v)
    } else {
        "null::double precision".to_string()
    }
}

pub fn to_sql_string_from_f64(value: f64) -> String {
    format!("{}::double precision", value)
}

pub fn to_sql_string_from_option_string(value: Option<String>) -> String {
    if let Some(v) = value {
        format!("'{}'", v)
    } else {
        "null".to_string()
    }
}

pub fn to_sql_string(value: String) -> String {
    format!("'{}'", value)
}

pub fn date_to_timeline(date: String) -> i32 {
    if let Ok(v) = date.replace("-", "").parse::<i32>() {
        v
    } else {
        0
    }
}
