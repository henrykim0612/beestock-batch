pub fn get_news_language_sql() -> String {
    let sql = "\
SELECT b.key         AS topic_key, 
       a.id          AS id, 
       a.url_params  AS url_params,
       b.topic       AS topic_name
FROM news_languages a 
INNER JOIN news_topic_keys b ON a.id = b.news_language_id AND a.id = $1
ORDER BY 2 
";
    sql.to_string()
}
