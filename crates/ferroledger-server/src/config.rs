use ferroledger_core::occ::DEFAULT_MAX_RETRIES;

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub port: u16,
    pub max_occ_retries: u32,
}

impl Config {
    pub fn from_env() -> Self {
        let database_url = std::env::var("DATABASE_URL").unwrap_or_else(|_| {
            "postgres://ferroledger:ferroledger@127.0.0.1:5432/ferroledger".to_string()
        });
        let port = std::env::var("PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8080);
        let max_occ_retries = std::env::var("MAX_OCC_RETRIES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_MAX_RETRIES);
        Config {
            database_url,
            port,
            max_occ_retries,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_used_when_env_absent() {
        // SAFETY (test-only): removing env vars this test does not itself
        // set concurrently; other tests in this module don't touch these
        // keys.
        unsafe {
            std::env::remove_var("DATABASE_URL");
            std::env::remove_var("PORT");
            std::env::remove_var("MAX_OCC_RETRIES");
        }
        let cfg = Config::from_env();
        assert_eq!(cfg.port, 8080);
        assert_eq!(cfg.max_occ_retries, DEFAULT_MAX_RETRIES);
        assert!(cfg.database_url.contains("ferroledger"));
    }
}
