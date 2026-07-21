use metrics_exporter_prometheus::PrometheusHandle;
use sqlx::PgPool;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub max_occ_retries: u32,
    pub prometheus_handle: PrometheusHandle,
}

impl AppState {
    pub fn new(pool: PgPool, max_occ_retries: u32, prometheus_handle: PrometheusHandle) -> Self {
        Self {
            pool,
            max_occ_retries,
            prometheus_handle,
        }
    }
}
