//! ferroledger-server: the Axum HTTP API built on top of
//! `ferroledger-core`. Exposed as a library (in addition to the `main.rs`
//! binary) so integration tests can build the router in-process with
//! `tower::ServiceExt::oneshot` instead of spawning a real TCP listener.

pub mod config;
pub mod error;
pub mod routes;
pub mod state;

pub use config::Config;
pub use routes::build_router;
pub use state::AppState;
