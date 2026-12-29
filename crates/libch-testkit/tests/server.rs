//! What a stock server leaves behind. The test starts a process, and a child holds its parent's port locks until it
//! runs its program, so it stays out of `libch`'s unit tests, which count on theirs.

use libch::stock::{Server, ServerConfig, StockEnv};

#[tokio::test]
async fn a_server_that_cannot_start_leaves_no_directory() {
    let work_dir = std::env::temp_dir().join(format!("libch-no-server-{}", std::process::id()));
    let env = StockEnv { clickhouse: work_dir.join("absent"), work_dir: work_dir.clone() };
    let config = ServerConfig { name: "blank".into(), disks_xml: "<session_token>hunter2".into(), ..ServerConfig::default() };
    assert!(Server::start(&env, &config).await.is_err());
    assert_eq!(std::fs::read_dir(&work_dir).unwrap().count(), 0, "the config held the tenant's credentials");
    std::fs::remove_dir(&work_dir).unwrap();
}
