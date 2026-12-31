#![allow(missing_docs)]

use std::{net::SocketAddr, str::FromStr};

use scylla_proxy::{Node, Proxy, ShardAwareness};

#[cpp_contracts_macros::contract(ensures(true))]
fn init_logger() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .without_time()
        .try_init()
}

#[cpp_contracts_macros::contract(ensures(true))]
async fn pause() -> std::io::Result<()> {
    println!("Press Ctrl-C to stop the proxy...");
    tokio::signal::ctrl_c().await
}

#[cpp_contracts_macros::contract(ensures(true))]
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tokio::runtime::Runtime::new()?.block_on(run())
}

#[cpp_contracts_macros::contract(ensures(true))]
async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logger()?;

    let node1_real_addr = SocketAddr::from_str("127.0.0.1:9042")?;
    let node1_proxy_addr = SocketAddr::from_str("127.0.0.2:9042")?;
    let proxy = Proxy::builder()
        .with_node(
            Node::builder()
                .real_address(node1_real_addr)
                .proxy_address(node1_proxy_addr)
                .shard_awareness(ShardAwareness::Unaware)
                .build()?,
        )
        .build();
    let running_proxy = proxy.run().await?;

    let stopped = pause().await;
    running_proxy.finish().await?;
    stopped?;
    Ok(())
}
