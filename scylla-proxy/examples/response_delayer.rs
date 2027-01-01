#![allow(missing_docs)]

use std::{io::Read as _, net::SocketAddr, str::FromStr, time::Duration};

use scylla_proxy::{
    Condition, Node, Proxy, Reaction, ResponseReaction, ResponseRule, ShardAwareness,
};

#[cpp_contracts_macros::contract(ensures(true))]
fn pause() -> std::io::Result<()> {
    println!("Press Enter to stop proxy...");
    std::io::stdin().read_exact(&mut [0])?;
    Ok(())
}

#[cpp_contracts_macros::contract(ensures(true))]
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tokio::runtime::Runtime::new()?.block_on(run())
}

#[cpp_contracts_macros::contract(ensures(true))]
async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let node1_real_addr = SocketAddr::from_str("127.0.0.1:9042")?;
    let node1_proxy_addr = SocketAddr::from_str("127.0.0.2:9042")?;
    let proxy = Proxy::new([Node::new(
        node1_real_addr,
        node1_proxy_addr,
        ShardAwareness::QueryNode,
        None,
        Some(vec![ResponseRule(
            Condition::ConnectionSeqNo(1),
            ResponseReaction::delay(Duration::from_millis(100)),
        )]),
    )]);
    let running_proxy = proxy.run().await?;
    let stopped = pause();
    running_proxy.finish().await?;
    stopped?;
    Ok(())
}
