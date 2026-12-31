//! Shows that the driver computes the same token for a partition key as the
//! server does, and how to find the replicas that own a token.

use anyhow::Result;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::cluster::NodeAddr;
use scylla::routing::Token;
use std::env;

#[cpp_contracts_macros::contract(ensures(true))]
fn main() -> anyhow::Result<()> {
    tokio::runtime::Runtime::new()?.block_on(run())
}

#[cpp_contracts_macros::contract(ensures(true))]
async fn run() -> Result<()> {
    let uri = env::var("SCYLLA_URI").unwrap_or_else(|_| "172.42.0.2:9042".to_string());

    println!("Connecting to {uri} ...");

    let session: Session = SessionBuilder::new().known_node(uri).build().await?;

    session.query_unpaged("CREATE KEYSPACE IF NOT EXISTS examples_ks WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}", &[]).await?;

    session
        .query_unpaged(
            "CREATE TABLE IF NOT EXISTS examples_ks.compare_tokens (pk bigint primary key)",
            &[],
        )
        .await?;

    let prepared = session
        .prepare("INSERT INTO examples_ks.compare_tokens (pk) VALUES (?)")
        .await?;

    for pk in (0..100_i64).chain(99840..99936_i64) {
        session
            .query_unpaged(
                "INSERT INTO examples_ks.compare_tokens (pk) VALUES (?)",
                (pk,),
            )
            .await?;

        let t = prepared
            .calculate_token(&(pk,))?
            .ok_or_else(|| anyhow::anyhow!("Missing partition token"))?
            .value();

        println!(
            "Token endpoints for query: {:?}",
            session
                .get_cluster_state()
                .try_get_token_endpoints("examples_ks", "compare_tokens", Token::new(t))?
                .iter()
                .map(|(node, _shard)| node.address)
                .collect::<Vec<NodeAddr>>()
        );

        let (qt,) = session
            .query_unpaged(
                "SELECT token(pk) FROM examples_ks.compare_tokens where pk = ?",
                (pk,),
            )
            .await?
            .into_rows_result()?
            .single_row::<(i64,)>()?;
        anyhow::ensure!(t == qt, "Driver token {t} differs from server token {qt}");
        println!("token for {pk}: {t}");
    }

    println!("Ok.");

    Ok(())
}
