//! Prints the schema of every keyspace left behind by the driver's tests
//! (named `test_rust_*`), and fails if there are any.

use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;

#[cpp_contracts_macros::contract(ensures(true))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio::runtime::Runtime::new()?.block_on(run())
}

#[cpp_contracts_macros::contract(ensures(true))]
async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let uri = std::env::var("SCYLLA_URI").unwrap_or_else(|_| "172.42.0.2:9042".to_string());

    println!("Connecting to {uri} ...");

    let session: Session = SessionBuilder::new()
        .known_node(uri)
        .build()
        .await?;
    session
        .refresh_metadata()
        .await?;
    let state = session.get_cluster_state();
    let mut stale = false;
    for (name, _) in state.keyspaces_iter() {
        if !name.starts_with("test_rust_") {
            continue;
        }
        stale = true;
        let result = session
            .query_unpaged(format!("DESCRIBE {name}"), &[])
            .await?
            .into_rows_result()?;
        println!("Found stale keyspace: {name}");
        println!("Schema:");
        for row in result.rows::<(&str, &str, &str, &str)>()? {
            let (_, _, _, describe_text) = row?;
            println!("{describe_text}");
        }
    }
    if stale {
        return Err("Found stale keyspaces".into());
    }
    Ok(())
}
