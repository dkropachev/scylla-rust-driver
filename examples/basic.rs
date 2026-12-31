//! Shows the basics: creating a schema, running unprepared and prepared
//! statements, and reading rows as tuples, structs or untyped rows.

use anyhow::Result;
use futures::StreamExt as _;
use futures::TryStreamExt as _;
use scylla::DeserializeRow;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::value::Row;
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
            "CREATE TABLE IF NOT EXISTS examples_ks.basic (a int, b int, c text, primary key (a, b))",
            &[],
        )
        .await?;

    session
        .query_unpaged(
            "INSERT INTO examples_ks.basic (a, b, c) VALUES (?, ?, ?)",
            (3, 4, "def"),
        )
        .await?;

    session
        .query_unpaged(
            "INSERT INTO examples_ks.basic (a, b, c) VALUES (1, 2, 'abc')",
            &[],
        )
        .await?;

    let prepared = session
        .prepare("INSERT INTO examples_ks.basic (a, b, c) VALUES (?, 7, ?)")
        .await?;
    session
        .execute_unpaged(&prepared, (42_i32, "I'm prepared!"))
        .await?;
    session
        .execute_unpaged(&prepared, (43_i32, "I'm prepared 2!"))
        .await?;
    session
        .execute_unpaged(&prepared, (44_i32, "I'm prepared 3!"))
        .await?;

    // Rows can be parsed as tuples
    let mut iter = session
        .query_iter("SELECT a, b, c FROM examples_ks.basic", &[])
        .await?
        .rows_stream::<(i32, i32, String)>()?;
    while let Some((a, b, c)) = iter.try_next().await? {
        println!("a, b, c: {a}, {b}, {c}");
    }

    // Or as custom structs that derive DeserializeRow
    #[expect(unused)]
    #[cpp_contracts_macros::contract_derives(ensures(true))]
    #[derive(Debug, DeserializeRow)]
    struct RowData {
        a: i32,
        b: Option<i32>,
        c: String,
    }

    let mut iter = session
        .query_iter("SELECT a, b, c FROM examples_ks.basic", &[])
        .await?
        .rows_stream::<RowData>()?;
    while let Some(row_data) = iter.try_next().await? {
        println!("row_data: {row_data:?}");
    }

    // Or simply as untyped rows
    let mut iter = session
        .query_iter("SELECT a, b, c FROM examples_ks.basic", &[])
        .await?
        .rows_stream::<Row>()?;
    while let Some(row) = iter.next().await.transpose()? {
        let [Some(a), Some(b), Some(c)] = row.columns.as_slice() else {
            anyhow::bail!("Expected three non-null columns");
        };
        let a = a
            .as_int()
            .ok_or_else(|| anyhow::anyhow!("Expected an integer in a"))?;
        let b = b
            .as_int()
            .ok_or_else(|| anyhow::anyhow!("Expected an integer in b"))?;
        let c = c
            .as_text()
            .ok_or_else(|| anyhow::anyhow!("Expected text in c"))?;
        println!("a, b, c: {a}, {b}, {c}");
    }

    println!("Ok.");

    Ok(())
}
