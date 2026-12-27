// Exercise both builder providers and serialize the Unix epoch as a CQL date.
fn check_features() {
    use openssl::ssl::{SslConnector, SslMethod};
    use scylla::client::session::OpenSsl010Config;
    use scylla::client::session_builder::SessionBuilder;
    use scylla::frame::response::result::{ColumnType, NativeType};
    use scylla::serialize::{value::SerializeValue, writers::CellWriter};
    use std::sync::Arc;

    let builder = SslConnector::builder(SslMethod::tls()).unwrap();
    drop(SessionBuilder::new().tls_context(Some(OpenSsl010Config::new(builder))));
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(rustls::RootCertStore::empty())
    .with_no_client_auth();
    drop(SessionBuilder::new().tls_context(Some(Arc::new(config))));
    let mut data = Vec::new();
    let date = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    date.serialize(
        &ColumnType::Native(NativeType::Date),
        CellWriter::new(&mut data),
    )
    .unwrap();
    assert_eq!(data, [0, 0, 0, 4, 128, 0, 0, 0]);
    println!("openssl rustls date");
}
