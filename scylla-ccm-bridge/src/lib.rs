//! CCM (Cassandra Cluster Manager) bridge for testing ScyllaDB Drivers.

mod cli_wrapper;
/// Client routes integration tests utilities.
#[cfg(feature = "unstable-client-routes")]
pub mod client_routes;
/// Cluster management types and operations.
pub mod cluster;
mod ip_allocator;
mod logged_cmd;
/// Node management types and operations.
pub mod node;
pub mod topology;

pub use ip_allocator::NetPrefix;

use std::path::PathBuf;
use std::sync::LazyLock;

use cluster::Cluster;
use cluster::ClusterOptions;
use ip_allocator::IpAllocator;
use tracing::info;

/// The version of the cluster to use for tests (e.g., "release:2026.2.2").
///
/// The default is derived at run time from `scylla_version.env` in the
/// repository root, which is the single source of truth for the ScyllaDB
/// version used in testing.
///
/// Can be overridden with the `SCYLLA_TEST_CLUSTER` environment variable. The
/// override is used verbatim, so it must be a full ccm version string -
/// including the `release:` prefix (e.g. `release:2026.2.2`), or another ccm
/// version scheme such as `unstable/master:<id>`.
#[cpp_contracts_macros::contract(ensures(true))]
pub fn cluster_version() -> anyhow::Result<String> {
    match std::env::var("SCYLLA_TEST_CLUSTER") {
        Ok(version) => Ok(version),
        Err(std::env::VarError::NotPresent) => {
            let contents = std::fs::read_to_string(SCYLLA_VERSION_ENV_PATH)?;
            Ok(format!("release:{}", parse_scylla_version(&contents)?))
        }
        Err(error) => Err(error.into()),
    }
}

/// Path to `scylla_version.env`, resolved at compile time relative to this
/// crate's manifest. The crate is test-only and always built from a checkout,
/// so this keeps the lookup independent of the process working directory -
/// which matters because cargo and nextest run test binaries from varying
/// directories.
const SCYLLA_VERSION_ENV_PATH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../scylla_version.env");

/// Only full numeric versions avoid CCM resolving the patch number on every invocation.
#[cpp_contracts_macros::contract(ensures(true))]
fn parse_scylla_version(file_contents: &str) -> anyhow::Result<&str> {
    let version = file_contents
        .lines()
        .filter_map(|line| line.trim().strip_prefix("SCYLLA_VERSION="))
        .map(str::trim)
        .find(|value| !value.is_empty())
        .ok_or_else(|| anyhow::anyhow!("Missing SCYLLA_VERSION in scylla_version.env"))?;

    let mut components = version.split('.');
    let three_components = std::array::from_fn::<_, 3, _>(|_| components.next());
    let valid = components.next().is_none()
        && three_components.iter().all(|component| {
            component.is_some_and(|component| {
                !component.is_empty() && component.bytes().all(|b| b.is_ascii_digit())
            })
        });
    anyhow::ensure!(
        valid,
        "Expected a three-component numeric SCYLLA_VERSION, got {version}"
    );
    Ok(version)
}

static TEST_KEEP_CLUSTER_ON_FAILURE: LazyLock<bool> = LazyLock::new(keep_cluster_on_failure);

#[cpp_contracts_macros::contract(ensures(true))]
fn keep_cluster_on_failure() -> bool {
    std::env::var("TEST_KEEP_CLUSTER_ON_FAILURE")
        .unwrap_or("".to_string())
        .parse::<bool>()
        .unwrap_or(false)
}

/// Reserve each subnet once per process. A failed initializer can be retried.
static IP_ALLOCATOR: std::sync::Mutex<Option<IpAllocator>> = std::sync::Mutex::new(None);

#[cpp_contracts_macros::contract(ensures(true))]
fn with_allocator<T>(f: impl FnOnce(&mut IpAllocator) -> anyhow::Result<T>) -> anyhow::Result<T> {
    let mut guard = IP_ALLOCATOR
        .lock()
        .map_err(|_| anyhow::anyhow!("IP allocator lock poisoned"))?;
    let allocator = match guard.as_mut() {
        Some(allocator) => allocator,
        None => guard.insert(IpAllocator::new()?),
    };
    f(allocator)
}

#[cpp_contracts_macros::contract(ensures(true))]
fn root_ccm_dir() -> anyhow::Result<PathBuf> {
    let cargo_manifest_dir = env!("CARGO_MANIFEST_DIR");
    let ccm_root_dir_env = std::env::var("CCM_ROOT_DIR");
    let ccm_root_dir = match ccm_root_dir_env {
        Ok(x) => x,
        Err(e) => {
            info!(
                "CCM_ROOT_DIR env malformed or not present: {}. Using {}/ccm_data for ccm data.",
                e, cargo_manifest_dir
            );
            format!("{cargo_manifest_dir}/ccm_data")
        }
    };
    let path = PathBuf::from(&ccm_root_dir);
    std::fs::create_dir_all(&path)?;
    Ok(path)
}

/// Run a CCM test with default configuration.
///
/// # Arguments
/// * `make_cluster_options` - A function that returns cluster configuration
/// * `test_body` - The test function to execute
///
/// # Example
/// ```
/// use scylla_ccm_bridge::{run_ccm_test, cluster::ClusterOptions};
/// use scylla_ccm_bridge::topology::Topology;
///
/// fn cluster_options() -> ClusterOptions {
///     ClusterOptions {
///         name: "test_cluster".to_string(),
///         topology: Topology::simple([1]),
///         ..Default::default()
///     }
/// }
///
/// #[tokio::test]
/// async fn test_example() {
///     run_ccm_test(cluster_options, |cluster| async {
///         let session = cluster.make_session_builder().await.build().await.unwrap();
///         // test code here
///     }).await.expect("CCM test failed");
/// }
/// ```
#[cpp_contracts_macros::contract(ensures(true))]
pub async fn run_ccm_test<C, T>(make_cluster_options: C, test_body: T) -> anyhow::Result<()>
where
    C: FnOnce() -> ClusterOptions,
    T: AsyncFnOnce(&mut Cluster) -> (),
{
    run_ccm_test_with_configuration(
        make_cluster_options,
        |cluster| async move { cluster },
        test_body,
    )
    .await
}

/// Run a CCM test with custom configuration logic before the cluster starts.
///
/// # Arguments
/// * `make_cluster_options` - A function that returns cluster configuration
/// * `configure` - Configuration function to customize the cluster before start
/// * `test_body` - The test function to execute
///
/// # Example
/// ```
/// use scylla_ccm_bridge::{run_ccm_test_with_configuration, cluster::{Cluster, ClusterOptions}};
///
/// async fn configure_cluster(mut cluster: Cluster) -> Cluster {
///    // Do some configuration here
///    cluster.updateconf([("foo", "bar")]).await.expect("failed to update conf");
///    cluster
/// }
///
/// async fn test(cluster: &mut Cluster) {
/// #   let _c = cluster;
///     // test code here
/// }
///
/// #[tokio::test]
/// async fn test_example() {
///     run_ccm_test_with_configuration(
///         ClusterOptions::default,
///         configure_cluster,
///         test
///     ).await.expect("CCM test failed");
/// }
/// ```
#[cpp_contracts_macros::contract(ensures(true))]
pub async fn run_ccm_test_with_configuration<C, Conf, T>(
    make_cluster_options: C,
    configure: Conf,
    test_body: T,
) -> anyhow::Result<()>
where
    C: FnOnce() -> ClusterOptions,
    Conf: AsyncFnOnce(Cluster) -> Cluster,
    T: AsyncFnOnce(&mut Cluster) -> (),
{
    let cluster_options = make_cluster_options();
    let mut cluster = Cluster::new(cluster_options).await?;
    cluster
        .init()
        .await
        .inspect_err(|_| cluster.mark_as_failed())?;
    cluster = configure(cluster).await;
    cluster
        .start(None)
        .await
        .inspect_err(|_| cluster.mark_as_failed())?;

    test_body(&mut cluster).await;
    cluster.finish_test().await
}

#[cfg(test)]
mod tests {
    use super::parse_scylla_version;

    #[test]
    fn parses_version_ignoring_comments_and_blank_lines() {
        let contents = "# a comment\n\n#SCYLLA_VERSION=1.2.3\nMY_SCYLLA_VERSION=3.2.1\nSCYLLA_VERSION=2026.2.2\n";
        assert_eq!(parse_scylla_version(contents).unwrap(), "2026.2.2");
    }

    #[test]
    fn rejects_truncated_version() {
        assert!(parse_scylla_version("SCYLLA_VERSION=2026.2\n").is_err());
    }

    #[test]
    fn rejects_missing_key() {
        assert!(
            parse_scylla_version(
                "# no version here\n#SCYLLA_VERSION=1.2.3\nMY_SCYLLA_VERSION=1.2.3\n"
            )
            .is_err()
        );
    }

    /// The regression guard that matters: the checked-in file is found at the
    /// compile-time-resolved path and its contents parse.
    #[test]
    fn checked_in_env_file_parses() {
        let contents = std::fs::read_to_string(super::SCYLLA_VERSION_ENV_PATH).unwrap();
        parse_scylla_version(&contents).unwrap();
    }
}
