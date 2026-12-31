//! The benchmark runner discards return values. Fail the measured process
//! if setup or a request fails, so a partial loop cannot be recorded as a win.
use std::io::Write;

#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn require_success<T>(result: anyhow::Result<T>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => {
            let _ = writeln!(std::io::stderr(), "Benchmark failed: {error:#}");
            std::process::exit(1)
        }
    }
}

// The pinned gungraun 0.20.1 main! and library_benchmark_group! expand to
// unchecked argument parsing and indexing. Keep its generated benchmark
// wrappers, group metadata and wire format. These benches each have one
// group with no group-level setup or teardown.
use anyhow::{Context, Result, ensure};
use gungraun::__internal::{
    BenchmarkKind, InternalBenchRunMode, InternalLibFunctionKind, InternalLibraryBenchmarkConfig,
    InternalMacroLibBench, Runner, lib_bench::GroupsBuilder, perf,
};

pub(crate) type Entry = &'static (
    &'static str,
    fn() -> Option<InternalLibraryBenchmarkConfig>,
    &'static [InternalMacroLibBench],
);

#[cpp_contracts_macros::contract(ensures(true))]
fn arguments() -> impl Iterator<Item = Result<String>> {
    std::env::args_os().map(|arg| {
        arg.into_string()
            .map_err(|_| anyhow::anyhow!("Non-UTF8 benchmark argument"))
    })
}

#[cpp_contracts_macros::contract(ensures(true))]
#[inline(never)]
pub(crate) fn launch(
    group: &str,
    entries: &'static [Entry],
    config: InternalLibraryBenchmarkConfig,
    file: &'static str,
    module: &'static str,
) -> Result<()> {
    let mut args = arguments();
    let binary = args.next().context("Missing executable name")??;
    let runner = Runner::new(
        option_env!("GUNGRAUN_RUNNER").or(option_env!("CARGO_BIN_EXE_gungraun-runner")),
        &BenchmarkKind::LibraryBenchmark,
        env!("CARGO_MANIFEST_DIR"),
        env!("CARGO_PKG_NAME"),
        file,
        module,
        binary,
    );
    let mut groups = GroupsBuilder::new(Some(config), args.collect::<Result<_>>()?, false, false);
    groups.add_group(group.to_owned(), None, None, None, false, false, entries);
    let encoded = gungraun::bincode::serde::encode_to_vec(
        groups.build(),
        gungraun::bincode::config::legacy(),
    )?;
    runner.exec(encoded).map_err(|e| anyhow::anyhow!("{e}"))
}

// Match the runner's allocation attribution rules. Keep dispatch in main
// and only construct the global configuration in the launching process.
#[cpp_contracts_macros::contract(ensures(true))]
#[inline(always)]
pub(crate) fn run(entries: &[Entry]) -> Result<bool> {
    let mut args = std::hint::black_box(arguments()).skip(1);
    if args.next().transpose()?.as_deref() != Some("--gungraun-run") {
        return Ok(false);
    }
    let id = args.next().context("Missing benchmark mode")??;
    let mode = InternalBenchRunMode::from_id(&id).context("Unknown benchmark mode")?;
    let group = args
        .next()
        .context("Missing group index")??
        .parse::<usize>()?;
    ensure!(group == 0, "Invalid group index {group}");
    let function = args
        .next()
        .context("Missing function index")??
        .parse::<usize>()?;
    let case = args
        .next()
        .context("Missing case index")??
        .parse::<usize>()?;
    let iteration = args
        .next()
        .transpose()?
        .map(|s| s.parse::<usize>())
        .transpose()?;
    let entry = entries
        .get(function)
        .context("Unknown benchmark function")?;
    let bench = entry.2.get(case).context("Unknown benchmark case")?;
    if InternalBenchRunMode::is_perf(&id) {
        perf::init();
    }
    match bench.func {
        InternalLibFunctionKind::Iter(f) => {
            f(mode, iteration);
        }
        InternalLibFunctionKind::Default(f) => f(mode),
    }
    Ok(true)
}

macro_rules! benchmark_main {
    ($name:ident, [$($function:ident),+ $(,)?], $config:expr) => {
        #[cpp_contracts_macros::contract(ensures(true))]
        fn main() -> anyhow::Result<()> {
            const ENTRIES: &[support::Entry] = &[
                $(&(stringify!($function), $function::__get_config, $function::__BENCHES)),+
            ];
            if !support::run(ENTRIES)? {
                support::launch(stringify!($name), ENTRIES, ($config).into(), file!(), module_path!())?;
            }
            Ok(())
        }
    };
}
pub(crate) use benchmark_main;
