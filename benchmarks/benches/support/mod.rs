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
