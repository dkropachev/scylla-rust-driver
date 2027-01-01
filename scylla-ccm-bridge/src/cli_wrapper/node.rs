use std::process::ExitStatus;
use std::sync::Arc;

use crate::logged_cmd::{LoggedCmd, RunOptions};

use super::{NodeStartOptions, NodeStopOptions};

pub(crate) struct NodeCcm {
    config_dir: String,
    cmd: Arc<LoggedCmd>,
    node_name: String,
}

impl NodeCcm {
    #[cpp_contracts_macros::contract(ensures(result.cmd == cmd && result.config_dir == config_dir && result.node_name == node_name))]
    pub(crate) fn new(config_dir: String, cmd: Arc<LoggedCmd>, node_name: String) -> Self {
        Self {
            config_dir,
            cmd,
            node_name,
        }
    }
}

///
/// ccm <node> start
///
pub(crate) struct NodeStart<'ccm> {
    ccm: &'ccm mut NodeCcm,
    wait_opts: Option<NodeStartOptions>,
    scylla_smp: Option<u16>,
    scylla_mem_megabytes: Option<u32>,
}

impl NodeCcm {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn node_start(&mut self) -> NodeStart<'_> {
        NodeStart {
            ccm: self,
            wait_opts: None,
            scylla_smp: None,
            scylla_mem_megabytes: None,
        }
    }
}

impl NodeStart<'_> {
    #[cpp_contracts_macros::contract(ensures(result == self && result.wait_opts == options))]
    pub(crate) fn wait_options(mut self, options: Option<NodeStartOptions>) -> Self {
        self.wait_opts = options;
        self
    }
    #[cpp_contracts_macros::contract(ensures(result == self))]
    pub(crate) fn scylla_smp(mut self, smp: u16) -> Self {
        self.scylla_smp = Some(smp);
        self
    }

    #[cpp_contracts_macros::contract(ensures(result == self))]
    pub(crate) fn scylla_mem_megabytes(mut self, mem_megabytes: u32) -> Self {
        self.scylla_mem_megabytes = Some(mem_megabytes);
        self
    }

    /// ccm takes ScyllaDB's `--smp` and `--memory` from `--jvm_arg`, but ignores them in
    /// `SCYLLA_EXT_OPTS`.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn scylla_args(&self) -> Vec<String> {
        let mut args = Vec::new();
        if let Some(smp) = self.scylla_smp {
            args.push(format!("--jvm_arg=--smp={smp}"));
        }
        if let Some(mem_megabytes) = self.scylla_mem_megabytes {
            args.push(format!("--jvm_arg=--memory={mem_megabytes}M"));
        }
        args
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) async fn run(self) -> Result<ExitStatus, anyhow::Error> {
        let scylla_args = self.scylla_args();
        let mut args = vec![
            self.ccm.node_name.as_str(),
            "start",
            "--config-dir",
            self.ccm.config_dir.as_str(),
        ];

        let NodeStartOptions {
            no_wait,
            wait_other_notice,
            wait_for_binary_proto,
        } = self.wait_opts.unwrap_or_default();
        if no_wait {
            args.push(NodeStartOptions::NO_WAIT);
        }
        if wait_other_notice {
            args.push(NodeStartOptions::WAIT_OTHER_NOTICE);
        }
        if wait_for_binary_proto {
            args.push(NodeStartOptions::WAIT_FOR_BINARY_PROTO);
        }
        args.extend(scylla_args.iter().map(String::as_str));

        self.ccm
            .cmd
            .run_command("ccm", &args, RunOptions::new())
            .await
    }
}

///
/// ccm <node> stop
///
pub(crate) struct NodeStop<'ccm> {
    ccm: &'ccm mut NodeCcm,
    wait_opts: Option<NodeStopOptions>,
}

impl NodeCcm {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn node_stop(&mut self) -> NodeStop<'_> {
        NodeStop {
            ccm: self,
            wait_opts: None,
        }
    }
}

impl NodeStop<'_> {
    #[cpp_contracts_macros::contract(ensures(result == self && result.wait_opts == options))]
    pub(crate) fn wait_options(mut self, options: Option<NodeStopOptions>) -> Self {
        self.wait_opts = options;
        self
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) async fn run(self) -> Result<ExitStatus, anyhow::Error> {
        let mut args = vec![
            self.ccm.node_name.as_str(),
            "stop",
            "--config-dir",
            self.ccm.config_dir.as_str(),
        ];

        let NodeStopOptions {
            no_wait,
            not_gently,
        } = self.wait_opts.unwrap_or_default();
        if no_wait {
            args.push(NodeStopOptions::NO_WAIT);
        }
        if not_gently {
            args.push(NodeStopOptions::NOT_GENTLY);
        }

        self.ccm
            .cmd
            .run_command("ccm", args, RunOptions::new())
            .await
    }
}

///
/// ccm <node> updateconf
///
pub(crate) struct NodeUpdateconf<'ccm> {
    ccm: &'ccm mut NodeCcm,
    args: Vec<String>,
}

impl NodeCcm {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn node_updateconf(&mut self) -> NodeUpdateconf<'_> {
        let cfg_dir = self.config_dir.as_str().to_string();
        let name = self.node_name.clone();
        NodeUpdateconf {
            ccm: self,
            args: vec![
                name,
                "updateconf".to_string(),
                "--config-dir".to_string(),
                cfg_dir,
            ],
        }
    }
}

impl NodeUpdateconf<'_> {
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    pub(crate) fn config<K, V>(mut self, key_values: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: AsRef<str>,
        V: AsRef<str>,
    {
        for (k, v) in key_values.into_iter() {
            self.args.push(format!("{}:{}", k.as_ref(), v.as_ref()));
        }
        self
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) async fn run(self) -> Result<ExitStatus, anyhow::Error> {
        self.ccm
            .cmd
            .run_command("ccm", &self.args, RunOptions::new())
            .await
    }
}

///
/// ccm <node> remove
///
pub(crate) struct NodeRemove<'ccm> {
    ccm: &'ccm mut NodeCcm,
}

impl NodeCcm {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn node_remove(&mut self) -> NodeRemove<'_> {
        NodeRemove { ccm: self }
    }
}

impl NodeRemove<'_> {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) async fn run(self) -> Result<ExitStatus, anyhow::Error> {
        let args = &[
            self.ccm.node_name.as_str(),
            "remove",
            "--config-dir",
            self.ccm.config_dir.as_str(),
        ];

        self.ccm
            .cmd
            .run_command("ccm", args, RunOptions::new())
            .await
    }
}

///
/// ccm <node> decommission
///
pub(crate) struct NodeDecommission<'ccm> {
    ccm: &'ccm mut NodeCcm,
}

impl NodeCcm {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn node_decommission(&mut self) -> NodeDecommission<'_> {
        NodeDecommission { ccm: self }
    }
}

impl NodeDecommission<'_> {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) async fn run(self) -> Result<ExitStatus, anyhow::Error> {
        let args = &[
            self.ccm.node_name.as_str(),
            "decommission",
            "--config-dir",
            self.ccm.config_dir.as_str(),
        ];

        self.ccm
            .cmd
            .run_command("ccm", args, RunOptions::new())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_start_limits_and_updateconf_values_in_separate_arguments() {
        let mut node = NodeCcm::new(
            "/tmp/config dir".into(),
            Arc::new(LoggedCmd::new()),
            "node2".into(),
        );
        assert!(node.node_start().scylla_args().is_empty());
        let args = node
            .node_start()
            .scylla_mem_megabytes(2048)
            .scylla_smp(3)
            .scylla_args();
        assert_eq!(args, ["--jvm_arg=--smp=3", "--jvm_arg=--memory=2048M"]);

        let config = node
            .node_updateconf()
            .config([("cluster_name", "test cluster"), ("listen_address", "::1")]);
        assert_eq!(
            config.args,
            [
                "node2",
                "updateconf",
                "--config-dir",
                "/tmp/config dir",
                "cluster_name:test cluster",
                "listen_address:::1",
            ]
        );
    }
}
