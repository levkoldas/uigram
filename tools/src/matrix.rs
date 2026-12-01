use std::{collections::BTreeMap, process::Command, time::Duration};

use anyhow::{Context, ensure};
use clap::Args;
use serde::Deserialize;

use crate::{
    Result,
    process::{Control, capture_bounded},
    root,
};

// Cargo metadata here describes only the workspace (`--no-deps`).
const MAX_METADATA_BYTES: u64 = 16 * 1024 * 1024;
const MAX_METADATA_STDERR_BYTES: u64 = 256 * 1024;

#[derive(Args)]
pub(super) struct Options {
    /// Check only core, all, one crate feature, assets,bot-api, or assets,telegram.
    #[arg(long, value_name = "AXIS")]
    only: Option<String>,
}

#[derive(Clone, Copy)]
enum Axis<'a> {
    Core,
    Features(&'a str),
    All,
}

const EXTRA_AXES: [Axis<'static>; 3] = [
    Axis::Features("assets,bot-api"),
    Axis::Features("assets,telegram"),
    Axis::All,
];

impl<'a> Axis<'a> {
    fn name(self) -> &'a str {
        match self {
            Self::Core => "core",
            Self::Features(features) => features,
            Self::All => "all",
        }
    }

    fn command(self) -> Command {
        let mut check = Command::new("cargo");
        check
            .current_dir(root())
            .args(["check", "--locked", "-p", "uigram"])
            .arg(match self {
                Self::All => "--all-features",
                _ => "--no-default-features",
            })
            .arg("--all-targets");
        if let Self::Features(features) = self {
            check.args(["--features", features]);
        }
        check
    }
}

impl Options {
    fn axes<'a>(&'a self, features: &'a [String]) -> Result<impl Iterator<Item = Axis<'a>>> {
        let only = self.only.as_deref();
        let mut axes = std::iter::once(Axis::Core)
            .chain(features.iter().map(|feature| Axis::Features(feature)))
            .chain(EXTRA_AXES)
            .filter(move |axis| only.is_none_or(|name| axis.name() == name))
            .peekable();
        if let Some(name) = only {
            ensure!(
                axes.peek().is_some(),
                "unknown feature-matrix axis {name:?}; see feature-matrix --help"
            );
        }
        Ok(axes)
    }
}

#[derive(Deserialize)]
struct Metadata {
    packages: Vec<Package>,
}

#[derive(Deserialize)]
struct Package {
    name: String,
    features: BTreeMap<String, Vec<String>>,
}

impl Metadata {
    fn crate_features(self) -> Result<Vec<String>> {
        let mut features = self
            .packages
            .into_iter()
            .find(|p| p.name == "uigram")
            .context("Cargo metadata omitted the uigram package")?
            .features;
        features.remove("default");
        Ok(features.into_keys().collect())
    }
}

pub(super) fn run(options: Options, control: &Control) -> Result<()> {
    if let Some(name) = options.only.as_deref()
        && let Some(axis) = std::iter::once(Axis::Core)
            .chain(EXTRA_AXES)
            .find(|axis| axis.name() == name)
    {
        return checked(control, &mut axis.command(), axis.name());
    }
    let output = capture_bounded(
        control,
        Command::new("cargo").current_dir(root()).args([
            "metadata",
            "--locked",
            "--no-deps",
            "--format-version",
            "1",
        ]),
        Duration::from_secs(90),
        MAX_METADATA_BYTES,
        MAX_METADATA_STDERR_BYTES,
    )
    .context("running Cargo metadata")?;
    ensure!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Metadata =
        serde_json::from_slice(&output.stdout).context("reading Cargo metadata")?;
    let features = metadata.crate_features()?;
    for axis in options.axes(&features)? {
        checked(control, &mut axis.command(), axis.name())?;
    }
    Ok(())
}

fn checked(control: &Control, command: &mut Command, label: &str) -> Result<()> {
    eprintln!("Checking feature-matrix axis {label}");
    let mut child = crate::process::Child::spawn(command)?;
    let status = child.wait(control, Duration::from_secs(30 * 60))?;
    ensure!(
        status.success(),
        "feature-matrix axis {label} failed ({status})"
    );
    Ok(())
}
