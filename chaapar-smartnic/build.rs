// Copyright (C) 2026 M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=native/waverunner_dpdk.c");
    println!("cargo:rerun-if-changed=native/waverunner_dpdk.h");
    println!("cargo:rerun-if-env-changed=DPDK_PKG_CONFIG");
    println!("cargo:rerun-if-env-changed=DPDK_INCLUDEDIR");
    println!("cargo:rerun-if-env-changed=DPDK_LIBDIR");

    if env::var_os("CARGO_FEATURE_BF3_DPDK").is_none() {
        return;
    }
    let target = env::var("TARGET").expect("Cargo TARGET is set");
    if !target.contains("linux") {
        panic!("bf3-dpdk requires a Linux target with DPDK headers and libraries");
    }

    let pkg_name = env::var("DPDK_PKG_CONFIG").unwrap_or_else(|_| "libdpdk".into());
    let (cflags, libs) = discover_dpdk(&pkg_name).unwrap_or_else(|error| panic!(
        "bf3-dpdk DPDK discovery failed: {error}. Install pkg-config metadata for {pkg_name}, or set both DPDK_INCLUDEDIR and DPDK_LIBDIR to valid DPDK paths"
    ));

    let mut build = cc::Build::new();
    build
        .file("native/waverunner_dpdk.c")
        .include("native")
        .flag_if_supported("-std=gnu11");
    for flag in cflags.iter().filter_map(|flag| flag.strip_prefix("-I")) {
        build.include(flag);
    }
    build.compile("waverunner_dpdk");

    emit_link_flags(&libs);
}

fn discover_dpdk(package: &str) -> Result<(Vec<String>, Vec<String>), String> {
    match (
        pkg_config_flags(package, "--cflags-only-I"),
        pkg_config_flags(package, "--libs"),
    ) {
        (Ok(cflags), Ok(libs)) => Ok((cflags, libs)),
        (cflags, libs) => discover_from_explicit_paths(cflags.err(), libs.err()),
    }
}

fn pkg_config_flags(package: &str, kind: &str) -> Result<Vec<String>, String> {
    let output = Command::new("pkg-config").arg(kind).arg(package).output();
    match output {
        Ok(output) if output.status.success() => Ok(String::from_utf8_lossy(&output.stdout)
            .split_whitespace()
            .map(str::to_owned)
            .collect()),
        Ok(output) => Err(format!(
            "pkg-config {kind} {package} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )),
        Err(error) => Err(format!("could not execute pkg-config: {error}")),
    }
}

fn discover_from_explicit_paths(
    pkg_error: Option<String>,
    _libs_error: Option<String>,
) -> Result<(Vec<String>, Vec<String>), String> {
    let include_dir = env::var_os("DPDK_INCLUDEDIR")
        .map(PathBuf::from)
        .ok_or_else(|| "DPDK_INCLUDEDIR is not set".to_string())?;
    let lib_dir = env::var_os("DPDK_LIBDIR")
        .map(PathBuf::from)
        .ok_or_else(|| "DPDK_LIBDIR is not set".to_string())?;
    if !include_dir.is_dir() {
        return Err(format!(
            "DPDK_INCLUDEDIR does not name a directory: {}",
            include_dir.display()
        ));
    }
    if !lib_dir.is_dir() {
        return Err(format!(
            "DPDK_LIBDIR does not name a directory: {}",
            lib_dir.display()
        ));
    }
    let header = include_dir.join("rte_eal.h");
    if !header.is_file() {
        return Err(format!(
            "DPDK_INCLUDEDIR is missing required header {}",
            header.display()
        ));
    }
    for library in [
        "rte_eal",
        "rte_ethdev",
        "rte_flow",
        "rte_mbuf",
        "rte_mempool",
        "rte_ring",
        "rte_bus_pci",
        "rte_pci",
        "rte_kvargs",
        "rte_telemetry",
    ] {
        if !has_library(&lib_dir, library) {
            return Err(format!(
                "DPDK_LIBDIR is missing required library lib{library}"
            ));
        }
    }

    let pkg_error = pkg_error.unwrap_or_else(|| "pkg-config returned incomplete flags".into());
    println!("cargo:warning=using explicit DPDK paths because {pkg_error}");
    let mut libs = vec![format!("-L{}", lib_dir.display())];
    libs.extend(
        [
            "rte_eal",
            "rte_ethdev",
            "rte_flow",
            "rte_mbuf",
            "rte_mempool",
            "rte_ring",
            "rte_bus_pci",
            "rte_pci",
            "rte_kvargs",
            "rte_telemetry",
            "numa",
            "dl",
            "m",
            "pthread",
            "rt",
        ]
        .into_iter()
        .map(|library| format!("-l{library}")),
    );
    Ok((vec![format!("-I{}", include_dir.display())], libs))
}

fn has_library(directory: &Path, library: &str) -> bool {
    let prefix = format!("lib{library}.so");
    let archive = format!("lib{library}.a");
    std::fs::read_dir(directory)
        .ok()
        .into_iter()
        .flat_map(|entries| entries.flatten())
        .any(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name == archive || name.starts_with(&prefix)
        })
}

fn emit_link_flags(flags: &[String]) {
    for flag in flags {
        if let Some(path) = flag.strip_prefix("-L") {
            println!("cargo:rustc-link-search=native={path}");
        } else if let Some(library) = flag.strip_prefix("-l") {
            println!("cargo:rustc-link-lib={library}");
        } else if flag.starts_with("-Wl,") {
            println!("cargo:rustc-link-arg={flag}");
        }
    }
}
