use anyhow::{Context, Result, bail, ensure};
use std::{env, net::Ipv4Addr, process::Stdio, time::Duration};
use tokio::{process::Command, time::timeout};

const MAX_WORKERS: usize = 16;
// Documentation-network defaults only. Production deployments should set the
// parent, gateway and prefix in a private environment file.
const PARENT_DEFAULT: &str = "eth0";
const GATEWAY_DEFAULT: &str = "192.0.2.1";
const PREFIX_DEFAULT: u8 = 24;
const PROFILE_PREFIX: &str = "fastdl-rs-macvlan-";
const IFACE_PREFIX: &str = "fdrs";
const TABLE_BASE: u32 = 42_000;
const RULE_BASE: u32 = 20_000;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Clone, Debug, Eq, PartialEq)]
struct Entry {
    ip: Ipv4Addr,
    interface: String,
    connection: String,
    table: u32,
    priority: u32,
}

#[derive(Debug)]
pub(super) struct NativeNetwork {
    entries: Vec<Entry>,
    main_routes: String,
}
impl NativeNetwork {
    pub(super) fn interface_for(&self, ip: &str) -> Option<&str> {
        let ip = ip.parse::<Ipv4Addr>().ok()?;
        self.entries
            .iter()
            .find(|entry| entry.ip == ip)
            .map(|entry| entry.interface.as_str())
    }

    pub(super) async fn cleanup(&mut self) -> Result<()> {
        let mut failures = Vec::new();
        let entries = std::mem::take(&mut self.entries);
        for entry in entries.into_iter().rev() {
            if let Err(error) = delete_connection(&entry.connection).await {
                self.entries.push(entry.clone());
                failures.push(format!("{}: {error:#}", entry.connection));
            }
        }
        match ip_output(&["-4", "route", "show", "table", "main"]).await {
            Ok(current) if current == self.main_routes => {}
            Ok(_) => failures.push("main routing table changed during cleanup".to_owned()),
            Err(error) => failures.push(format!("could not verify main routing table: {error:#}")),
        }
        if failures.is_empty() {
            Ok(())
        } else {
            bail!("native macvlan cleanup failed: {}", failures.join("; "))
        }
    }
}

impl Drop for NativeNetwork {
    fn drop(&mut self) {
        for entry in self.entries.drain(..).rev() {
            let _ = std::process::Command::new("nmcli")
                .args([
                    "--wait",
                    "10",
                    "connection",
                    "delete",
                    "id",
                    &entry.connection,
                ])
                .stdin(Stdio::null())
                .output();
        }
    }
}

fn interface_name(ip: Ipv4Addr) -> String {
    format!("{IFACE_PREFIX}{}", ip.octets()[3])
}

fn connection_name(ip: Ipv4Addr) -> String {
    format!("{PROFILE_PREFIX}{}", ip.octets()[3])
}
fn parse_address(value: &str) -> Result<Ipv4Addr> {
    let ip = value
        .parse::<Ipv4Addr>()
        .context("invalid native worker address")?;
    ensure!(
        !ip.is_unspecified()
            && !ip.is_loopback()
            && !ip.is_multicast()
            && ip != Ipv4Addr::BROADCAST,
        "native worker address must be a usable unicast IPv4 address"
    );
    Ok(ip)
}

fn validate_name(value: &str, kind: &str) -> Result<()> {
    ensure!(
        !value.is_empty()
            && value.len() <= 15
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte)),
        "invalid {kind} name"
    );
    Ok(())
}

fn parent_name() -> Result<String> {
    let value = env::var("FASTDL_RS_MACVLAN_PARENT").unwrap_or_else(|_| PARENT_DEFAULT.to_owned());
    validate_name(&value, "macvlan parent")?;
    Ok(value)
}

fn gateway() -> Result<Ipv4Addr> {
    let value =
        env::var("FASTDL_RS_MACVLAN_GATEWAY").unwrap_or_else(|_| GATEWAY_DEFAULT.to_owned());
    let ip = value
        .parse::<Ipv4Addr>()
        .context("invalid macvlan gateway")?;
    ensure!(
        !ip.is_unspecified()
            && !ip.is_loopback()
            && !ip.is_multicast()
            && ip != Ipv4Addr::BROADCAST,
        "macvlan gateway must be a usable unicast IPv4 address"
    );
    Ok(ip)
}

fn prefix_len() -> Result<u8> {
    let value = env::var("FASTDL_RS_MACVLAN_PREFIX").unwrap_or_else(|_| PREFIX_DEFAULT.to_string());
    let prefix = value.parse::<u8>().context("invalid macvlan prefix")?;
    ensure!(
        (1..=30).contains(&prefix),
        "macvlan prefix must be between 1 and 30"
    );
    Ok(prefix)
}

fn address_u32(ip: Ipv4Addr) -> u32 {
    u32::from_be_bytes(ip.octets())
}

fn plan(names: &[String]) -> Result<(String, Ipv4Addr, u8, Vec<Entry>)> {
    ensure!(
        (1..=MAX_WORKERS).contains(&names.len()),
        "invalid native worker count"
    );
    let parent = parent_name()?;
    let gateway = gateway()?;
    let prefix = prefix_len()?;
    let mask = u32::MAX << (32 - prefix);
    let network = address_u32(gateway) & mask;
    let broadcast = network | !mask;
    ensure!(
        address_u32(gateway) != network && address_u32(gateway) != broadcast,
        "macvlan gateway must be inside the configured host range"
    );
    let mut seen = std::collections::BTreeSet::new();
    let mut entries = Vec::with_capacity(names.len());
    for value in names {
        let ip = parse_address(value)?;
        let value_u32 = address_u32(ip);
        ensure!(
            value_u32 & mask == network && value_u32 != network && value_u32 != broadcast,
            "native worker address {ip} is outside the configured macvlan subnet"
        );
        ensure!(seen.insert(ip), "duplicate native worker address");
        let suffix = u32::from(ip.octets()[3]);
        entries.push(Entry {
            ip,
            interface: interface_name(ip),
            connection: connection_name(ip),
            table: TABLE_BASE + suffix,
            priority: RULE_BASE + suffix,
        });
    }
    ensure!(
        entries.iter().all(|entry| entry.ip != gateway),
        "macvlan gateway cannot be a worker address"
    );
    Ok((parent, gateway, prefix, entries))
}
async fn command(program: &str, args: &[&str]) -> Result<String> {
    let output = timeout(
        COMMAND_TIMEOUT,
        Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .with_context(|| format!("{program} timed out"))??;
    ensure!(
        output.status.success(),
        "{program} {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

async fn ip_output(args: &[&str]) -> Result<String> {
    command("ip", args).await
}

fn link_names(output: &str) -> impl Iterator<Item = &str> {
    output.lines().filter_map(|line| {
        let field = line.split_whitespace().nth(1)?;
        Some(
            field
                .trim_end_matches(':')
                .split('@')
                .next()
                .unwrap_or(field),
        )
    })
}

fn missing_route_table(error: &anyhow::Error) -> bool {
    format!("{error:#}").contains("FIB table does not exist")
}

async fn preflight(entries: &[Entry], main_routes: &str) -> Result<()> {
    let links = ip_output(&["-o", "link", "show"]).await?;
    let addresses = ip_output(&["-4", "-o", "addr", "show"]).await?;
    let rules = ip_output(&["-4", "rule", "show"]).await?;
    let connections = command(
        "nmcli",
        &["--terse", "--fields", "NAME,TYPE", "connection", "show"],
    )
    .await?;
    for entry in entries {
        ensure!(
            !link_names(&links).any(|name| name == entry.interface),
            "native interface {} already exists",
            entry.interface
        );
        ensure!(
            !addresses
                .lines()
                .any(|line| line.contains(&entry.ip.to_string())),
            "native worker address {} is already assigned",
            entry.ip
        );
        ensure!(
            !connections
                .lines()
                .any(|line| line.starts_with(&entry.connection)),
            "native connection {} already exists",
            entry.connection
        );
        ensure!(
            !rules.lines().any(|line| {
                line.split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .trim_end_matches(':')
                    == entry.priority.to_string()
            }),
            "native policy priority {} is already in use",
            entry.priority
        );
        let table =
            match ip_output(&["-4", "route", "show", "table", &entry.table.to_string()]).await {
                Ok(table) => table,
                Err(error) if missing_route_table(&error) => String::new(),
                Err(error) => return Err(error),
            };
        ensure!(
            table.trim().is_empty(),
            "native route table {} is already in use",
            entry.table
        );
    }
    let current = ip_output(&["-4", "route", "show", "table", "main"]).await?;
    ensure!(
        current == main_routes,
        "main routing table changed during native preflight"
    );
    Ok(())
}
async fn delete_connection(connection: &str) -> Result<()> {
    command(
        "nmcli",
        &["--wait", "15", "connection", "delete", "id", connection],
    )
    .await
    .map(|_| ())
}

async fn add_connection(parent: &str, gateway: Ipv4Addr, prefix: u8, entry: &Entry) -> Result<()> {
    command(
        "nmcli",
        &[
            "--wait",
            "15",
            "connection",
            "add",
            "type",
            "macvlan",
            "ifname",
            &entry.interface,
            "dev",
            parent,
            "mode",
            "bridge",
            "con-name",
            &entry.connection,
            "save",
            "no",
        ],
    )
    .await?;
    let address = format!("{}/{}", entry.ip, prefix);
    let route = format!("0.0.0.0/0 {gateway}");
    let rule = format!(
        "priority {} from {}/32 table {}",
        entry.priority, entry.ip, entry.table
    );
    let table = entry.table.to_string();
    command(
        "nmcli",
        &[
            "--wait",
            "15",
            "connection",
            "modify",
            &entry.connection,
            "connection.autoconnect",
            "no",
            "ipv4.method",
            "manual",
            "ipv4.addresses",
            &address,
            "ipv4.never-default",
            "no",
            "ipv4.route-table",
            &table,
            "ipv4.routes",
            &route,
            "ipv4.routing-rules",
            &rule,
            "ipv6.method",
            "disabled",
        ],
    )
    .await?;
    command(
        "nmcli",
        &["--wait", "15", "connection", "up", "id", &entry.connection],
    )
    .await?;
    Ok(())
}
async fn verify_connection(gateway: Ipv4Addr, entry: &Entry) -> Result<()> {
    let addresses = ip_output(&["-4", "-o", "addr", "show", "dev", &entry.interface]).await?;
    ensure!(
        addresses
            .lines()
            .any(|line| line.contains(&entry.ip.to_string())),
        "native interface {} did not receive {}",
        entry.interface,
        entry.ip
    );
    let table = entry.table.to_string();
    let routes = ip_output(&[
        "-4",
        "route",
        "show",
        "table",
        &table,
        "dev",
        &entry.interface,
    ])
    .await?;
    ensure!(
        routes.contains("default") && routes.contains(&gateway.to_string()),
        "native route table {} is missing its gateway",
        entry.table
    );
    let rules = ip_output(&["-4", "rule", "show"]).await?;
    ensure!(
        rules.lines().any(|line| {
            line.contains(&entry.ip.to_string()) && line.contains(&entry.table.to_string())
        }),
        "native source rule for {} is missing",
        entry.ip
    );
    Ok(())
}

pub(super) async fn provision(names: &[String]) -> Result<NativeNetwork> {
    let (parent, gateway, prefix, entries) = plan(names)?;
    let main_routes = ip_output(&["-4", "route", "show", "table", "main"]).await?;
    preflight(&entries, &main_routes).await?;
    let mut network = NativeNetwork {
        entries: Vec::new(),
        main_routes: main_routes.clone(),
    };
    for entry in entries {
        network.entries.push(entry.clone());
        if let Err(error) = add_connection(&parent, gateway, prefix, &entry).await {
            let _ = network.cleanup().await;
            return Err(error).with_context(|| format!("provision {}", entry.ip));
        }
        if let Err(error) = verify_connection(gateway, &entry).await {
            let _ = network.cleanup().await;
            return Err(error).with_context(|| format!("verify {}", entry.ip));
        }
        let current = ip_output(&["-4", "route", "show", "table", "main"]).await?;
        if current != main_routes {
            let _ = network.cleanup().await;
            bail!("native macvlan changed the main routing table");
        }
    }
    Ok(network)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_usable_unicast_addresses() {
        for value in ["192.0.2.200", "198.51.100.215"] {
            assert!(parse_address(value).is_ok());
        }
        for value in [
            "0.0.0.0",
            "127.0.0.1",
            "224.0.0.1",
            "255.255.255.255",
            "not-an-ip",
        ] {
            assert!(parse_address(value).is_err());
        }
    }

    #[test]
    fn names_and_routes_are_deterministic() {
        let names = vec!["192.0.2.200".to_owned(), "192.0.2.201".to_owned()];
        let (parent, gateway, prefix, entries) = plan(&names).expect("valid plan");
        assert_eq!(parent, "eth0");
        assert_eq!(gateway, Ipv4Addr::new(192, 0, 2, 1));
        assert_eq!(prefix, 24);
        assert_eq!(entries[0].interface, "fdrs200");
        assert_eq!(entries[0].connection, "fastdl-rs-macvlan-200");
        assert_eq!(entries[0].table, 42_200);
        assert_eq!(entries[0].priority, 20_200);
    }

    #[test]
    fn rejects_duplicate_and_oversized_pool() {
        let duplicate = vec!["192.0.2.200".to_owned(), "192.0.2.200".to_owned()];
        assert!(plan(&duplicate).is_err());
        let oversized = (200..=216)
            .map(|suffix| format!("192.0.2.{suffix}"))
            .collect::<Vec<_>>();
        assert!(plan(&oversized).is_err());
    }

    #[test]
    fn validates_interface_names() {
        assert!(validate_name("eth0", "parent").is_ok());
        assert!(validate_name("name with space", "parent").is_err());
        assert!(validate_name("-bad", "parent").is_ok());
        assert!(validate_name(&"x".repeat(16), "parent").is_err());
    }

    #[test]
    fn treats_missing_policy_table_as_empty_only() {
        assert!(missing_route_table(&anyhow::anyhow!(
            "ip failed: FIB table does not exist"
        )));
        assert!(!missing_route_table(&anyhow::anyhow!(
            "ip failed: permission denied"
        )));
    }
}
