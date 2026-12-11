//! `busrider-emulator`: a local Azure Service Bus for development.
//!
//! Configuration, from the environment:
//! - `BUSRIDER_EMULATOR_HOST` (default `127.0.0.1`) and `BUSRIDER_EMULATOR_PORT` (default `5682`)
//! - `BUSRIDER_EMULATOR_QUEUES`: comma-separated queues created at start
//! - `BUSRIDER_EMULATOR_TOPICS`: topics created at start with their subscriptions,
//!   `events:audit,billing;orders` (each subscription gets the default rule)
//! - `BUSRIDER_EMULATOR_AUTO_CREATE` (default `true`): create a queue on first use
//! - `BUSRIDER_EMULATOR_LOCK_SECONDS` (default 60), `BUSRIDER_EMULATOR_MAX_DELIVERY_COUNT` (default 10):
//!   defaults for entities created without a description
//! - `BUSRIDER_EMULATOR_DATA_DIR`: keep the broker in `emulator-state.bin` there, loaded at start,
//!   saved within a second of every change and when it stops (in memory only when unset)
//! - `BUSRIDER_EMULATOR_AUTH` (default `sas`): check shared access signatures; `none` accepts all
//! - `BUSRIDER_EMULATOR_POLICIES`: policies besides `RootManageSharedAccessKey` (key
//!   `SAS_KEY_VALUE`), `Sender=s3cret:Send;Reader=r3ad:Listen`
//! - `BUSRIDER_EMULATOR_TLS_PORT`: also serve AMQPS, HTTPS and WSS on this port (5671 is the
//!   Service Bus one), with `BUSRIDER_EMULATOR_TLS_CERT` and `BUSRIDER_EMULATOR_TLS_KEY` (PEM)
//!   or a self-signed certificate kept in the data folder (or the temp folder);
//!   `BUSRIDER_EMULATOR_TLS_NAMES` adds host names to a generated one
//! - `BUSRIDER_EMULATOR_LOG_FILE`: write the log to this file (appended, no colours) instead of
//!   the console
//! - `RUST_LOG` for the log level (default `info`)
//!
//! `busrider-emulator --detach` starts the emulator as a process of its own, with the same
//! environment and folder, prints its process id and exits. On Windows it inherits no handle
//! from the program that started it (a child of Electron would otherwise keep its sockets open),
//! and it has no console: give it `BUSRIDER_EMULATOR_LOG_FILE`.
//!
//! It stops, saving the broker first, on Ctrl-C, on SIGTERM (Unix), and when a file
//! `emulator.stop` appears in its data folder: how a program stops one started with --detach,
//! which has no console and, on Windows, no signal it can catch.
//!
//! `busrider-emulator --healthcheck` asks the emulator configured by the same variables for
//! `/health` and exits with 0 when it answers, for container health checks.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use busrider_emulator::auth::Auth;
use busrider_emulator::broker::{now_ms, persist, Broker, EntityProperties, TICKS_PER_MS};
use tokio::net::TcpListener;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn names(list: &str) -> impl Iterator<Item = &str> {
    list.split(',').map(str::trim).filter(|s| !s.is_empty())
}

/// Starts this program again as a process of its own: no handle inherited, no console.
#[cfg(windows)]
fn spawn_detached() -> anyhow::Result<u32> {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{
        CreateProcessW, CREATE_NEW_PROCESS_GROUP, DETACHED_PROCESS, PROCESS_INFORMATION, STARTUPINFOW,
    };
    let exe = std::env::current_exe()?;
    let mut command: Vec<u16> = format!("\"{}\"", exe.display()).encode_utf16().chain(Some(0)).collect();
    // SAFETY: plain C structs, zero is their documented empty value.
    let mut startup: STARTUPINFOW = unsafe { std::mem::zeroed() };
    startup.cb = std::mem::size_of::<STARTUPINFOW>() as u32;
    let mut info: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: the command line is a writable NUL-terminated buffer, the other pointers are null
    // (same environment and folder as this process) or point at the structs above.
    let ok = unsafe {
        CreateProcessW(
            std::ptr::null(),
            command.as_mut_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            0,
            DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP,
            std::ptr::null(),
            std::ptr::null(),
            &startup,
            &mut info,
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: both handles were just returned by CreateProcessW and are closed once.
    unsafe {
        CloseHandle(info.hProcess);
        CloseHandle(info.hThread);
    }
    Ok(info.dwProcessId)
}

/// Starts this program again in a process group of its own, without its standard streams.
#[cfg(not(windows))]
fn spawn_detached() -> anyhow::Result<u32> {
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    let child = Command::new(std::env::current_exe()?)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()?;
    Ok(child.id())
}

/// The log goes to BUSRIDER_EMULATOR_LOG_FILE when set, else to the console.
fn init_log() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    match std::env::var("BUSRIDER_EMULATOR_LOG_FILE")
        .ok()
        .filter(|p| !p.is_empty())
    {
        Some(path) => {
            let file = std::fs::OpenOptions::new().create(true).append(true).open(&path)?;
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_ansi(false)
                .with_writer(std::sync::Mutex::new(file))
                .init();
        }
        None => tracing_subscriber::fmt().with_env_filter(filter).init(),
    }
    Ok(())
}

/// The file whose appearance in the data folder asks the emulator to save and stop.
const STOP_FILE: &str = "emulator.stop";

/// How often the data folder is looked at for `emulator.stop`.
const STOP_POLL: Duration = Duration::from_millis(100);

/// Resolves, with what asked, when the emulator should stop: Ctrl-C, SIGTERM (Unix), or
/// `stop_file` appearing (it is removed then).
async fn stop_asked(stop_file: Option<PathBuf>) -> &'static str {
    let file = async move {
        let Some(path) = stop_file else {
            return std::future::pending().await;
        };
        loop {
            if path.exists() {
                let _ = std::fs::remove_file(&path);
                return STOP_FILE;
            }
            tokio::time::sleep(STOP_POLL).await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = tokio::signal::ctrl_c() => "Ctrl-C",
        _ = terminate => "SIGTERM",
        asked = file => asked,
    }
}

/// "1 queue", "2 queues".
fn plural(count: usize, word: &str) -> String {
    format!("{count} {word}{}", if count == 1 { "" } else { "s" })
}

/// A stop file left by a run that ended before reading it would stop this one at once.
fn remove_stale(stop_file: &Path) {
    match std::fs::remove_file(stop_file) {
        Ok(()) => tracing::info!("removed a stop file left from before ({})", stop_file.display()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => tracing::warn!("could not remove {}: {e}", stop_file.display()),
    }
}

/// Where a client on this computer reaches a listener: the loopback address when it listens
/// on every interface (as in a container).
fn reachable(address: SocketAddr) -> SocketAddr {
    match address.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => (Ipv4Addr::LOCALHOST, address.port()).into(),
        IpAddr::V6(ip) if ip.is_unspecified() => (Ipv6Addr::LOCALHOST, address.port()).into(),
        _ => address,
    }
}

fn main() -> anyhow::Result<()> {
    match std::env::args().nth(1).as_deref() {
        Some("--detach") => {
            println!("{}", spawn_detached()?);
            Ok(())
        }
        Some("--healthcheck") => healthcheck(),
        _ => run(),
    }
}

/// Asks the emulator the environment describes for `/health`.
#[tokio::main(flavor = "current_thread")]
async fn healthcheck() -> anyhow::Result<()> {
    let host: String = env_or("BUSRIDER_EMULATOR_HOST", "127.0.0.1".to_string());
    let port: u16 = env_or("BUSRIDER_EMULATOR_PORT", 5682);
    let address = tokio::net::lookup_host((host.as_str(), port))
        .await?
        .next()
        .ok_or_else(|| anyhow::anyhow!("{host} has no address"))?;
    busrider_emulator::server::check_health(reachable(address)).await
}

#[tokio::main]
async fn run() -> anyhow::Result<()> {
    init_log()?;

    let host: String = env_or("BUSRIDER_EMULATOR_HOST", "127.0.0.1".to_string());
    let port: u16 = env_or("BUSRIDER_EMULATOR_PORT", 5682);
    let lock_seconds: i64 = env_or("BUSRIDER_EMULATOR_LOCK_SECONDS", 60);
    let defaults = EntityProperties {
        lock_duration: lock_seconds.max(1) * 1000 * TICKS_PER_MS,
        max_delivery_count: env_or("BUSRIDER_EMULATOR_MAX_DELIVERY_COUNT", 10u32).max(1),
        ..Default::default()
    };
    let auto_create = env_or("BUSRIDER_EMULATOR_AUTO_CREATE", true);
    let data_dir = std::env::var("BUSRIDER_EMULATOR_DATA_DIR")
        .ok()
        .filter(|d| !d.is_empty())
        .map(PathBuf::from);
    if let Some(dir) = &data_dir {
        std::fs::create_dir_all(dir)?;
        remove_stale(&dir.join(STOP_FILE));
    }
    let state_file = data_dir.as_ref().map(|dir| dir.join("emulator-state.bin"));
    let stop_file = data_dir.as_ref().map(|dir| dir.join(STOP_FILE));
    let broker = match &state_file {
        Some(file) if file.exists() => match persist::load(file, defaults.clone(), auto_create) {
            Ok(broker) => {
                tracing::info!(
                    "loaded {} and {} from {}",
                    plural(broker.queues().len(), "queue"),
                    plural(broker.topics().len(), "topic"),
                    file.display()
                );
                broker
            }
            Err(e) => {
                // Kept aside rather than overwritten, in case it can be read by a later version.
                let aside = file.with_extension(format!("unreadable-{}", now_ms()));
                std::fs::rename(file, &aside)?;
                tracing::warn!(
                    "could not load {} ({e:#}); it is now {}",
                    file.display(),
                    aside.display()
                );
                Broker::new(defaults, auto_create)
            }
        },
        _ => Broker::new(defaults, auto_create),
    };
    let mut broker = broker;
    broker.set_auth(
        match std::env::var("BUSRIDER_EMULATOR_AUTH")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "none" | "off" => {
                tracing::warn!("shared access signatures are not checked");
                Auth::default()
            }
            _ => {
                let extra = std::env::var("BUSRIDER_EMULATOR_POLICIES").unwrap_or_default();
                Auth::with_policies(Auth::parse_policies(&extra).map_err(anyhow::Error::msg)?)
            }
        },
    );
    let broker = Arc::new(broker);
    let now = now_ms();
    for name in names(&std::env::var("BUSRIDER_EMULATOR_QUEUES").unwrap_or_default()) {
        if broker.entity(name).is_none() {
            if let Err(e) = broker.create_queue(name, broker.defaults().clone(), now) {
                tracing::warn!("queue {name}: {e:?}");
            }
        }
    }
    let topics = std::env::var("BUSRIDER_EMULATOR_TOPICS").unwrap_or_default();
    for spec in topics.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        let (name, subscriptions) = spec.split_once(':').unwrap_or((spec, ""));
        let topic = match broker.topic(name.trim()) {
            Some(topic) => Ok(topic),
            None => broker.create_topic(name.trim(), broker.defaults().clone(), now),
        };
        match topic {
            Ok(topic) => {
                for sub in names(subscriptions).filter(|s| topic.subscription(s).is_none()) {
                    if let Err(e) = topic.create_subscription(sub, broker.defaults().clone(), None, now) {
                        tracing::warn!("subscription {name}/{sub}: {e:?}");
                    }
                }
            }
            Err(e) => tracing::warn!("topic {name}: {e:?}"),
        }
    }
    if let Some(file) = &state_file {
        tracing::info!("saving the broker state in {}", file.display());
        tokio::spawn(persist::keep_saved(broker.clone(), file.clone()));
    }

    let listener = TcpListener::bind((host.as_str(), port)).await?;
    let address = listener.local_addr()?;
    tracing::info!("listening on {address} (AMQP and the management API)");
    println!(
        "Endpoint=sb://{};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true",
        reachable(address)
    );

    if let Some(tls_port) = std::env::var("BUSRIDER_EMULATOR_TLS_PORT")
        .ok()
        .and_then(|p| p.parse::<u16>().ok())
    {
        let given = match (
            std::env::var("BUSRIDER_EMULATOR_TLS_CERT"),
            std::env::var("BUSRIDER_EMULATOR_TLS_KEY"),
        ) {
            (Ok(cert), Ok(key)) => Some((PathBuf::from(cert), PathBuf::from(key))),
            _ => None,
        };
        let folder = state_file
            .as_ref()
            .and_then(|f| f.parent().map(PathBuf::from))
            .unwrap_or_else(|| std::env::temp_dir().join("busrider-emulator-tls"));
        let names: Vec<String> = names(&std::env::var("BUSRIDER_EMULATOR_TLS_NAMES").unwrap_or_default())
            .map(str::to_string)
            .collect();
        let tls = busrider_emulator::tls::setup(given, &folder, &names)?;
        let tls_listener = TcpListener::bind((host.as_str(), tls_port)).await?;
        let tls_address = tls_listener.local_addr()?;
        tracing::info!("TLS on {tls_address}, certificate {}", tls.certificate.display());
        println!(
            "Endpoint=sb://localhost:{};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE",
            tls_address.port()
        );
        let tls_broker = broker.clone();
        tokio::spawn(async move {
            if let Err(e) = busrider_emulator::server::serve_tls(tls_listener, tls.acceptor, tls_broker).await {
                tracing::error!("the TLS port stopped: {e:#}");
            }
        });
    }

    let result = tokio::select! {
        result = busrider_emulator::server::serve(listener, broker.clone()) => result,
        asked = stop_asked(stop_file) => {
            tracing::info!("stopping ({asked})");
            Ok(())
        }
    };
    match &state_file {
        Some(file) => match persist::save(&broker, file) {
            Ok(()) => tracing::info!("broker state saved, stopped"),
            Err(e) => tracing::warn!("could not save the broker state, stopped: {e:#}"),
        },
        None => tracing::info!("stopped"),
    }
    result
}
