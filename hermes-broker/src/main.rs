#[cfg(any(target_os = "linux", target_os = "macos"))]
fn main() -> std::io::Result<()> {
    hermes_broker::run()
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other(
        "hermes-broker requires Linux or macOS",
    ))
}
