#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    hermes_linux::run()
}
#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other("hermes-broker requires Linux"))
}
