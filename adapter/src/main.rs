#[cfg(not(target_os = "linux"))]
compile_error!("ghostrack-ci-adapter requires Linux");

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    use std::os::unix::process::CommandExt;
    use std::process::{Command, ExitCode};

    let error = Command::new("/bin/sh")
        .arg("-c")
        .arg(include_str!("../ghostrack-ci-adapter"))
        .exec();
    eprintln!("ghostrack-ci-adapter: could not run /bin/sh: {error}");
    ExitCode::FAILURE
}
