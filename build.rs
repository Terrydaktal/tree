#[path = "build-support/app_version.rs"]
mod app_version;

fn main() {
    app_version::emit(".", "rust:.");
    // The version helper watches the application's source, Git index, and HEAD.
    // Keep --build-info's dirty flag about this checkout, not the fsx library.
    let status = std::process::Command::new("git")
        .args([
            "-C",
            env!("CARGO_MANIFEST_DIR"),
            "status",
            "--porcelain=v1",
            "--untracked-files=normal",
        ])
        .env("GIT_OPTIONAL_LOCKS", "0")
        .output()
        .expect("query application checkout");
    assert!(
        status.status.success(),
        "could not read application Git status"
    );
    println!(
        "cargo:rustc-env=FSX_APP_GIT_DIRTY={}",
        !status.stdout.is_empty()
    );
}
