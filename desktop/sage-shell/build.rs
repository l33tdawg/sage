fn main() {
    #[cfg(target_os = "macos")]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rerun-if-changed=src/startup.m");
        cc::Build::new()
            .file("src/startup.m")
            .flag("-fobjc-arc")
            .flag("-fstack-protector-strong")
            .flag("-Wall")
            .flag("-Wextra")
            .flag("-Werror")
            .compile("sage_startup");
    }
    tauri_build::build()
}
