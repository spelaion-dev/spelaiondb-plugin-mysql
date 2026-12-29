//! The program starts on a Windows without the Visual C++ Redistributable (SDB-803): the runtime
//! is linked into it, as `.cargo/config.toml` says.

#![cfg(all(windows, target_env = "msvc"))]

const PROGRAM: &str = env!(concat!("CARGO_BIN_EXE_", env!("CARGO_PKG_NAME")));

/// A program names each DLL it loads in plain ASCII. The Redistributable's are these, followed by
/// a version (`VCRUNTIME140.dll`); the Universal C Runtime is part of Windows.
#[test]
fn the_program_needs_no_visual_c_runtime() {
    let program = std::fs::read(PROGRAM).unwrap().to_ascii_lowercase();
    for name in ["vcruntime", "msvcp", "concrt"] {
        let needed = program
            .windows(name.len() + 1)
            .any(|bytes| bytes.starts_with(name.as_bytes()) && bytes[name.len()].is_ascii_digit());
        assert!(
            !needed,
            "the program needs {name}*.dll, which a Windows without Visual C++ does not have: \
             see .cargo/config.toml"
        );
    }
}
