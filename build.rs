use std::env;
use std::path::{Path, PathBuf};

/// UCC version the committed `src/bindings.rs` was generated from (#33).
///
/// This sentinel is the single source of truth for the bindings baseline. It
/// is exported to the library as `ucc::BINDINGS_UCC_VERSION` via
/// `cargo:rustc-env`, cross-checked against the `UCC_VERSION_STRING` embedded
/// in the committed bindings at build time, and hard-asserted by the
/// `bindings_version_tests` unit tests in `src/lib.rs`.
const BINDINGS_UCC_VERSION: &str = "1.9.0";

/// Discover UCC include/lib dirs.
/// Order: UCC_PREFIX → UCC_INCLUDE_DIR/UCC_LIB_DIR → common prefixes → /usr
fn discover_ucc() -> (PathBuf, PathBuf) {
    println!("cargo:rerun-if-env-changed=UCC_PREFIX");
    println!("cargo:rerun-if-env-changed=UCC_INCLUDE_DIR");
    println!("cargo:rerun-if-env-changed=UCC_LIB_DIR");
    println!("cargo:rerun-if-env-changed=UCC_GENERATE_BINDINGS");
    println!("cargo:rerun-if-env-changed=UCC_USE_PREGENERATED_BINDINGS");

    if let Ok(prefix) = env::var("UCC_PREFIX") {
        let prefix = PathBuf::from(prefix);
        return (prefix.join("include"), prefix.join("lib"));
    }

    let include = env::var("UCC_INCLUDE_DIR").ok().map(PathBuf::from);
    let lib = env::var("UCC_LIB_DIR").ok().map(PathBuf::from);
    if let (Some(inc), Some(lib)) = (include, lib) {
        return (inc, lib);
    }

    let candidates = ["/usr", "/usr/local", "/opt/ucc"];
    for c in candidates {
        let p = Path::new(c);
        let inc = p.join("include");
        let lib = p.join("lib");
        if inc.join("ucc").join("api").join("ucc.h").exists()
            || inc.join("ucc.h").exists()
            || lib.join("libucc.so").exists()
            || lib.join("libucc.so.1").exists()
        {
            return (inc, lib);
        }
    }

    (PathBuf::from("/usr/include"), PathBuf::from("/usr/lib"))
}

/// Parse `UCC_VERSION_STRING` out of the UCC headers under `include_dir`.
///
/// The macro lives in `ucc_version.h` (nested `ucc/api/ucc_version.h` or a flat
/// layout); older layouts may carry it in `ucc_def.h`. Only the quoted string
/// form is accepted.
fn header_version(include_dir: &Path) -> Option<(String, PathBuf)> {
    let candidates = [
        include_dir.join("ucc").join("api").join("ucc_version.h"),
        include_dir.join("ucc_version.h"),
        include_dir.join("ucc").join("api").join("ucc_def.h"),
        include_dir.join("ucc_def.h"),
    ];
    let header = candidates.iter().find(|p| p.exists())?;
    let text = std::fs::read_to_string(header).ok()?;
    let version = text.lines().find_map(|line| {
        let line = line.trim();
        let rest = line.strip_prefix("#define UCC_VERSION_STRING")?;
        let rest = rest.trim_start();
        let quoted = rest.strip_prefix('"')?;
        let end = quoted.find('"')?;
        Some(quoted[..end].to_string())
    })?;
    Some((version, header.clone()))
}

/// Extract the `UCC_VERSION_STRING` value embedded in the committed
/// `src/bindings.rs` (bindgen emits it as `b"<version>\0"`).
fn committed_bindings_version(src_path: &Path) -> Option<String> {
    let text = std::fs::read_to_string(src_path).ok()?;
    let marker = "pub const UCC_VERSION_STRING";
    let start = text.find(marker)? + marker.len();
    let rest = &text[start..];
    let bytes_start = rest.find("b\"")? + 2;
    let bytes = &rest[bytes_start..];
    let end = bytes.find('"')?;
    Some(bytes[..end].trim_end_matches("\\0").to_string())
}

/// Compare the discovered header version against the bindings sentinel.
///
/// Returns the discovered version when one could be read. Mismatches are
/// warnings, never hard errors: the committed bindings stay compilable, and
/// the developer gets a loud signal that the link may be against a different
/// UCC than the bindings were generated from.
fn check_header_version(include_dir: &Path) -> Option<String> {
    let Some((version, header)) = header_version(include_dir) else {
        println!(
            "cargo:warning=could not determine UCC header version under {} (no UCC_VERSION_STRING found) — cannot verify against bindings sentinel {BINDINGS_UCC_VERSION}",
            include_dir.display()
        );
        return None;
    };
    println!("cargo:rerun-if-changed={}", header.display());
    if version != BINDINGS_UCC_VERSION {
        println!(
            "cargo:warning=UCC version mismatch: discovered headers are UCC {version} ({}) but the committed bindings were generated from UCC {BINDINGS_UCC_VERSION} — linking against a different UCC than the bindings may cause ABI mismatches",
            header.display()
        );
    }
    Some(version)
}

/// Bindgen emits inner attributes (`#![allow(...)]`) at the top of its
/// output, but `include!` cannot carry inner attributes when the file is
/// included inside a module block. Strip them from the OUT_DIR copy — the
/// equivalent outer `#[allow(...)]`s live on the `mod bindings` declaration
/// in `src/lib.rs`, which is the only compile input (#26).
fn strip_inner_attrs(text: &str) -> String {
    text.lines()
        .filter(|line| !line.trim_start().starts_with("#!["))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n"
}

/// Write the OUT_DIR compile input (#26): strip bindgen's inner attributes
/// and write the result to `$OUT_DIR/bindings.rs`. Both the committed-copy
/// and regenerated paths go through here.
fn write_bindings_out(text: &str, out_path: &Path) {
    std::fs::write(out_path, strip_inner_attrs(text))
        .unwrap_or_else(|e| panic!("Failed to write bindings to OUT_DIR: {e}"));
}

fn main() {
    let (include_dir, lib_dir) = discover_ucc();

    println!("cargo:rustc-link-search=native={}", lib_dir.display());
    println!("cargo:rustc-link-lib=ucc");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib_dir.display());
    println!("cargo:rerun-if-changed=wrapper.h");

    println!("cargo:rustc-env=UCC_BINDINGS_VERSION={BINDINGS_UCC_VERSION}");

    let src_path = PathBuf::from("src").join("bindings.rs");
    let out_path = PathBuf::from(env::var("OUT_DIR").unwrap()).join("bindings.rs");
    println!("cargo:rerun-if-changed={}", src_path.display());

    // Internal consistency (#33): the sentinel must match the version embedded
    // in the committed bindings. The lib test hard-asserts this; warn here so
    // even `cargo build` surfaces the drift.
    if let Some(committed) = committed_bindings_version(&src_path) {
        if committed != BINDINGS_UCC_VERSION {
            println!(
                "cargo:warning=bindings version sentinel is stale: BINDINGS_UCC_VERSION={BINDINGS_UCC_VERSION} but committed src/bindings.rs embeds UCC {committed} — update the sentinel in build.rs"
            );
        }
    }

    // UCC_USE_PREGENERATED_BINDINGS=1 used to force the committed bindings;
    // since #26 that is the default path, so the variable is now a no-op
    // alias kept for compatibility with existing build environments.
    if env::var("UCC_USE_PREGENERATED_BINDINGS").as_deref() == Ok("1") {
        println!("cargo:warning=UCC_USE_PREGENERATED_BINDINGS=1 is now the default behavior (see #26) and can be removed");
    }

    let regenerate = env::var("UCC_GENERATE_BINDINGS").as_deref() == Ok("1");
    if !regenerate {
        // Default path (#26): the committed src/bindings.rs is the source of
        // truth. Copy it into OUT_DIR and compile against it — bindgen never
        // runs and nothing in src/ is ever written.
        check_header_version(&include_dir);
        let committed = std::fs::read_to_string(&src_path)
            .unwrap_or_else(|e| panic!("Failed to read committed src/bindings.rs: {e}"));
        write_bindings_out(&committed, &out_path);
        println!(
            "cargo:warning=using committed src/bindings.rs (generated from UCC {BINDINGS_UCC_VERSION}); set UCC_GENERATE_BINDINGS=1 to regenerate"
        );
        return;
    }

    // UCC_GENERATE_BINDINGS=1 (#26): bindgen emits into OUT_DIR ONLY — never
    // into src/. The committed baseline is never touched, whatever the result.
    let header_version = check_header_version(&include_dir);
    if let Some(version) = &header_version {
        if version != BINDINGS_UCC_VERSION {
            println!(
                "cargo:warning=UCC_GENERATE_BINDINGS=1: regenerating against UCC {version} headers, which is NOT the committed baseline UCC {BINDINGS_UCC_VERSION} — the OUT_DIR bindings are unofficial until reviewed, committed, and the sentinel updated; src/bindings.rs is left untouched"
            );
        }
    }

    let mut builder = bindgen::Builder::default()
        .header("wrapper.h")
        .clang_arg(format!("-I{}", include_dir.display()))
        // Generate constants for ALL enums (anonymous and named)
        .constified_enum(".+")
        .allowlist_type("ucc_.*|FILE|size_t|uint.*|int.*|c_.*|va_list")
        .allowlist_function("ucc_.*")
        .allowlist_var("UCC_.*|ucc_.*")
        .layout_tests(false)
        .derive_copy(true)
        .derive_debug(true)
        .derive_default(false)
        .size_t_is_usize(true)
        .raw_line("#![allow(non_upper_case_globals)]")
        .raw_line("#![allow(non_camel_case_types)]")
        .raw_line("#![allow(non_snake_case)]")
        .raw_line("#![allow(dead_code)]")
        .raw_line("#![allow(clippy::all)]")
        .raw_line("#![allow(unused_unsafe)]")
        .raw_line("#![allow(unnecessary_transmutes)]");

    // Some installs nest headers under include/ucc/api
    let nested = include_dir.join("ucc").join("api");
    if nested.exists() {
        builder = builder.clang_arg(format!("-I{}", nested.display()));
    }

    // Strict when explicitly regenerating: a bindgen failure must fail the
    // build loudly instead of silently falling back to the committed
    // bindings, otherwise the fresh-bindings request is silently ignored.
    let bindings = builder.generate().unwrap_or_else(|e| {
        panic!(
            "UCC_GENERATE_BINDINGS=1 but bindgen failed against {}: {e}",
            include_dir.display()
        )
    });
    bindings
        .write_to_file(&out_path)
        .expect("Failed to write bindings to OUT_DIR");
    // include! cannot carry inner attributes: strip the ones bindgen emitted
    // at the top of the file so the OUT_DIR copy is includable (#26).
    let generated = std::fs::read_to_string(&out_path)
        .expect("Failed to read back generated bindings from OUT_DIR");
    write_bindings_out(&generated, &out_path);
    println!(
        "cargo:warning=bindgen succeeded — fresh bindings written to OUT_DIR only (src/ untouched)"
    );
}
