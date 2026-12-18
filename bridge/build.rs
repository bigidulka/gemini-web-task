fn main() {
    let root = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let sm = std::env::var_os("SPIDERMONKEY_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| root.join("vendor/spidermonkey"));

    let mut build = cc::Build::new();
    build
        .cpp(true)
        .std("c++20")
        .flag("-fno-rtti")
        .flag("-fno-exceptions")
        .flag("-Wno-invalid-offsetof")
        .flag("-Wno-attributes")
        .define("STATIC_JS_API", None)
        .define("JS_STANDALONE", None)
        .define("XP_UNIX", None)
        .define("XP_LINUX", None)
        .include(root.join("native"))
        .include(sm.join("include"))
        .file(root.join("native/mozjs.cpp"))
        .file(root.join("native/clock.cpp"))
        .file(root.join("native/mozjs_bridge.cpp"));
    build.compile("mozjs_bridge");

    // jsrust carries its own rust_eh_personality; the vendored copy has it
    // localized so the Rust stdlib's copy wins.
    let patched = root.join("vendor-patched");
    println!("cargo:rustc-link-search=native={}", patched.display());
    println!(
        "cargo:rustc-link-search=native={}",
        sm.join("lib").display()
    );
    println!("cargo:rustc-link-lib=static=js_static");
    println!("cargo:rustc-link-lib=static=jsrust");
    println!("cargo:rustc-link-lib=dylib=stdc++");
    println!("cargo:rustc-link-lib=dylib=m");
    println!("cargo:rustc-link-lib=dylib=dl");
    println!("cargo:rustc-link-lib=dylib=pthread");

    for path in [
        "native/mozjs.cpp",
        "native/clock.cpp",
        "native/mozjs_bridge.cpp",
        "native/mozjs.h",
        "native/clock.h",
        "waa/dom.js",
        "waa/smhost.js",
    ] {
        println!("cargo:rerun-if-changed={}", path);
    }
    println!("cargo:rerun-if-env-changed=SPIDERMONKEY_DIR");
}
