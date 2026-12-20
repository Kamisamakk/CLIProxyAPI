# WorkBuddy Rust Bridge

The shipped server lives in src/ and builds with Cargo. The Go wb8 comparison implementation is maintained on codex/workbuddy-next. Python code in bench/ is for measurement and regression testing.

- Run cargo fmt --check, cargo test --locked and cargo clippy --locked --all-targets -- -D warnings before publishing Rust changes.
- Use the loopback mock for failure injection. Keep mock and production targets separate.
- Do not commit credentials, user conversations or raw request logs. Keep public benchmark data aggregate or limited to anonymized synthetic samples.
- Retain the default service tier, caller and session isolation, and validation before releasing tools.
