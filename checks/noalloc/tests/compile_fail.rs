//! What the types of the device variant refuse at compile time.

/// The compiler lays a diagnostic out differently from release to release, so the snapshots are
/// of stable: the gates that run on it set `RUN_UI_TESTS`.
#[test]
fn a_memory_too_small_to_work_does_not_compile() {
    if std::env::var_os("RUN_UI_TESTS").is_none() {
        return;
    }
    trybuild::TestCases::new().compile_fail("tests/ui/*.rs");
}
