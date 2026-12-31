use redis::cmd;
use redis_test::TestContext;
use std::panic::{AssertUnwindSafe, catch_unwind};

#[test]
fn default_server_stops_during_unwinding() {
    let context = TestContext::default();
    let mut connection = context.connection();
    let result = catch_unwind(AssertUnwindSafe(move || {
        let _context = context;
        panic!("simulate a failed test");
    }));
    assert!(result.is_err());

    let still_running = cmd("PING").query::<String>(&mut connection).is_ok();
    if still_running {
        // Clean up the child even when testing an implementation that leaks it.
        let _ = cmd("SHUTDOWN").arg("NOSAVE").exec(&mut connection);
    }
    println!("server running after panic: {still_running}");
    assert!(!still_running);
}
