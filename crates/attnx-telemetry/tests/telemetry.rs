use attnx_telemetry::Telemetry;

#[test]
fn no_event_is_built_when_nobody_listens() {
    Telemetry::default().emit(|| unreachable!());
}
