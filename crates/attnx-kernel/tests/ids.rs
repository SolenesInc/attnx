use attnx_kernel::{Cursor, EntryId, MAX_NUMBER};
use serde_json::json;

#[test]
fn an_id_from_outside_is_a_number_that_every_host_can_hold() {
    let cursor = |after: u64| json!({"after": after, "order": "ascending"});
    assert!(serde_json::from_value::<Cursor>(cursor(MAX_NUMBER)).is_ok());
    assert!(serde_json::from_value::<Cursor>(cursor(MAX_NUMBER + 1)).is_err());
    assert!(serde_json::from_value::<EntryId>(json!(u64::MAX)).is_err());
}
