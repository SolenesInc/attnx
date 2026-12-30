//! Every storage of an attnx session passes these cases. They follow pi-durable's storage
//! conformance list at `f41a711`. Two of its cases are left out, because Rust rules out what they
//! test: a caller that changes a record after it was stored or read ("detaches retained writes and
//! every returned record"), and a JSON key that reaches an object's prototype ("detaches
//! prototype-like JSON keys without changing object prototypes").

mod commits;
mod documents;
#[cfg(not(target_arch = "wasm32"))]
pub mod file;
mod probe;
mod records;
mod sql;

use attnx_kernel::Storage;
use futures::future::LocalBoxFuture;

#[cfg(not(target_arch = "wasm32"))]
pub use file::{FileHost, check_file_storage};
pub use sql::check_sql;

pub struct Case {
    pub name: &'static str,
    run: for<'a> fn(&'a dyn Storage) -> LocalBoxFuture<'a, ()>,
}

impl Case {
    /// Runs on a new, empty storage and panics when the storage breaks the case.
    pub async fn run(&self, storage: &dyn Storage) {
        (self.run)(storage).await;
    }
}

macro_rules! cases {
    ($($module:ident::$case:ident),+ $(,)?) => {
        &[$(Case {
            name: stringify!($case),
            run: |storage| Box::pin($module::$case(probe::Probe(storage))),
        }),+]
    };
}

pub const CASES: &[Case] = cases![
    commits::the_root_conversation_has_id_1_and_is_written_once,
    commits::a_refused_commit_stores_nothing_and_the_storage_goes_on,
    commits::a_batch_that_writes_many_kinds_of_record_is_atomic,
    commits::batches_are_stored_in_order_each_checked_against_the_ones_before,
    commits::the_first_refusal_keeps_the_batches_before_it_and_none_after,
    commits::a_batch_that_is_wrong_in_itself_is_refused_like_any_other,
    commits::a_copy_reads_what_the_batches_before_it_left,
    commits::every_kind_of_record_shares_one_id_space,
    commits::session_initialized_starts_false_and_turns_true_on_committed_conversation,
    commits::concurrent_reads_and_writes,
    commits::pruning_deletes_leaves_keeps_forked_ancestors_whole_and_cascades,
    commits::a_closed_storage_answers_nothing,
    records::a_value_is_read_as_it_was_written,
    records::entries_are_ordered_by_id_not_by_commit,
    records::an_entry_scan_goes_on_below_its_last_item_after_a_new_commit,
    records::conversations_are_paged_in_id_order,
    records::conversations_are_found_by_their_owner,
    records::a_fork_shows_each_ancestor_up_to_its_fork_point,
    records::a_cursor_keeps_the_order_of_its_scan,
    records::a_task_is_replaced_whole_and_found_by_its_state,
    records::waiting_and_completing_tasks_are_found_by_status,
    records::a_sleeping_task_is_found_until_it_wakes,
    records::signals_waits_and_wakes_are_stored_whole,
    records::a_request_id_belongs_to_one_conversation,
    records::a_passive_write_goes_from_queued_to_its_end,
    records::a_continue_has_no_entry,
    documents::a_rewindable_document_is_read_at_any_point_of_its_life,
    documents::a_long_run_of_changes_replays_over_a_replaced_root,
    documents::a_copy_does_not_follow_its_source,
    documents::a_new_version_needs_a_base_and_a_latest_document_has_no_past,
    documents::documents_are_found_by_address_and_by_scope,
    documents::one_address_has_one_current_document,
    documents::one_document_is_created_or_changed_in_a_batch_not_both,
    documents::a_refused_document_undoes_the_records_of_its_batch,
];
