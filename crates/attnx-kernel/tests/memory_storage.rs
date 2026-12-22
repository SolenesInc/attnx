use attnx_kernel::MemoryStorage;
use attnx_storage_tests::CASES;

#[test]
fn memory_passes_every_storage_case() {
    for case in CASES {
        println!("{}", case.name);
        futures::executor::block_on(case.run(&MemoryStorage::default()));
    }
}
