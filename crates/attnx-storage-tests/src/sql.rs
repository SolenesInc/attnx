use attnx_kernel::{Sql, SqlValue, StorageError};

/// Panics when the SQL of a host does not keep what `Sql` promises. The storage cases cannot tell,
/// because a storage checks a batch before it writes any of it. Runs on a new, empty database.
pub fn check_sql(sql: &dyn Sql) {
    let run = |statement: &str| sql.query(statement, &[]);
    let insert = |number: i64, text: SqlValue| {
        let values = [SqlValue::Integer(number), text];
        sql.query("INSERT INTO checked (number, text) VALUES (?, ?)", &values)
            .map(|_| ())
    };
    run("CREATE TABLE checked (number INTEGER, text TEXT)").unwrap();

    let failed = sql.transaction(&mut || {
        insert(1, SqlValue::Null)?;
        Err(StorageError::Failed("stop".into()))
    });
    assert!(failed.unwrap_err().to_string().contains("stop"));
    assert_eq!(
        run("SELECT number FROM checked").unwrap(),
        Vec::<Vec<_>>::new()
    );

    let refused = sql.transaction(&mut || {
        insert(1, SqlValue::Null)?;
        run("INSERT INTO nowhere VALUES (1)").map(|_| ())
    });
    refused.unwrap_err();
    assert_eq!(
        run("SELECT number FROM checked").unwrap(),
        Vec::<Vec<_>>::new()
    );

    let largest = 1 << 53;
    sql.transaction(&mut || {
        insert(largest, SqlValue::Text("é\n🙂".into()))?;
        insert(0, SqlValue::Null)
    })
    .unwrap();
    assert_eq!(
        run("SELECT number, text FROM checked ORDER BY number").unwrap(),
        [
            [SqlValue::Integer(0), SqlValue::Null],
            [SqlValue::Integer(largest), SqlValue::Text("é\n🙂".into())],
        ]
    );
}
