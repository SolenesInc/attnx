use std::rc::Rc;

use attnx_kernel::{Sql, SqlValue, StorageError};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use worker::wasm_bindgen::prelude::wasm_bindgen;
use worker::wasm_bindgen::{JsCast, JsValue};
use worker::{SqlStorage, SqlStorageValue, State, Storage, wasm_bindgen};

#[wasm_bindgen]
extern "C" {
    type Transactions;

    #[wasm_bindgen(method, catch, js_name = transactionSync)]
    fn transaction_sync(
        this: &Transactions,
        work: &mut dyn FnMut() -> Result<(), JsValue>,
    ) -> Result<JsValue, JsValue>;
}

/// The SQLite database of a Durable Object.
#[derive(Clone)]
pub struct ObjectSql {
    sql: SqlStorage,
    storage: Rc<Storage>,
    transactions: Rc<Transactions>,
}

impl ObjectSql {
    pub fn of(state: State) -> Self {
        let storage = state.storage();
        let transactions: JsValue = state
            ._inner()
            .storage()
            .expect("a Durable Object has storage")
            .into();
        ObjectSql {
            sql: storage.sql(),
            storage: Rc::new(storage),
            transactions: Rc::new(transactions.unchecked_into()),
        }
    }
}

impl Sql for ObjectSql {
    fn query(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, StorageError> {
        let bound: Vec<SqlStorageValue> = values.iter().map(bound).collect();
        let rows = self
            .sql
            .exec(sql, bound)
            .map_err(|error| StorageError::Failed(error.to_string()))?;
        rows.raw()
            .map(|row| {
                let row = row.map_err(|error| StorageError::Failed(error.to_string()))?;
                row.into_iter()
                    .map(|value| read(value).map_err(StorageError::Failed))
                    .collect()
            })
            .collect()
    }

    fn transaction(
        &self,
        work: &mut dyn FnMut() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let mut work = || work().map_err(|error| JsValue::from_str(&error.to_string()));
        self.transactions
            .transaction_sync(&mut work)
            .map(|_| ())
            .map_err(|error| {
                StorageError::Failed(error.as_string().unwrap_or_else(|| format!("{error:?}")))
            })
    }

    fn sync(&self) -> LocalBoxFuture<'_, Result<(), StorageError>> {
        async {
            self.storage
                .sync()
                .await
                .map_err(|error| StorageError::Failed(error.to_string()))
        }
        .boxed_local()
    }
}

fn bound(value: &SqlValue) -> SqlStorageValue {
    match value {
        SqlValue::Null => SqlStorageValue::Null,
        SqlValue::Integer(number) => SqlStorageValue::Integer(*number),
        SqlValue::Text(text) => SqlStorageValue::String(text.clone()),
    }
}

/// Every number arrives as a double, and one above JavaScript's safe range as a `Float`.
fn read(value: SqlStorageValue) -> Result<SqlValue, String> {
    Ok(match value {
        SqlStorageValue::Null => SqlValue::Null,
        SqlStorageValue::Integer(number) => SqlValue::Integer(number),
        SqlStorageValue::Float(number) => SqlValue::Integer(number as i64),
        SqlStorageValue::String(text) => SqlValue::Text(text),
        other => return Err(format!("the schema has no column for {other:?}")),
    })
}
