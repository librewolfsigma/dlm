//! SQLite (WAL mode) persistence layer for Seaway.

#![forbid(unsafe_code)]

pub mod categories_repo;
pub mod db;
pub mod host_rules_repo;
pub mod jobs_repo;
pub mod queues_repo;
pub mod segments_repo;
pub mod settings_repo;

pub use db::{Storage, StorageError};
pub use host_rules_repo::HostRuleRow;
pub use jobs_repo::{JobFilter, NewJobRow, StoredJob};
pub use queues_repo::QueueRow;
