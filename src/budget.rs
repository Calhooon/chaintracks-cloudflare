//! The request budgets: which budget a request draws on, and by what key.

use std::future::Future;

/// One budget per caller address, for every route open to anyone.
pub const CALLER: &str = "CALLER_BUDGET";
/// A second budget per caller address, for ranges, streams and bulk files.
pub const BULK: &str = "BULK_BUDGET";
/// One budget for all callers together, for the read-through above the tip.
pub const READ_THROUGH: &str = "READ_THROUGH_BUDGET";
/// One budget for all the calls that carry no caller address.
pub const SHARED: &str = "SHARED_BUDGET";
/// The one key of a budget its callers share.
pub const ALL: &str = "all";
/// The body of the answer past a budget.
pub const PAST: &str = "";

/// What a request asks for, as far as its budgets go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Read,
    Range,
    Stream,
    File,
    ReadThrough,
}

/// What a budget's binding answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Count {
    Within,
    Past,
    Unbound,
    Failed,
}

/// One count: the budget's binding and the key counted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Draw {
    pub budget: &'static str,
    pub key: String,
}

impl Class {
    pub fn of(_get: bool, _path: &str, _url: &url::Url) -> Option<Class> {
        Some(Class::Read)
    }
}

pub fn caller_key(_address: &str) -> Option<String> {
    None
}

pub fn draws(_class: Class, _address: Option<&str>) -> Vec<Draw> {
    Vec::new()
}

pub async fn within<F, C>(
    _draws: Vec<Draw>,
    _class: Class,
    _count: F,
    _warn: impl FnMut(String),
) -> bool
where
    F: Fn(&'static str, String) -> C,
    C: Future<Output = Count>,
{
    true
}
