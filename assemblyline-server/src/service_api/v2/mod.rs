use std::time::Duration;

pub mod badlist;
pub mod file;
pub mod safelist;
pub mod service;
pub mod token;
pub mod task;

pub const SESSION_TOKEN_SPAN: Duration = Duration::from_mins(15);
