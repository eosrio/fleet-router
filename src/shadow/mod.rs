//! Non-blocking dual-client SHiP shadow comparator.
//!
//! Compares a reference primary SHiP stream against a candidate shadow SHiP
//! endpoint (such as `antelope-node`) without routing client traffic to the
//! shadow or applying backpressure to production sessions.

#![allow(dead_code)]

pub mod compare;
pub mod report;
