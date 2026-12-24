//! HTTP load generation for the `gumo` command-line tool, on top of the [`gumo`] library.

pub mod http;
#[cfg(target_os = "linux")]
mod uring;
