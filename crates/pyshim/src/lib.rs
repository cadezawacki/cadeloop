//! `cadeloop._core` — the PyO3 extension module (L2 bindings).

// StateCell, native handles and FastQueue rely on the GIL for exclusive
// access (gil_boundary). PyO3 0.29 itself refuses a free-threaded 3.13
// build; this refuses the rest (3.14t, outside requires-python too) with
// a message that says why, rather than leaving `gil_used` below as the
// only defence -- which PYTHON_GIL=0 switches off.
#[cfg(Py_GIL_DISABLED)]
compile_error!("cadeloop does not support free-threaded CPython builds yet");

mod accesslog;
mod coreloop;
mod ctxsnap;
mod fastqueue;
mod gil_boundary;
mod handles;
mod http;
mod net;
#[cfg(feature = "rustls")]
mod rustls_tls;
mod taskfast;
mod tls;

use pyo3::prelude::*;

// R-070: mimalloc as the extension's global allocator. Python's own object
// allocator is untouched.
#[cfg(feature = "mimalloc-allocator")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

// PyO3 0.28+ declares a module free-thread safe unless told otherwise; a
// free-threaded interpreter then keeps the GIL off while this module's
// state relies on it. Say so explicitly.
#[pymodule(gil_used = true)]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    ctxsnap::init(m.py())?;
    m.add_class::<coreloop::CoreLoop>()?;
    m.add_class::<handles::Handle>()?;
    m.add_class::<handles::TimerHandle>()?;
    m.add_class::<net::Transport>()?;
    m.add_class::<tls::SslProtocol>()?;
    m.add_class::<tls::SslTransport>()?;
    m.add_class::<fastqueue::FastQueue>()?;
    m.add_class::<http::CompletedAwaitable>()?;
    m.add_class::<http::ValueAwaitable>()?;
    m.add_class::<http::HttpReceive>()?;
    m.add_class::<http::HttpSend>()?;
    m.add_class::<http::AppTask>()?;
    m.add_class::<http::HttpTaskDone>()?;
    #[cfg(feature = "rustls")]
    {
        m.add_class::<rustls_tls::RustlsConfig>()?;
        m.add_function(wrap_pyfunction!(rustls_tls::rustls_server_config, m)?)?;
    }
    m.add("HAS_RUSTLS", cfg!(feature = "rustls"))?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
