//! GPU node entrypoint: configuration, logging and signal handling only.

use std::process::ExitCode;

use reverse_core::{config::process_env, logging, shutdown};
use reverse_gpu::GpuConfig;

fn main() -> ExitCode {
    logging::init();

    let config = match GpuConfig::from_env(&process_env()) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("reverse-gpu: configuration error: {error}");
            return ExitCode::from(2);
        }
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("reverse-gpu: cannot start the async runtime: {error}");
            return ExitCode::from(1);
        }
    };

    runtime.block_on(async move {
        let (stop, stopped) = shutdown::channel();
        let mut node = tokio::spawn(reverse_gpu::run(config, stopped));
        tokio::select! {
            () = shutdown::wait_for_signal() => {
                tracing::info!("gpu.stopping");
                // Receivers also resolve when the sender drops, so a failed send is harmless.
                let _ = stop.send(true);
            }
            result = &mut node => {
                match result {
                    Ok(Ok(())) => tracing::warn!("gpu.stopped_early"),
                    Ok(Err(error)) => tracing::error!(%error, "gpu.start_failed"),
                    Err(error) => tracing::error!(%error, "gpu.crashed"),
                }
                return ExitCode::from(1);
            }
        }
        match node.await {
            Ok(Ok(())) => ExitCode::SUCCESS,
            Ok(Err(error)) => {
                tracing::error!(%error, "gpu.start_failed");
                ExitCode::from(1)
            }
            Err(error) => {
                tracing::error!(%error, "gpu.crashed");
                ExitCode::from(1)
            }
        }
    })
}
