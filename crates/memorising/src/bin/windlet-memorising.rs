use std::process::ExitCode;
use std::sync::Arc;

use evento_kurrent::KurrentDbRepository;
use windlet_component::{Settings, Telemetry, host, store};

#[tokio::main]
async fn main() -> ExitCode {
    let _telemetry = Telemetry::init("windlet-memorising");
    let settings = match Settings::from_env(&windlet_memorising::DEFAULTS) {
        Ok(settings) => settings,
        Err(why) => {
            tracing::error!("Cannot start: {why}");
            return ExitCode::FAILURE;
        }
    };
    let client = match store::connect(&settings.eventstore_link) {
        Ok(client) => client,
        Err(why) => {
            tracing::error!("Cannot start: {why}");
            return ExitCode::FAILURE;
        }
    };
    tracing::info!("Starting with {settings}");
    let repository =
        Arc::new(KurrentDbRepository::new(settings.event_category.clone(), client).with_concurrency_check());
    let worker = Arc::new(windlet_memorising::worker(&settings.cloud_request_source, repository));
    match host::run(&settings, worker).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(stopped) => {
            tracing::error!("Stopped on a host fault: {stopped}");
            ExitCode::FAILURE
        }
    }
}
