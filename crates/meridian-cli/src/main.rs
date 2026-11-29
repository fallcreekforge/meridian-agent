#[cfg(unix)]
use std::os::unix::fs::{
   OpenOptionsExt as _,
   PermissionsExt as _,
};
use std::{
   fs,
   io,
   path::{
      Path,
      PathBuf,
   },
   process::ExitCode,
   sync::Arc,
};

use clap::{
   Parser,
   Subcommand,
};
use meridian_credential_store::FileCredentialStore;
use meridian_platform::{
   MeridianClient,
   MeridianSender,
   create_sources,
};
use meridian_store::Outbox;
use meridian_sync::SyncEngine;
use meridian_utils::config_file::load_json_file;
use tokio::{
   runtime::Runtime,
   signal,
};

mod config;
use self::config::{
   Config,
   GameConfig,
   default_config_path,
};

#[expect(clippy::doc_paragraphs_missing_punctuation)]
/// Meridian Agent commands.
///
/// # Usage
///
/// `meridian <COMMAND> [OPTIONS]`
///
/// Subcommands are `status` and `agent`. Each command
/// accepts `-c, --config <CONFIG>` to specify a configuration file.
#[derive(Debug, Parser)]
#[command(name = "meridian", version, about)]
struct Cli {
   #[command(subcommand)]
   command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
   /// Checks local configuration and credential loading.
   Status {
      #[arg(short = 'c', long)]
      config: Option<PathBuf>,
   },
   /// Background synchronization command.
   Agent {
      #[arg(short = 'c', long)]
      config: Option<PathBuf>,
   },
}

fn main() -> ExitCode {
   // Version flags exit before configuration is loaded.
   let Some(cmd) = Cli::parse().command else {
      return ExitCode::SUCCESS;
   };

   tracing_subscriber::fmt()
      .without_time()
      .with_target(false)
      .with_writer(io::stderr)
      .init();

   match run_command(&cmd) {
      Ok(()) => ExitCode::SUCCESS,
      Err(error) => {
         tracing::error!("{error}");
         ExitCode::FAILURE
      },
   }
}

fn run_command(cmd: &Command) -> Result<(), String> {
   let config_file_path = match cmd {
      &Command::Status { ref config } | &Command::Agent { ref config } => config,
   };

   let default_config_file_path = default_config_path();
   let config_file_path = config_file_path
      .as_deref()
      .or(default_config_file_path.as_deref())
      .ok_or("No default configuration location is available. To specify one, use --config.")?;
   let config = load_json_file::<Config>(config_file_path)
      .map_err(|error| format!("Could not load configuration: {error}."))?;
   let database_path = config.resolve_database_path(config_file_path)?;
   let credential_store = FileCredentialStore::load_from_file(config.credentials_file)
      .map_err(|error| format!("Could not load credentials: {error}."))?;

   match *cmd {
      Command::Status { .. } => {
         println!("Configuration and credentials loaded successfully.");
         println!("Database path: {}", database_path.display());
         Ok(())
      },
      Command::Agent { .. } => {
         Runtime::new()
            .map_err(|error| format!("Could not start the agent runtime: {error}."))?
            .block_on(run_agent(&database_path, &config.games, credential_store))
      },
   }
}

struct UnavailableMeridianClient;

impl MeridianClient for UnavailableMeridianClient {}

async fn run_agent(
   database_path: &Path,
   games: &[GameConfig],
   credential_store: FileCredentialStore,
) -> Result<(), String> {
   prepare_database(database_path).map_err(|error| {
      format!(
         "Could not prepare database {}: {error}.",
         database_path.display()
      )
   })?;
   let outbox = Outbox::open(database_path).await.map_err(|error| {
      format!(
         "Could not open database {}: {error}",
         database_path.display()
      )
   })?;

   let selected_platforms = games.iter().flat_map(|game| game.platforms.iter().copied());
   let producers = create_sources(selected_platforms, &outbox)
      .map_err(|error| format!("Could not create sources: {error}"))?;
   let sender = MeridianSender::builder()
      .client(Box::new(UnavailableMeridianClient))
      .dispatch(outbox.dispatch_handler())
      .build();
   let engine = SyncEngine::builder()
      .credential_store(Arc::new(credential_store))
      .outbox(outbox)
      .producers(producers)
      .sender(Box::new(sender))
      .build();

   let mut shutdown = Ok(());
   let result = engine
      .run_until(async { shutdown = wait_for_shutdown().await })
      .await;
   shutdown.map_err(|error| format!("Could not listen for a shutdown signal: {error}."))?;
   result.map_err(|error| format!("Agent failed: {error}"))
}

fn prepare_database(path: &Path) -> io::Result<()> {
   if let Some(parent) = path.parent() {
      fs::create_dir_all(parent)?;
   }
   let mut options = fs::File::options();
   options.write(true).create(true).truncate(false);
   #[cfg(unix)]
   {
      let database = options.mode(0o600).open(path)?;
      if database.metadata()?.permissions().mode() & 0o077 != 0 {
         return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "database permissions must deny access to group and others (use chmod 600)",
         ));
      }
   }
   #[cfg(not(unix))]
   options.open(path)?;
   Ok(())
}

async fn wait_for_shutdown() -> io::Result<()> {
   #[cfg(unix)]
   {
      let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
      tokio::select! {
         result = signal::ctrl_c() => result,
         _ = terminate.recv() => Ok(()),
      }
   }
   #[cfg(not(unix))]
   signal::ctrl_c().await
}
