use std::{
   collections::{
      HashMap,
      HashSet,
   },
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
   Platform,
   create_sources,
   meridian_cloud::create_sender,
};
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

fn application_names_by_platform(games: &[GameConfig]) -> HashMap<Platform, HashSet<String>> {
   let mut selections = HashMap::new();
   for game in games {
      for &platform in &game.platforms {
         selections
            .entry(platform)
            .or_insert_with(HashSet::new)
            .insert(game.name.clone());
      }
   }
   selections
}

async fn run_agent(
   database_path: &Path,
   games: &[GameConfig],
   credential_store: FileCredentialStore,
) -> Result<(), String> {
   let engine = SyncEngine::open(
      database_path,
      Arc::new(credential_store),
      application_names_by_platform(games),
      create_sources,
      create_sender,
   )
   .await
   .map_err(|error| error.to_string())?;

   let mut shutdown = Ok(());
   let result = engine
      .run_until(async { shutdown = wait_for_shutdown().await })
      .await;
   shutdown.map_err(|error| format!("Could not listen for a shutdown signal: {error}."))?;
   result.map_err(|error| format!("Agent failed: {error}"))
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

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn each_platform_gets_its_distinct_configured_names() {
      let games = [
         GameConfig {
            name:      String::from("First game"),
            platforms: vec![Platform::Steam, Platform::Steam],
         },
         GameConfig {
            name:      String::from("Second game"),
            platforms: vec![Platform::Steam],
         },
         GameConfig {
            name:      String::from("First game"),
            platforms: vec![Platform::Steam],
         },
         GameConfig {
            name:      String::from("first game"),
            platforms: vec![Platform::Steam],
         },
         GameConfig {
            name:      String::from("Unselected"),
            platforms: vec![],
         },
      ];
      assert_eq!(
         application_names_by_platform(&games),
         HashMap::from([(
            Platform::Steam,
            HashSet::from([
               "First game".into(),
               "Second game".into(),
               "first game".into()
            ])
         )])
      );
      assert!(application_names_by_platform(&[]).is_empty());
   }
}
