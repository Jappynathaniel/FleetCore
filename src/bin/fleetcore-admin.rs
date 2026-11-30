use std::path::PathBuf;

use clap::{Parser, Subcommand};
use fleetcore::{
    product,
    store::{Store, WriteMode},
};

#[derive(Parser)]
struct Config {
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    database_url: String,
    #[arg(long, env = "DATABASE_PASSWORD_FILE")]
    database_password_file: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Issue a new setup code, valid for fifteen minutes.
    SetupCode,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = Config::parse();
    let password = config
        .database_password_file
        .map(std::fs::read_to_string)
        .transpose()?;
    let store = Store::open_with_password(
        &config.database_url,
        password.as_deref(),
        WriteMode::Unnest,
        2,
    )
    .await?;
    match config.command {
        Command::SetupCode => println!("{}", product::issue_setup_code(&store.pool).await?),
    }
    Ok(())
}
