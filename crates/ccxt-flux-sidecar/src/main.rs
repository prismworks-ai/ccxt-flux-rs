#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ccxt_flux_sidecar::run().await
}
