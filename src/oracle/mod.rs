#![forbid(unsafe_code)]

pub mod chainlink;
pub mod jupiter;
pub mod multi_source;
pub mod pyth;
pub mod token_registry;
pub mod types;

// PUBLIC CLEAN API:
pub use jupiter::JupiterOracle;
pub use multi_source::MultiSourceOracle;
pub use pyth::PythOracle;
pub use token_registry::{TokenMetadata, TokenRegistry};
pub use types::{AsyncPriceOracle, PriceError, PriceOracle};
