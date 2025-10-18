use solana_pubkey::{pubkey, Pubkey};

pub const POOL_DISCR: [u8; 8] = [241, 154, 109, 4, 17, 177, 109, 188];
pub const PUMPSWAP_SELL_EVENT: [u8; 8] = [62, 47, 55, 10, 165, 3, 220, 42];
pub const PUMPSWAP_BUY_EVENT: [u8; 8] = [103, 244, 82, 31, 44, 245, 119, 119];
pub const PUMP_AMM_PROGRAM: Pubkey = pubkey!("pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA");

pub const PUMP_EVENT_AUTHORITY: Pubkey = pubkey!("GS4CU59F31iL7aR2Q8zVS8DRrcRnXX1yjQ66TqNVQnaR");
pub const WSOL: Pubkey = pubkey!("So11111111111111111111111111111111111111112");
