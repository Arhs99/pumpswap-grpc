# PumpSwap gRPC

Real-time Solana DEX trading monitor for Pump and Raydium protocols.

## Overview

PumpSwap is a high-performance monitoring tool that tracks trading activity on Solana decentralized exchanges (DEX) in real-time. It uses gRPC streaming to capture and process swap events from Pump and Raydium AMM pools, storing trade data for analysis and publishing updates via Redis.

## Features

- Real-time transaction monitoring via Yellowstone gRPC
- Support for Pump and Raydium DEX protocols
- Redis pub/sub for low-latency event distribution
- PostgreSQL storage for historical trade data
- Efficient connection pooling and async processing
- Dynamic token subscription management via Redis Streams

## Prerequisites

- Rust 1.70 or later
- Redis server
- PostgreSQL database
- Solana RPC endpoint
- Yellowstone gRPC endpoint with authentication

## Installation

```bash
git clone https://github.com/Arhs99/pumpswap-grpc.git
cd pumpswap-grpc
cargo build --release
```

## Configuration

Copy `.env.example` to `.env` and configure:

```bash
cp .env.example .env
```

Required environment variables:

- `SOLANA_RPC_ENDPOINT`: Solana RPC URL
- `GRPC_ENDPOINT`: Yellowstone gRPC endpoint
- `X_TOKEN`: Authentication token for gRPC
- `DATABASE_URL`: PostgreSQL connection string

## Usage

```bash
cargo run --release
```

The application will:
1. Connect to the configured gRPC endpoint
2. Subscribe to token mint updates from Redis
3. Monitor transactions for subscribed tokens
4. Publish trade events to Redis
5. Store trade data in PostgreSQL

## Architecture

The system uses a multi-channel architecture:

- **Fast Path**: Immediate Redis pub/sub for real-time updates
- **Storage Path**: Async PostgreSQL writes for historical data
- **Subscription Management**: Redis Streams for dynamic token tracking

## Database Schema

The application stores trade data with the following key fields:

- Transaction metadata (signature, slot, timestamp)
- Pool information (reserves, fees)
- Trade details (amounts, order type, user)
- Protocol-specific data (Pump vs Raydium)

## Contributing

Contributions are welcome! Please open an issue or submit a pull request.

## License

This project is licensed under the MIT License - see the LICENSE file for details.
