# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A D-Bus message broker implementation in Rust. This is a session bus daemon that accepts connections on a Unix socket and implements the `org.freedesktop.DBus` interface for message routing between clients.

## Build and Test Commands

Requires **nightly Rust** (edition 2024).

```bash
cargo +nightly build              # Build the project
cargo test               # Run all tests
cargo test hello         # Run tests matching "hello"
cargo test -- --nocapture  # Run tests with stdout
cargo run                # Run the broker (listens on /run/user/1000/bus by default)
DBUS_BROKER_SOCKET=/tmp/my-bus cargo run  # Custom socket path
RUST_LOG=debug cargo run # Enable debug logging
```

## Architecture

The broker follows a layered architecture:

### Core Components

**main.rs** - Entry point that creates the Unix socket listener and spawns connection handlers.

**broker.rs** - Central message router (`Broker` struct). Thread-safe via `Arc<BrokerInner>` with `RwLock` for mutable state:
- Connection registry (unique names like `:1.N`)
- Well-known name ownership (e.g., `com.example.Service`)
- Match rules for signal filtering
- Service registry for activation

**connection.rs** - Per-connection handler that:
1. Performs SASL EXTERNAL authentication
2. Creates a `ConnectionHandle` with an mpsc channel for outgoing messages
3. Runs a select loop: reads from socket -> parses messages -> routes via `Broker`; receives from channel -> writes to socket

**protocol.rs** - D-Bus wire protocol implementation:
- `FixedHeader` - 16-byte message header parsing/serialization
- `Message` - Complete message with header fields and body
- `MessageBuilder` - Fluent API for constructing messages
- Header field extraction (`destination()`, `interface()`, `member()`, etc.)
- Body parsing (`read_body_string()`, `read_body_uint32()`, `read_body_string_array()`)

**activation.rs** - Service activation support:
- `ServiceFile` - Parses `.service` files from standard D-Bus directories
- `ServiceRegistry` - Lookup table for activatable services

### Message Flow

1. Client sends D-Bus message over Unix socket
2. `connection.rs` parses wire format into `Message`
3. `Broker::route_message()` examines destination:
   - `org.freedesktop.DBus` -> handles as bus method (Hello, RequestName, etc.)
   - Unique name (`:1.N`) -> routes to that connection
   - Well-known name -> looks up owner, routes to that connection
   - No destination (signal) -> broadcasts to connections with matching rules

### Implemented Bus Methods

- `Hello` - Assigns unique name, emits `NameOwnerChanged`
- `RequestName` / `ReleaseName` - Well-known name ownership
- `GetNameOwner` / `NameHasOwner` / `ListNames` / `ListQueuedOwners`
- `AddMatch` / `RemoveMatch` - Signal subscription filtering
- `GetId` - Bus instance identifier
- `GetConnectionUnixUser` - UID lookup
- `StartServiceByName` - Service activation
- `Introspect` - XML introspection data

### Test Patterns

Tests use `Broker::create_test_connection()` which returns a `ConnectionHandle` and mpsc `Receiver`. Messages are routed via the broker and responses read from the channel. See `tests.rs` for examples of testing bus methods and signal delivery.
