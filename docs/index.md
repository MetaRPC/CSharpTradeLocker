# CSharpTradeLocker

C# SDK for the MetaRPC TradeLocker API. **Demo accounts only for now.**

!!! warning "An open connection costs money"
    With an API key, a connection is billed from `ConnectAsync` until `DisconnectAsync`. The first hour is the minimum.
    Closing your program or disposing the object does **not** stop it. Call `DisconnectAllAsync` in a `finally` block.

Start with [Sign in](sign-in.md), then read [Trading](trading.md) before you send an order.

| Class | Use it for |
| :-- | :-- |
| `TradeLockerAccount` | every API call, one method each |
| `TradeLockerService` | plain decimals, symbol names, waiting for a result |
| `TradeLockerSugar` | one-line trading |
