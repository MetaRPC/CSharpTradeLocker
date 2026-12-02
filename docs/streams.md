# Streams

The code on this page needs:

```csharp
using MetaRPC.TradeLocker;
using MetaRPC.TradeLocker.Api;
```

```csharp
await foreach (var e in account.OnQuotesAsync(new[] { symbolId }, cancellationToken))
    Console.WriteLine($"{e.Quote?.Bid?.Value} / {e.Quote?.Ask?.Value}");
```

| Stream | Events |
| :-- | :-- |
| `OnQuotesAsync` | prices of 1 to 20 symbols |
| `OnTradeAsync` | the full list of positions and orders, on every change **and again and again while nothing changes** (about 10 times a second on TradeLocker, about once a second on cTrader). Compare it with the previous list to find what changed |
| `OnAccountAsync` | account figures, at least once a second |

## When the connection breaks

Streams subscribe again by themselves:

* when the service is away, being updated, or the link breaks (codes such as `Unavailable`, `STREAM_ENDED`)
* when the service asks for it: `RATE_LIMITED`, `AUTHORITY_BUSY`, `ResourceExhausted`, `TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE`, `ACCOUNT_RESYNCHRONIZATION_REQUIRED`
* when no event comes for 45 seconds (`STREAM_SILENT`, see `StreamSilence`)

The wait between tries grows from 0.5 to 10 seconds and starts over after an event. Sequence numbers then start again. Any other error ends the stream with `ApiException`.

```csharp
account.StreamReconnecting += e => Console.WriteLine($"{e.Stream}: {e.Reason.Code}");
```

The handler runs on a background thread, not on your UI thread and not in your loop. An exception it throws is ignored.

## When your loop is slow

A background reader takes the events from the network, so your loop always gets the newest: the newest list on `OnTradeAsync` and `OnAccountAsync`, and the newest price of each symbol on `OnQuotesAsync`. Events in between are dropped, so `Sequence` can have gaps. `TimestampMs` says how old an event is.

## Which connection

A stream belongs to the connection that was current when you started it. If you connect another account, the stream stays on the first one. When that connection is closed, the stream ends with `TERMINAL_INSTANCE_NOT_FOUND`. When its id is used again for another account, the stream ends with `CONNECTION_REUSED`.

## Ending a stream

Cancel the token: the loop ends quietly. If you dispose the account object instead, the loop ends with `CLIENT_CLOSED`.
