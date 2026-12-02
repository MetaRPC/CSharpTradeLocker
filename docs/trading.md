# Trading

**Quantities are units, not lots.** One standard lot of EURUSD is 100000 units. Try everything on a demo account first.

The code on this page needs:

```csharp
using MetaRPC.TradeLocker;
using MetaRPC.TradeLocker.Api;
```

## From order to closed position

```csharp
var service = new TradeLockerService(account);
var sugar = new TradeLockerSugar(service);

if ((await service.PositionsAsync("EURUSD")).Count > 0) return;     // see "Accounts that net positions"
var bought = await sugar.BuyMarketAndWaitAsync("EURUSD", 1000m);    // sends, waits, finds the position
if (bought.Position is not { } position || bought.Filled is not { } mine)
{
    if (bought.Command.State != CommandState.Rejected)
        Console.WriteLine("WARNING: no position found, but one may be open. Check your positions at the broker.");
    return;
}
Console.WriteLine($"position {position.Id}, {mine} units from this order");

await service.WaitForResultAsync(await sugar.ProtectAsync(position.Id, stopLoss: 1.05m));
await service.WaitForResultAsync(await sugar.ClearProtectionAsync(position.Id));
await service.WaitForResultAsync(await sugar.CloseAsync(position.Id, mine));    // only what this order bought
var closed = (await service.PositionsAsync()).All(p => p.Id != position.Id);    // be sure
```

`BuyMarketAndWaitAsync` takes a position as yours only by the id the broker gave for this order. Without that id `Position` and `Filled` are null, even if exactly one new position of the right size is there: it can be another trade's. Look at `Candidates` then, and check by hand. If the positions could not be read, `ReadError` is set.

If a step fails after the buy, still try to close once, and tell the person that `position <id> may still be open` until you have seen that it is gone. `Examples/Examples.cs` does this on every way out.

### Accounts that net positions

Some accounts keep one position per symbol. Then your order changes a position that was already there.

* `ExistedBefore` is true when the position was open before the order. **Do not change its stop**, it is not yours.
* `Filled` is what this order added, never more than you ordered. It is null when that cannot be told, for example when the order went against the older position, or when another trade is in it too.
* `OlderChanged` has the ids of older positions that are gone or smaller now. If there are any, it cannot be told what this order did. Do not send it again; look at the account.
* `CloseAsync(id)` without units closes **all** of it, also the older units. Use `CloseAsync(id, mine)` with `if (bought.Filled is { } mine)`. If `Filled` is null, stop and look at the account.
* Simplest: do not buy a symbol that already has a position.

The same in single steps:

```csharp
var command = await sugar.BuyMarketAsync("EURUSD", 1000m);
command = await service.WaitForResultAsync(command);        // asks for up to 45 seconds, never sends again
Console.WriteLine($"{command.State} {command.PositionId} {command.ErrorCode}");
```

TradeLocker accepts a stop loss together with the order: `service.OrderAsync("EURUSD", "buy", "market", 1000m, stopLoss: 1.05m)`.

## What each state means

| State | Meaning | Final? |
| :-- | :-- | :-- |
| `Accepted` | the service has the command and has not sent it yet | no |
| `Dispatching` | it is on its way to the broker | no |
| `Submitted` | the broker took it, the result is not known yet. A limit or stop order stays here until its price is reached | no |
| `Completed` | processing is finished. **This does not mean "fully filled"**: an order can be filled in part or cancelled by the broker. Look at the position and its size | yes |
| `Rejected` | refused, see `ErrorCode`. This is a normal answer, not an exception | yes |
| `ExpiredBeforeDispatch` | never sent to the broker | yes |
| `ExecutionUnknown` | it was sent and nobody knows what happened. Treat it like a lost answer | no |

`WaitForResultAsync` asks until a final state comes. After 45 seconds it returns the last state it saw. That is not a success.
For a limit or stop order it stops after about 4 seconds, once the order id is known. At some brokers such an order settles as `Completed` (it is placed), at others it stays `Submitted`.

!!! note
    TradeLocker answers every accepted trade with `Submitted`, and an order without a position id. Always wait for the result before you use the position.

## If the answer is lost

A trading call is sent **exactly once**. If the connection breaks before the answer arrives, nobody knows yet whether the trade happened. You then get `TradeOutcomeUnknownException`. It keeps `Operation`, `ClientRequestId` and `ConnectionId`:

```csharp
try { await sugar.BuyMarketAsync("EURUSD", 1000m); }
catch (TradeOutcomeUnknownException lost)
{
    var command = await service.ResolveOutcomeAsync(lost);  // only asks, never sends the trade again
    Console.WriteLine(command?.State.ToString() ?? "no record: check your positions");
}
```

* It asks on the connection that sent the trade, also when you have connected again since.
* If you used one request id on several connections and ask only by that id, you get `AMBIGUOUS_REQUEST_ID`. Pass the connection id. The SDK never guesses.
* It keeps asking for up to 45 seconds while the service is away. If it never reaches the service it throws the same exception again.
* `null` means the service has no record of it on that connection. That does not prove that nothing happened. **Check your positions** before you send anything again.
* A command that came back as `ExecutionUnknown` can be passed to `ResolveOutcomeAsync` too.
* If the service refuses to answer (for example `INSUFFICIENT_FUNDS`), you still get `TradeOutcomeUnknownException`, with the reason in `QuestionError`. The question was refused, not the trade.
* Do not send an order again with a new request id. The same request id protects you only on the same connection.

Every `ApiException` of a trading call has `ClientRequestId`. If the code is not `TRADE_OUTCOME_UNKNOWN`, that call traded nothing.

## Stopping

Pass a `CancellationToken`. A stop is never swallowed by a normal return:

| You cancel | You get |
| :-- | :-- |
| `ConnectAsync` | `ConnectStoppedException` with the id; the Connect runs on and Disconnect waits for it |
| a trade before it was sent | `ApiException` `CANCELLED_BEFORE_SENDING`, nothing was traded |
| a trade on its way | `TradeOutcomeUnknownException` |
| `BuyMarketAndWaitAsync` after the order went out | `TradeOutcomeUnknownException` with `Result`, or `TradeStoppedException` with `Result` when everything is known |
| `CloseAllAsync` | `TradeStoppedException`, or `TradeOutcomeUnknownException` when a close was on its way. Both have `Results` |
| `WaitForResultAsync`, `ResolveOutcomeAsync`, any read | `OperationCanceledException` |

Pass the same token to every trade in a loop. A `catch (ApiException)` in a loop must look at the token before it goes on:

```csharp
while (!cancellationToken.IsCancellationRequested)
{
    try { await sugar.CloseAllAsync("EURUSD", cancellationToken); }
    catch (TradeOutcomeUnknownException lost) { Console.WriteLine(lost.Message); }
}
```

Disposing the account object while a helper waits also gives `TradeOutcomeUnknownException`, so no request id is lost.

## Close everything

```csharp
foreach (var r in await sugar.CloseAllAsync("EURUSD"))
    Console.WriteLine(r);
```

You get one result per position: the position id, the request id, and the command or the error. A refused close does not stop it. An unknown outcome does, and the positions after it have `Attempted` false. `IsUnknown` tells you which ones to check.
