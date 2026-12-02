# Sign in

The code on this page needs:

```csharp
using MetaRPC.TradeLocker;
using MetaRPC.TradeLocker.Api;
```

!!! warning "An open connection costs money"
    With an API key, a connection is billed from `ConnectAsync` until `DisconnectAsync`. The first hour is the minimum.
    Closing your program or disposing the object does **not** stop it. Call `DisconnectAllAsync` in a `finally` block.

Get an API key at [mrpc.pro/my](https://mrpc.pro/my). Pass it to the constructor or set `MRPC_API_KEY`.

```csharp
using var account = new TradeLockerAccount();
await account.AuthenticateWithPasswordAsync(email, password, server);
```

## Choose an account and connect

Show the list and let the person choose. It can be empty.

```csharp
for (var i = 0; i < account.Accounts.Count; i++)
    Console.WriteLine($"{i + 1}) {account.Accounts[i].AccountNumber} {account.Accounts[i].Name} {(account.Accounts[i].Live ? "LIVE" : "demo")}");
var chosen = account.Accounts[int.Parse(Console.ReadLine()!) - 1];
if (chosen.Live) return;                                // demo accounts only
try
{
    await account.ConnectAsync(chosen.AccountId);
    // ... your work ...
}
finally
{
    foreach (var id in await account.DisconnectAllAsync())
        Console.WriteLine($"WARNING: connection {id} may still be open and billed.");
}
```

Your positions and orders stay at the broker when you disconnect.

`DisconnectAllAsync` tries every connection, treats one that is already gone as closed, goes on after an error, and returns the ids that could not be closed. `DisconnectAsync` and `DisconnectAllAsync` take no cancellation token, so they also work after you cancelled everything else. They first wait for a Connect that is still on its way (at most `CallTimeout`), then give up after 10 seconds.

Cancelling `ConnectAsync` only ends your wait. The call itself runs on, so a Disconnect cannot overtake it. After a Connect without a clear answer, "not found" counts as closed only when it stays that way for 5 seconds.

**Ctrl+C and SIGTERM:** without a handler, .NET ends the program at once and skips `finally`. Use `Console.CancelKeyPress` or `PosixSignalRegistration`, cancel a token, and let the program run to its end. `Examples/Examples.cs` has a ready class (`Stopper`). After a closed window Windows gives a program only about 5 seconds. An error that nobody catches on another thread, `Environment.FailFast` and killing the process also skip `finally`.

To come back later without signing in again, save `account.GrantId` and call `ConnectAsync(accountId, grantId)`.

## Several connections

* Connecting again does **not** close the earlier connection. `ConnectionIds` lists every connection this object opened and has not closed. `DisconnectAsync(id)` closes one of them.
* Each call, stream and helper stays on the connection that was current when it started.
* If the answer to `ConnectAsync` is lost, the id it tried stays in `ConnectionIds`, because the connection may be open. Call `ConnectAsync` again for the same account: the SDK sends the same id, so no second connection is opened. (A trial always gets a new id.) The exception has the id in `ConnectionId`.
* To get the same connection id on every run, pass a GUID to the constructor. This needs an API key. After a restart, `ConnectByTokenAsync` takes that connection up again, and `DisconnectAllAsync` closes it.
* The same GUID can be used for another account after a disconnect. Then the symbol list is read again, and streams or helpers that were started for the old account end with `CONNECTION_REUSED`.
* Treat a connection id like a password.
* The spelling of a GUID does not matter: upper case and no dashes mean the same connection.

## What is hidden in logs

`ToString()`, `System.Text.Json` and `Newtonsoft.Json` never show the API key, passwords, tokens, the grant or a whole connection id, for all objects of this SDK. These can still show them:

* Serilog's `{@...}` and other tools that read every public property. Do not log these objects that way; use `{...}` without `@`.
* Protobuf's own `JsonFormatter`, and reading a property such as `Id`, `GrantId` or `ConnectionId` yourself.

## Trial

Without a key you get a trial: `account.IsTrial` is true.

* It ends after about 15 minutes. One sign-in can have 3 connections. Starts per broker account and day are limited.
* The service chooses the connection id. A GUID you pass is ignored.
* The connection id and the sign-in address are the only secrets of a trial. Keep them private.
* Never trade unattended with a trial: when it ends, your program can no longer manage its positions.
