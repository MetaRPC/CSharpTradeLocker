using System.Runtime.InteropServices;
using Grpc.Core;
using MetaRPC.TradeLocker;
using MetaRPC.TradeLocker.Api;

namespace MetaRPC.CSharpTradeLocker.Examples;

/// <summary>
/// Turns Ctrl+C and SIGTERM into a cancelled token, so that the program cleans up. Without this it would end at once and skip its finally blocks.
/// A closed window is different: Windows ends the program about 5 seconds later, whatever it does. So the warnings come first, then the close is sent, and
/// the disconnect when the close is answered or 2 seconds later. (Not both at once: a disconnect can overtake a close that waits behind another trade.
/// The service would then refuse the close.) On a slow link this may not finish; that is what the warnings are for.
/// </summary>
public sealed class Stopper : IDisposable
{
    private readonly CancellationTokenSource _stop = new();
    private readonly List<PosixSignalRegistration> _signals = new();

    /// <summary>What must be cleaned up when there is no time left.</summary>
    public static TradeLockerAccount? Account { get; set; }
    public static Held? Held { get; set; }

    public Stopper()
    {
        foreach (var signal in new[] { PosixSignal.SIGINT, PosixSignal.SIGTERM, PosixSignal.SIGQUIT, PosixSignal.SIGHUP })
            _signals.Add(PosixSignalRegistration.Create(signal, context =>
            {
                context.Cancel = true; // do not end the program: let it clean up
                if (OperatingSystem.IsWindows() && context.Signal is PosixSignal.SIGHUP or PosixSignal.SIGTERM) LastChance();
                else { Say.Line(_stop.IsCancellationRequested ? "Still stopping..." : "Stopping..."); _stop.Cancel(); }
            }));
    }

    /// <summary>The window was closed or Windows shuts down. The program ends when this returns, and after about 5 seconds in any case.</summary>
    private void LastChance()
    {
        Say.Line("Stopping at once.");
        if (Held is { MaybeOpen: true } held) Say.Line(held.Warning); else held = null!;
        foreach (var id in Account?.ConnectionIds ?? Array.Empty<string>()) Say.Line($"WARNING: connection {id} may still be open and billed. Disconnect it later with this id.");
        var close = held?.StartClose(); // first, and only once
        _ = Task.Run(_stop.Cancel);
        var disconnect = Task.Run(async () =>
        {
            if (close != null) await Task.WhenAny(close, Task.Delay(2000));
            if (Account is { } account) await account.DisconnectAllAsync();
        });
        try { if (Task.WaitAll(new[] { close ?? Task.CompletedTask, disconnect }, TimeSpan.FromSeconds(4))) Say.Line("Closed what could be closed. Disconnected."); } catch (AggregateException) { }
    }

    public async Task RunAsync(Func<CancellationToken, Task> example)
    {
        try { await example(_stop.Token); }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { Say.Line("Stopped."); Environment.ExitCode = 130; }
        catch (ApiException e) { Say.Line($"{e.Code}: {e.Message}"); Environment.ExitCode = 1; }
    }

    public void Dispose() { foreach (var s in _signals) s.Dispose(); }
}

/// <summary>The position the trading example holds, or may hold.</summary>
public sealed class Held
{
    private readonly object _gate = new();
    private Task? _closing;
    public volatile bool MaybeOpen;
    public volatile string Id = "";
    /// <summary>Sends the close. Null until it is known which units are ours.</summary>
    public Func<Task>? Close;
    /// <summary>Starts the close, once only: a close is never sent twice. Returns the running one if there is one, and null when it is not known what to close.</summary>
    public Task? StartClose() { lock (_gate) return _closing ??= Close is { } close ? Task.Run(close) : null; }
    /// <summary>The close that was started, or null.</summary>
    public Task? Closing { get { lock (_gate) return _closing; } }
    public string Warning => Id.Length > 0 ? $"WARNING: position {Id} may still be open. Check it at the broker." : "WARNING: a position may be open. Check your positions at the broker.";
}

/// <summary>Prints a line. When the output is gone (a closed pipe, a full disk), the example must still close and disconnect.</summary>
public static class Say
{
    public static void Line(string text) { try { Console.WriteLine(text); } catch (IOException) { } }
}

/// <summary>What all examples share: sign in, let the person choose a demo account, and always disconnect.</summary>
public static class Shared
{
    /// <summary>Creates the client. The two MRPC_ variables are for tests against another server and for people who want a fixed connection id.</summary>
    public static TradeLockerAccount Create(string? apiKey)
    {
        var account = new TradeLockerAccount(apiKey, Environment.GetEnvironmentVariable("MRPC_GRPC_SERVER"), Environment.GetEnvironmentVariable("MRPC_CONNECTION_ID"));
        if (account.IsTrial) Say.Line("No API key: this is a trial. It ends after about 15 minutes. Get a key at https://mrpc.pro/my");
        Stopper.Account = account;
        account.StreamReconnecting += e => Say.Line($"{e.Stream} subscribes again: {e.Reason.Code}");
        return account;
    }

    /// <summary>Signs in, shows the accounts, connects the one the person chose. Returns false when there is nothing to connect.</summary>
    public static async Task<bool> ConnectAsync(TradeLockerAccount account, CancellationToken stop)
    {
        await account.AuthenticateWithPasswordAsync(Need("TRADELOCKER_EMAIL"), Need("TRADELOCKER_PASSWORD"), Need("TRADELOCKER_SERVER"), stop);
        if (account.Accounts.Count == 0) { Say.Line("This sign-in has no accounts."); return false; }
        for (var i = 0; i < account.Accounts.Count; i++)
        {
            var a = account.Accounts[i];
            Say.Line($"{i + 1}) {a.AccountNumber} {a.Name} {a.Currency} {(a.Live ? "LIVE" : "demo")}");
        }
        if (!int.TryParse(await AskAsync("Which account (number)? ", stop), out var n) || n < 1 || n > account.Accounts.Count) { Say.Line("Nothing chosen."); return false; }
        var chosen = account.Accounts[n - 1];
        if (chosen.Live) { Say.Line("That is a live account. The examples work only with demo accounts."); return false; }
        await account.ConnectAsync(chosen.AccountId, null, stop);
        Say.Line("Connected.");
        return true;
    }

    /// <summary>Reads a line, but Ctrl+C does not have to wait for it.</summary>
    public static async Task<string?> AskAsync(string question, CancellationToken stop)
    {
        Console.Write(question);
        return await Task.Run(Console.ReadLine).WaitAsync(stop);
    }

    /// <summary>Ends every connection this run opened, or may have opened. An open connection costs money until it is disconnected.</summary>
    public static async Task DisconnectAsync(TradeLockerAccount account)
    {
        var any = account.ConnectionIds.Count > 0;
        foreach (var id in await account.DisconnectAllAsync())
            Say.Line($"WARNING: connection {id} may still be open and billed. Disconnect it later with this id.");
        if (any) Say.Line(account.ConnectionIds.Count == 0 ? "Disconnected." : "Not everything was disconnected.");
    }

    private static string Need(string name) => Environment.GetEnvironmentVariable(name) is { Length: > 0 } v ? v : throw new InvalidOperationException("Set the environment variable " + name);
}

public static class QuickStart
{
    public static async Task RunAsync(string? apiKey, CancellationToken stop)
    {
        using var account = Shared.Create(apiKey);
        try
        {
            if (!await Shared.ConnectAsync(account, stop)) return;
            var summary = await account.AccountSummaryAsync(stop);
            Say.Line($"balance {summary.Balance?.Value ?? "not available"} {summary.Currency}, equity {summary.Equity?.Value ?? "not available"}");
            var (bid, ask) = await new TradeLockerService(account).QuoteAsync("EURUSD", stop);
            Say.Line($"EURUSD {bid} / {ask}");
        }
        finally { await Shared.DisconnectAsync(account); }
    }
}

public static class Streaming
{
    public static async Task RunAsync(string? apiKey, CancellationToken stop)
    {
        using var account = Shared.Create(apiKey);
        try
        {
            if (!await Shared.ConnectAsync(account, stop)) return;
            var symbol = await new TradeLockerService(account).SymbolAsync("EURUSD", stop);
            using var end = CancellationTokenSource.CreateLinkedTokenSource(stop);
            end.CancelAfter(TimeSpan.FromSeconds(30)); // cancelling ends a stream quietly
            await foreach (var e in account.OnQuotesAsync(new[] { symbol.Id }, end.Token))
                if (e.Quote is { } q) Say.Line($"{q.Bid?.Value} / {q.Ask?.Value}");
        }
        finally { await Shared.DisconnectAsync(account); }
    }
}

/// <summary>Buys the smallest size on a DEMO account, sets a stop loss and closes exactly what it bought.</summary>
public static class Trading
{
    public static async Task RunAsync(string? apiKey, CancellationToken stop)
    {
        using var account = Shared.Create(apiKey);
        // From the moment a position may exist until it is confirmed closed, every way out prints a warning.
        var held = Stopper.Held = new Held();
        try
        {
            if (!await Shared.ConnectAsync(account, stop)) return;
            var service = new TradeLockerService(account);
            var sugar = new TradeLockerSugar(service);
            var symbol = await account.SymbolInfoAsync((await service.SymbolAsync("EURUSD", stop)).Id, stop);
            if (TradeLockerAccount.Dec(symbol.MinQuantity) is not { } units) { Say.Line("The broker does not give the smallest size. Stopped."); return; }
            if ((await service.PositionsAsync("EURUSD", stop)).Count > 0)
            {
                // On an account that nets positions, a new order would change that older position.
                Say.Line("EURUSD already has an open position. This example needs none, so nothing was sent.");
                return;
            }
            if (await Shared.AskAsync($"Buy {units} units of EURUSD on this demo account? Type yes: ", stop) != "yes") { Say.Line("Nothing was sent."); return; }
            stop.ThrowIfCancellationRequested();
            // Waiting for the answer can take minutes. Look again right before the buy.
            if ((await service.PositionsAsync("EURUSD", stop)).Count > 0) { Say.Line("EURUSD has an open position now, so nothing was sent."); return; }

            Bought? bought;
            held.MaybeOpen = true;
            try { bought = Bought.From(await sugar.BuyMarketAndWaitAsync("EURUSD", units, null, stop)); }
            catch (TradeStoppedException e) { bought = Bought.From(e.Result!); }
            catch (TradeOutcomeUnknownException lost) { bought = await FindOutAsync(service, lost, units); }
            catch (ApiException e) { held.MaybeOpen = false; Say.Line($"buy: {e.Code}. Nothing was bought."); return; } // every other code: it was not traded
            Say.Line("buy: " + (bought?.Text ?? "the result is not known"));
            if (bought is null) return;
            if (bought.Command.State is CommandState.Rejected or CommandState.ExpiredBeforeDispatch) { held.MaybeOpen = false; return; }
            if (bought.Position is not { } position) return; // not known to be ours: close nothing, change nothing
            held.Id = position.Id;
            if (bought.Filled is { } units2) held.Close = () => StepAsync("close", service, () => sugar.CloseAsync(position.Id, units2));

            // Never touch the stop of an older position, and protect only while nobody asked us to stop.
            if (!bought.ExistedBefore && !stop.IsCancellationRequested)
                await StepAsync("protect", service, async () =>
                {
                    var bid = (await service.QuoteAsync("EURUSD", stop)).Bid ?? throw new ApiException("NO_PRICE", "no price", StatusCode.Unavailable);
                    return await sugar.ProtectAsync(position.Id, stopLoss: Math.Round(bid * 0.95m, symbol.Digits), ct: stop);
                });
            if (bought.Filled is not { } mine) { Say.Line("It cannot be told which units are from this order, so nothing is closed."); return; }
            // Close once, also when the stop loss was refused or somebody pressed Ctrl+C. No token here: this must still go out.
            await held.StartClose()!;

            for (var i = 0; i < 10 && held.MaybeOpen; i++)
            {
                try
                {
                    var left = (await service.PositionsAsync()).FirstOrDefault(p => p.Id == position.Id);
                    held.MaybeOpen = left != null && !(bought.ExistedBefore && TradeLockerAccount.Dec(left.Quantity) <= TradeLockerAccount.Dec(position.Quantity) - mine);
                }
                catch (ApiException e) { Say.Line("positions: " + e.Code); }
                if (held.MaybeOpen) await Task.Delay(1000);
            }
            if (!held.MaybeOpen) Say.Line("The position is closed.");
        }
        finally
        {
            if (held.MaybeOpen) Say.Line(held.Warning);
            if (held.Closing is { } closing) await Task.WhenAny(closing, Task.Delay(2000)); // a disconnect must not overtake it
            await Shared.DisconnectAsync(account);
        }
    }

    /// <summary>What the example needs to know about the buy.</summary>
    private sealed record Bought(Command Command, Position? Position, bool ExistedBefore, decimal? Filled, string Text)
    {
        public static Bought From(TradeResult r) => new(r.Command, r.Position, r.ExistedBefore, r.Filled, r.ToString());
    }

    /// <summary>The order went out and its result is not known. Asks, and acts only on the position id the command itself has. Never sends the order again.</summary>
    private static async Task<Bought?> FindOutAsync(TradeLockerService service, TradeOutcomeUnknownException lost, decimal units)
    {
        Say.Line($"buy: the result of request {lost.ClientRequestId} is not known yet, asking");
        try
        {
            var command = await service.ResolveOutcomeAsync(lost, TimeSpan.FromSeconds(20));
            if (command is null) return null;
            for (var i = 0; i < 10 && command.PositionId.Length > 0; i++)
            {
                if ((await service.PositionsAsync("EURUSD")).FirstOrDefault(p => p.Id == command.PositionId) is { } ours)
                {
                    var size = TradeLockerAccount.Dec(ours.Quantity);
                    return new Bought(command, ours, false, size <= units ? size : null, $"{command.State}: position {ours.Id}, size {ours.Quantity?.Value}");
                }
                await Task.Delay(1000);
            }
            return new Bought(command, null, false, null, $"{command.State} {command.ErrorCode}: no position that is known to be ours");
        }
        catch (ApiException e) { Say.Line("buy: " + e.Code); return null; }
    }

    /// <summary>Sends one trade and waits for its result. A lost answer is asked about, never sent again. A stop or an error ends only this step.</summary>
    private static async Task StepAsync(string name, TradeLockerService service, Func<Task<Command>> send)
    {
        try
        {
            Command? command;
            try { command = await service.WaitForResultAsync(await send(), TimeSpan.FromSeconds(20)); }
            catch (TradeOutcomeUnknownException lost) { command = await service.ResolveOutcomeAsync(lost, TimeSpan.FromSeconds(20)); }
            Say.Line($"{name}: " + (command is null ? "no record of it" : $"{command.State} {command.ErrorCode}"));
        }
        catch (ApiException e) { Say.Line($"{name}: {e.Code} (request {e.ClientRequestId})"); }
        catch (OperationCanceledException) { Say.Line($"{name}: stopped"); }
    }
}
