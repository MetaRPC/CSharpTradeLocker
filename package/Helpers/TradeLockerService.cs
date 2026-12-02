using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Grpc.Core;
using MetaRPC.TradeLocker.Api;

namespace MetaRPC.TradeLocker
{
    /// <summary>Middle layer: plain decimals and symbol names instead of raw messages. Each method stays on the connection that was current when you called it.</summary>
    public sealed class TradeLockerService
    {
        /// <summary>How long the waiting helpers ask by default. The service itself works on a trade for up to 30 seconds.</summary>
        public static readonly TimeSpan DefaultWait = TimeSpan.FromSeconds(45);

        /// <summary>The low-level account.</summary>
        public TradeLockerAccount Account { get; }
        /// <summary>Creates the service.</summary>
        public TradeLockerService(TradeLockerAccount account) => Account = account ?? throw new ArgumentNullException(nameof(account));

        // ---------------------------------------------------------------- account and prices

        /// <summary>Account balance, or null when not available.</summary>
        public async Task<decimal?> BalanceAsync(CancellationToken ct = default) => TradeLockerAccount.Dec((await Account.AccountSummaryAsync(ct).ConfigureAwait(false)).Balance);
        /// <summary>Account equity, or null when not available.</summary>
        public async Task<decimal?> EquityAsync(CancellationToken ct = default) => TradeLockerAccount.Dec((await Account.AccountSummaryAsync(ct).ConfigureAwait(false)).Equity);

        /// <summary>
        /// Finds an instrument by name (for example EURUSD) or id. A name in exact case wins, then a name that matches in any case when there is
        /// only one, then an id. Several possible names give SYMBOL_AMBIGUOUS. The list is read once per connection.
        /// </summary>
        public Task<Instrument> SymbolAsync(string nameOrId, CancellationToken ct = default) => SymbolAsync(nameOrId, Account.Current, ct);

        /// <summary>Finds an instrument by its exact id.</summary>
        public Task<Instrument> SymbolByIdAsync(string id, CancellationToken ct = default)
        {
            return Find(id, Account.Current, all => all.FirstOrDefault(i => i.Id == id), ct);
        }

        private Task<Instrument> SymbolAsync(string nameOrId, Link link, CancellationToken ct) =>
            Find(nameOrId, link, all => Single(all, nameOrId, StringComparison.Ordinal) ?? Single(all, nameOrId, StringComparison.OrdinalIgnoreCase) ?? all.FirstOrDefault(i => i.Id == nameOrId), ct);

        private static Instrument? Single(IReadOnlyList<Instrument> all, string name, StringComparison how)
        {
            var found = all.Where(i => string.Equals(i.Name, name, how)).ToList();
            if (found.Count > 1) throw new ApiException("SYMBOL_AMBIGUOUS", "SYMBOL_AMBIGUOUS: " + name + " could be " + string.Join(", ", found.Select(i => i.Name + " (id " + i.Id + ")")), StatusCode.FailedPrecondition);
            return found.Count == 1 ? found[0] : null;
        }

        private async Task<Instrument> Find(string what, Link link, Func<IReadOnlyList<Instrument>, Instrument?> pick, CancellationToken ct)
        {
            if (!string.IsNullOrEmpty(what))
            {
                if (link.Problem() is { } problem) throw problem; // the list would be another account's
                IReadOnlyList<Instrument>? known;
                lock (link.Slot.Gate) known = link.Slot.Symbols;
                if (known != null && pick(known) is { } kept) return kept;
                if (pick(await Load(link, ct).ConfigureAwait(false)) is { } fresh) return fresh; // also the second look when the kept list does not have it
            }
            throw new ApiException("SYMBOL_NOT_FOUND", "SYMBOL_NOT_FOUND: " + what, StatusCode.NotFound, null, "", "", link.Id);
        }

        /// <summary>Reads the list and keeps it for this connection until the next Connect or Disconnect of it.</summary>
        private async Task<IReadOnlyList<Instrument>> Load(Link link, CancellationToken ct)
        {
            for (var attempt = 1; ; attempt++)
            {
                int version;
                lock (link.Slot.Gate) version = link.Slot.Version;
                IReadOnlyList<Instrument> all = (await Account.SymbolsAsync(link, ct).ConfigureAwait(false)).Instruments;
                if (link.Problem() is { } problem) throw problem;
                if (all.Count > 0)
                {
                    lock (link.Slot.Gate) if (link.Slot.Version == version) link.Slot.Symbols = all;
                    return all;
                }
                if (attempt == 2) return all; // an empty list is never kept
            }
        }

        /// <summary>Bid and ask of a symbol.</summary>
        public async Task<(decimal? Bid, decimal? Ask)> QuoteAsync(string symbol, CancellationToken ct = default)
        {
            var link = Account.Current;
            var q = await Account.QuoteAsync((await SymbolAsync(symbol, link, ct).ConfigureAwait(false)).Id, link, ct).ConfigureAwait(false);
            return (TradeLockerAccount.Dec(q.Bid), TradeLockerAccount.Dec(q.Ask));
        }

        /// <summary>Deals of a time range (at most 31 days). <paramref name="limit"/> is 1 to 1000. When HasMore is true there are more deals: ask for a smaller range.</summary>
        /// <remarks>TradeLocker usually returns only the current broker session. Check Coverage: CURRENT_PROVIDER_SESSION or REQUESTED_INTERVAL.</remarks>
        public Task<HistoryReply> HistoryAsync(DateTimeOffset from, DateTimeOffset to, int limit = 1000, CancellationToken ct = default) => Account.HistoryAsync(Range(from, to, limit), ct);

        /// <summary>Price bars of a time range (at most 31 days). Periods: M1 M5 M15 M30 H1 H4 D1 W1 MN1. <paramref name="limit"/> is 1 to 1000. Check HasMore.</summary>
        public async Task<BarsReply> BarsAsync(string symbol, string period, DateTimeOffset from, DateTimeOffset to, int limit = 1000, CancellationToken ct = default)
        {
            var link = Account.Current;
            if (Array.IndexOf(Periods, period) < 0) throw new ArgumentException("period must be one of " + string.Join(" ", Periods), nameof(period));
            var range = Range(from, to, limit);
            var id = (await SymbolAsync(symbol, link, ct).ConfigureAwait(false)).Id;
            return await Account.BarsAsync(new BarsRequest { SymbolId = id, Period = period, FromMs = range.FromMs, ToMs = range.ToMs, Limit = limit }, link, ct).ConfigureAwait(false);
        }

        private static readonly string[] Periods = { "M1", "M5", "M15", "M30", "H1", "H4", "D1", "W1", "MN1" };

        private static HistoryRequest Range(DateTimeOffset from, DateTimeOffset to, int limit)
        {
            if (to <= from || to - from > TimeSpan.FromDays(31)) throw new ArgumentException("the time range must be positive and at most 31 days");
            if (limit < 1 || limit > 1000) throw new ArgumentOutOfRangeException(nameof(limit), "limit must be 1 to 1000");
            return new HistoryRequest { FromMs = from.ToUnixTimeMilliseconds(), ToMs = to.ToUnixTimeMilliseconds(), Limit = limit };
        }

        /// <summary>Open positions, all or of one symbol.</summary>
        public Task<IReadOnlyList<Position>> PositionsAsync(string? symbol = null, CancellationToken ct = default) => PositionsAsync(symbol, Account.Current, ct);

        internal async Task<IReadOnlyList<Position>> PositionsAsync(string? symbol, Link link, CancellationToken ct)
        {
            var id = symbol is null ? null : (await SymbolAsync(symbol, link, ct).ConfigureAwait(false)).Id;
            var all = (await Account.OpenedOrdersAsync(link, ct).ConfigureAwait(false)).Positions;
            return all.Where(p => id is null || p.SymbolId == id).ToList();
        }

        // ---------------------------------------------------------------- orders

        /// <summary>Places an order. <paramref name="quantity"/> is in UNITS. Sent exactly once, on the connection that is current now.</summary>
        public async Task<Command> OrderAsync(string symbol, string side, string type, decimal quantity, decimal? price = null, decimal? stopLoss = null, decimal? takeProfit = null,
            string? clientRequestId = null, CancellationToken ct = default)
        {
            var link = Account.Current;
            var request = Order(side, type, quantity, price, stopLoss, takeProfit, clientRequestId);
            request.SymbolId = (await Before(request, link, () => SymbolAsync(symbol, link, ct)).ConfigureAwait(false)).Id;
            return await Account.OrderSendAsync(request, link, ct).ConfigureAwait(false);
        }

        /// <summary>
        /// Sends a market order, waits for its result and finds its position by the id the broker gave. A position without that id is never taken as yours.
        /// The command alone is not enough: COMPLETED means "processing
        /// finished", not "fully filled". Look at <see cref="TradeResult.Position"/>, <see cref="TradeResult.Size"/> and <see cref="TradeResult.Filled"/>.
        /// If the answer is lost it asks what happened and never sends the order again. When nobody knows, when you cancel, or when the account object
        /// is disposed after the order was sent, it throws <see cref="TradeOutcomeUnknownException"/> with everything it knew in Result.
        /// </summary>
        public async Task<TradeResult> MarketAndWaitAsync(string symbol, string side, decimal quantity, string? clientRequestId = null, TimeSpan? timeout = null, CancellationToken ct = default)
        {
            var link = Account.Current;
            if (timeout is { } given) TradeLockerAccount.CheckTime(given, nameof(timeout), true);
            var request = Order(side, "market", quantity, null, null, null, clientRequestId);
            var before = await Before(request, link, async () =>
            {
                request.SymbolId = (await SymbolAsync(symbol, link, ct).ConfigureAwait(false)).Id;
                return (await Account.OpenedOrdersAsync(link, ct).ConfigureAwait(false)).Positions.Where(p => p.SymbolId == request.SymbolId).ToLookup(p => p.Id, p => (p.Side, TradeLockerAccount.Dec(p.Quantity)));
            }).ConfigureAwait(false);
            Command command;
            try { command = await Account.OrderSendAsync(request, link, ct).ConfigureAwait(false); }
            catch (TradeOutcomeUnknownException lost)
            {
                Command? found = null;
                try { found = await ResolveOutcomeAsync(lost, timeout, ct).ConfigureAwait(false); }
                catch (Exception) when (lost != null) { }
                if (found is null) throw; // the first exception: it has the request id
                command = found;
            }
            // The order is out. Whatever happens now must not lose its request id, and a stop must not look like a normal end.
            try
            {
                try { command = await WaitForResultAsync(command, timeout, ct: ct).ConfigureAwait(false); }
                catch (ApiException) when (!Account.IsClosed) { }
                var result = await FindPosition(command, request, before, link, ct).ConfigureAwait(false);
                if (ct.IsCancellationRequested) return Stopped(result, request.ClientRequestId, link, ct);
                return result;
            }
            catch (Exception e) when (!(e is TradeStoppedException) && !(e is TradeOutcomeUnknownException { Result: { } }))
            {
                var cause = e.InnerException as RpcException ?? new RpcException(new Status(e is OperationCanceledException ? StatusCode.Cancelled : (e as ApiException)?.StatusCode ?? StatusCode.Unknown, e.Message, e));
                throw new TradeOutcomeUnknownException("OrderSend", request.ClientRequestId, link, cause, false) { Result = new TradeResult(command, null, Array.Empty<Position>(), e as ApiException ?? new ApiException("STOPPED", "STOPPED: " + e.Message, StatusCode.Cancelled, e)) };
            }
        }

        /// <summary>The caller stopped. "Stopped" only when the order's result is final; otherwise its outcome is unknown.</summary>
        internal static TradeResult Stopped(TradeResult result, string requestId, Link link, CancellationToken ct)
        {
            if (IsFinal(result.Command.State)) throw new TradeStoppedException(Array.Empty<CloseResult>(), result, ct);
            throw new TradeOutcomeUnknownException("OrderSend", requestId, link, new RpcException(new Status(StatusCode.Cancelled, "you stopped before the result was final")), false) { Result = result };
        }

        private async Task<TradeResult> FindPosition(Command command, PlaceOrderRequest request, ILookup<string, (string Side, decimal? Size)> before, Link link, CancellationToken ct)
        {
            if (command.State == CommandState.Rejected || command.State == CommandState.ExpiredBeforeDispatch) return new TradeResult(command, null, Array.Empty<Position>(), null);
            var changed = new List<Position>(); var older = new List<string>(); var clock = Stopwatch.StartNew(); var limit = TimeSpan.FromSeconds(10); // a broker can show the fill some seconds later
            var id = command.PositionId.Length > 0 ? command.PositionId : command.ConfirmedPosition?.Id ?? ""; // only the broker's own id makes a position this order's
            while (true)
            {
                ApiException? error = null;
                try
                {
                    var now = (await Account.OpenedOrdersAsync(link, ct).ConfigureAwait(false)).Positions.Where(p => p.SymbolId == request.SymbolId).ToList();
                    changed = now.Where(p => !before.Contains(p.Id) || Grew(before[p.Id].First(), p)).ToList();
                    older = before.Select(x => x.Key).Where(k => Shrank(before[k].First(), now.FirstOrDefault(p => p.Id == k))).ToList();
                    var found = id.Length > 0 ? now.FirstOrDefault(p => p.Id == id) : null;
                    if (found != null && (!before.Contains(id) || changed.Contains(found) || older.Contains(id) || clock.Elapsed >= limit)) return Found(command, found, request, before, changed, older);
                    if (id.Length > 0 ? older.Contains(id) : changed.Count + older.Count > 0) return new TradeResult(command, null, changed, null, false, null, older);
                }
                catch (ApiException e) when (!Account.IsClosed && e.Code != "CONNECTION_REUSED") { error = e; }
                if (clock.Elapsed >= limit || (error != null && !error.IsPassing)) return new TradeResult(command, null, changed, error, false, null, older);
                await Task.Delay(500, ct).ConfigureAwait(false);
            }
        }

        private static bool Grew((string Side, decimal? Size) old, Position now) => old.Side != now.Side || TradeLockerAccount.Dec(now.Quantity) > old.Size;
        private static bool Shrank((string Side, decimal? Size) old, Position? now) => now is null || old.Side != now.Side || TradeLockerAccount.Dec(now.Quantity) < old.Size;

        private static TradeResult Found(Command command, Position p, PlaceOrderRequest request, ILookup<string, (string Side, decimal? Size)> before, IReadOnlyList<Position> changed, IReadOnlyList<string> older)
        {
            var size = TradeLockerAccount.Dec(p.Quantity); var ordered = TradeLockerAccount.Dec(request.Quantity); decimal? filled = null; var existed = before.Contains(p.Id);
            if (!existed) filled = p.Side == request.Side ? size : null;
            else
            {
                var old = before[p.Id].First(); // an account that nets positions: this order changed an older one
                if (p.Side == request.Side && old.Side == request.Side && size > old.Size) filled = size - old.Size;
            }
            if (filled > ordered) filled = null; // another trade is in it too
            return new TradeResult(command, p, changed, null, existed, filled, older.Where(k => k != p.Id).ToList());
        }

        private static PlaceOrderRequest Order(string side, string type, decimal quantity, decimal? price, decimal? stopLoss, decimal? takeProfit, string? clientRequestId)
        {
            if (side != "buy" && side != "sell") throw new ArgumentException("side must be buy or sell", nameof(side));
            if (type != "market" && type != "limit" && type != "stop") throw new ArgumentException("type must be market, limit or stop", nameof(type));
            if (quantity <= 0) throw new ArgumentOutOfRangeException(nameof(quantity));
            if (type == "market" && price != null) throw new ArgumentException("a market order has no price", nameof(price));
            if (price <= 0 || stopLoss <= 0 || takeProfit <= 0) throw new ArgumentOutOfRangeException(nameof(price), "prices must be positive");
            if (type != "market" && price is null) throw new ArgumentException("price is required for limit and stop orders", nameof(price));
            var request = new PlaceOrderRequest { ClientRequestId = TradeLockerAccount.RequestId(clientRequestId ?? ""), Side = side, Type = type, Quantity = TradeLockerAccount.Dec(quantity) };
            if (price is { } p) request.Price = TradeLockerAccount.Dec(p);
            if (stopLoss is { } sl) request.StopLoss = TradeLockerAccount.Dec(sl);
            if (takeProfit is { } tp) request.TakeProfit = TradeLockerAccount.Dec(tp);
            return request;
        }

        /// <summary>A read that comes before a trade. Its errors carry the request id too, although nothing was sent.</summary>
        private static async Task<T> Before<T>(PlaceOrderRequest request, Link link, Func<Task<T>> read)
        {
            try { return await read().ConfigureAwait(false); }
            catch (ApiException e) { throw e.With("OrderSend", request.ClientRequestId, link.Id); }
            catch (OperationCanceledException e) { throw TradeLockerAccount.NotSent("OrderSend", request.ClientRequestId, link.Id, e); }
        }

        // ---------------------------------------------------------------- what became of a trade

        /// <summary>
        /// Asks until the command is final (COMPLETED, REJECTED or EXPIRED_BEFORE_DISPATCH) and returns it. When the time is over (45 s by default)
        /// it returns the last state it saw, which is not a success. It only reads; it never sends a trade. It asks on the connection that sent the command.
        /// A limit or stop order stays SUBMITTED while it waits for its price: for those it stops after about 4 seconds once the order id is known.
        /// Cancelling throws OperationCanceledException. When the service refuses to answer, it throws <see cref="TradeOutcomeUnknownException"/> with the reason in QuestionError.
        /// </summary>
        public Task<Command> WaitForResultAsync(Command command, TimeSpan? timeout = null, string? connectionId = null, CancellationToken ct = default)
        {
            if (command is null) throw new ArgumentNullException(nameof(command));
            var link = Where(command, connectionId, out var resting);
            return Wait(command.Operation, command.ClientRequestId, link, resting, command, timeout, ct);
        }

        /// <summary>
        /// The same for a command you know only by its operation (for example OrderSend) and request id. Without <paramref name="connectionId"/> it asks
        /// the connection this object sent it on; if there are several it throws AMBIGUOUS_REQUEST_ID. Set <paramref name="pendingOrder"/> for a limit or stop order.
        /// </summary>
        public Task<Command> WaitForResultAsync(string operation, string clientRequestId, TimeSpan? timeout = null, string? connectionId = null, bool pendingOrder = false, CancellationToken ct = default)
        {
            var resting = false;
            var link = connectionId is null ? Account.WhereSent(operation, clientRequestId, out resting) : Account.LinkTo(connectionId);
            return Wait(operation, clientRequestId, link, resting || pendingOrder, null, timeout, ct);
        }

        /// <summary>The connection a command was sent on. Its own knowledge first; a copy without it is looked up; several are never guessed.</summary>
        private Link Where(Command command, string? connectionId, out bool resting)
        {
            resting = command.Resting || command.ConfirmedOrder?.Type == "limit" || command.ConfirmedOrder?.Type == "stop";
            if (connectionId != null) return Account.LinkTo(connectionId);
            if (command.Link != null) return command.Link;
            var link = Account.WhereSent(command.Operation, command.ClientRequestId, out var pending);
            resting |= pending;
            return link;
        }

        private async Task<Command> Wait(string operation, string requestId, Link link, bool resting, Command? known, TimeSpan? timeout, CancellationToken ct)
        {
            var limit = TradeLockerAccount.CheckTime(timeout ?? DefaultWait, nameof(timeout), true);
            ct.ThrowIfCancellationRequested();
            if (known != null && IsFinal(known.State)) return known;
            Command? last; ApiException? error;
            try { (last, error) = await Ask(operation, requestId, link, resting, known, limit, false, ct).ConfigureAwait(false); }
            catch (ApiException e) when (!e.IsNoRecord) { throw Unanswered(operation, requestId, link, resting, e); }
            ct.ThrowIfCancellationRequested(); // a stop is never swallowed by a normal return
            return last ?? throw (error!.IsNoRecord ? error : Unanswered(operation, requestId, link, resting, error));
        }

        /// <summary>The service refused to answer the question. That says nothing about the trade, so it must not look like a refused trade.</summary>
        private static TradeOutcomeUnknownException Unanswered(string operation, string requestId, Link link, bool resting, ApiException e) =>
            new TradeOutcomeUnknownException(operation, requestId, link, new RpcException(new Status(e.StatusCode, e.Message, e)), resting) { QuestionError = e };

        /// <summary>
        /// Asks what became of a trade whose answer was lost, on the connection that sent it. It only reads; it never sends the trade again.
        /// It waits like <see cref="WaitForResultAsync(Command, TimeSpan?, string?, CancellationToken)"/>. Only COMPLETED, REJECTED and EXPIRED_BEFORE_DISPATCH are final.
        /// Null means: the service has no record of it on that connection. That does not prove that nothing happened: check your positions.
        /// If the service cannot be reached in time it throws the same exception again.
        /// </summary>
        public async Task<Command?> ResolveOutcomeAsync(TradeOutcomeUnknownException lost, TimeSpan? timeout = null, CancellationToken ct = default)
        {
            if (lost is null) throw new ArgumentNullException(nameof(lost));
            var limit = TradeLockerAccount.CheckTime(timeout ?? DefaultWait, nameof(timeout), true);
            Command? last; ApiException? error;
            try { (last, error) = await Ask(lost.Operation, lost.ClientRequestId, lost.Link ?? Account.LinkTo(lost.ConnectionId), lost.Resting, null, limit, true, ct).ConfigureAwait(false); }
            catch (ApiException e) { lost.QuestionError = e; throw lost; } // the question was refused, not the trade; keep the ids
            ct.ThrowIfCancellationRequested();
            if (last != null) return last;
            if (!error!.IsNoRecord) { lost.QuestionError = error; throw lost; }
            return null;
        }

        /// <summary>The same for a command that was answered with EXECUTION_UNKNOWN. When the service cannot be reached in time you get the command back as it is.</summary>
        public async Task<Command?> ResolveOutcomeAsync(Command command, TimeSpan? timeout = null, string? connectionId = null, CancellationToken ct = default)
        {
            if (command is null) throw new ArgumentNullException(nameof(command));
            var limit = TradeLockerAccount.CheckTime(timeout ?? DefaultWait, nameof(timeout), true);
            ct.ThrowIfCancellationRequested();
            if (IsFinal(command.State)) return command;
            var link = Where(command, connectionId, out var resting);
            Command? last; ApiException? error;
            try { (last, error) = await Ask(command.Operation, command.ClientRequestId, link, resting, null, limit, true, ct).ConfigureAwait(false); }
            catch (ApiException e) { throw Unanswered(command.Operation, command.ClientRequestId, link, resting, e); }
            ct.ThrowIfCancellationRequested();
            return last ?? (error!.IsNoRecord ? null : command);
        }

        private static bool IsFinal(CommandState s) => s == CommandState.Completed || s == CommandState.Rejected || s == CommandState.ExpiredBeforeDispatch;

        private async Task<(Command? Last, ApiException? Error)> Ask(string operation, string requestId, Link link, bool resting, Command? last, TimeSpan timeout, bool waitForRecord, CancellationToken ct)
        {
            var clock = Stopwatch.StartNew(); var pause = TimeSpan.FromMilliseconds(250); ApiException? error;
            while (true)
            {
                var left = timeout - clock.Elapsed; // one question: at most 10 s, and not much past the end
                left = left > TimeSpan.FromSeconds(10) ? TimeSpan.FromSeconds(10) : left < TimeSpan.FromSeconds(1) ? TimeSpan.FromSeconds(1) : left;
                try
                {
                    last = await Account.GetCommandAsync(operation, requestId, link, left, ct).ConfigureAwait(false);
                    last.Resting = resting; error = null;
                    if (IsFinal(last.State)) return (last, null);
                    // A broker can still refuse or settle a pending order a moment after it was accepted, so look for 4 seconds.
                    if (resting && last.State == CommandState.Submitted && last.OrderId.Length > 0 && clock.Elapsed >= TimeSpan.FromSeconds(4)) return (last, null);
                }
                catch (ApiException e) when (e.IsPassing || (waitForRecord && e.IsNoRecord)) { error = e; }
                if (clock.Elapsed + pause >= timeout) return (last, error);
                await Task.Delay(pause, ct).ConfigureAwait(false);
                pause = TimeSpan.FromMilliseconds(Math.Min(pause.TotalMilliseconds * 1.5, 2000));
            }
        }
    }
}
