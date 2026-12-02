using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Grpc.Core;
using MetaRPC.TradeLocker.Api;

namespace MetaRPC.TradeLocker
{
    /// <summary>Top layer: one-line trading helpers. Quantities are UNITS, not lots. Each helper stays on the connection that was current when you called it.</summary>
    public sealed class TradeLockerSugar
    {
        /// <summary>The service below.</summary>
        public TradeLockerService Service { get; }
        /// <summary>Creates the helpers.</summary>
        public TradeLockerSugar(TradeLockerService service) => Service = service ?? throw new ArgumentNullException(nameof(service));
        /// <summary>Creates the helpers from an account.</summary>
        public TradeLockerSugar(TradeLockerAccount account) : this(new TradeLockerService(account)) { }

        /// <summary>Buys at market. Returns the first answer; <see cref="BuyMarketAndWaitAsync"/> also waits and finds the position.</summary>
        public Task<Command> BuyMarketAsync(string symbol, decimal units, CancellationToken ct = default) => Service.OrderAsync(symbol, "buy", "market", units, ct: ct);
        /// <summary>Sells at market. Returns the first answer; <see cref="SellMarketAndWaitAsync"/> also waits and finds the position.</summary>
        public Task<Command> SellMarketAsync(string symbol, decimal units, CancellationToken ct = default) => Service.OrderAsync(symbol, "sell", "market", units, ct: ct);
        /// <summary>Buys at market, waits for the result and returns its position (by the broker's own id) with the real size, or no position.</summary>
        public Task<TradeResult> BuyMarketAndWaitAsync(string symbol, decimal units, TimeSpan? timeout = null, CancellationToken ct = default) => Service.MarketAndWaitAsync(symbol, "buy", units, null, timeout, ct);
        /// <summary>Sells at market, waits for the result and returns its position (by the broker's own id) with the real size, or no position.</summary>
        public Task<TradeResult> SellMarketAndWaitAsync(string symbol, decimal units, TimeSpan? timeout = null, CancellationToken ct = default) => Service.MarketAndWaitAsync(symbol, "sell", units, null, timeout, ct);
        /// <summary>Places a buy limit.</summary>
        public Task<Command> BuyLimitAsync(string symbol, decimal units, decimal price, decimal? stopLoss = null, decimal? takeProfit = null, CancellationToken ct = default) => Service.OrderAsync(symbol, "buy", "limit", units, price, stopLoss, takeProfit, ct: ct);
        /// <summary>Places a sell limit.</summary>
        public Task<Command> SellLimitAsync(string symbol, decimal units, decimal price, decimal? stopLoss = null, decimal? takeProfit = null, CancellationToken ct = default) => Service.OrderAsync(symbol, "sell", "limit", units, price, stopLoss, takeProfit, ct: ct);
        /// <summary>Places a buy stop.</summary>
        public Task<Command> BuyStopAsync(string symbol, decimal units, decimal price, decimal? stopLoss = null, decimal? takeProfit = null, CancellationToken ct = default) => Service.OrderAsync(symbol, "buy", "stop", units, price, stopLoss, takeProfit, ct: ct);
        /// <summary>Places a sell stop.</summary>
        public Task<Command> SellStopAsync(string symbol, decimal units, decimal price, decimal? stopLoss = null, decimal? takeProfit = null, CancellationToken ct = default) => Service.OrderAsync(symbol, "sell", "stop", units, price, stopLoss, takeProfit, ct: ct);

        /// <summary>Sets the stop loss and/or take profit of a position. A value left null is not changed.</summary>
        public Task<Command> ProtectAsync(string positionId, decimal? stopLoss = null, decimal? takeProfit = null, CancellationToken ct = default)
        {
            NeedId(positionId);
            if (stopLoss is null && takeProfit is null) throw new ArgumentException("give a stop loss or a take profit");
            if (stopLoss <= 0 || takeProfit <= 0) throw new ArgumentOutOfRangeException(nameof(stopLoss), "prices must be positive");
            var request = new ModifyPositionRequest { PositionId = positionId };
            if (stopLoss is { } sl) request.StopLoss = new ProtectionChange { Value = TradeLockerAccount.Dec(sl) };
            if (takeProfit is { } tp) request.TakeProfit = new ProtectionChange { Value = TradeLockerAccount.Dec(tp) };
            return Service.Account.PositionModifyAsync(request, ct);
        }

        /// <summary>Removes the stop loss and/or take profit of a position.</summary>
        public Task<Command> ClearProtectionAsync(string positionId, bool stopLoss = true, bool takeProfit = true, CancellationToken ct = default)
        {
            NeedId(positionId);
            if (!stopLoss && !takeProfit) throw new ArgumentException("nothing to clear");
            var request = new ModifyPositionRequest { PositionId = positionId };
            if (stopLoss) request.StopLoss = new ProtectionChange { Clear = true };
            if (takeProfit) request.TakeProfit = new ProtectionChange { Clear = true };
            return Service.Account.PositionModifyAsync(request, ct);
        }

        /// <summary>
        /// Closes ALL of a position, also units that were there before your order. It first reads the size and sends that size.
        /// The answer can be COMPLETED after a partial close: read the positions to be sure that it is gone.
        /// </summary>
        public Task<Command> CloseAsync(string positionId, CancellationToken ct = default) => CloseAsync(positionId, (decimal?)null, ct);

        /// <summary>Closes part of a position. <paramref name="units"/> must be a number you know: an unknown size never means "everything".</summary>
        public Task<Command> CloseAsync(string positionId, decimal units, CancellationToken ct = default) => CloseAsync(positionId, (decimal?)units, ct);

        private async Task<Command> CloseAsync(string positionId, decimal? units, CancellationToken ct)
        {
            NeedId(positionId);
            if (units <= 0) throw new ArgumentOutOfRangeException(nameof(units));
            var link = Service.Account.Current; var requestId = TradeLockerAccount.RequestId("");
            DecimalValue? quantity = units is { } u ? TradeLockerAccount.Dec(u) : null;
            if (quantity is null)
            {
                IReadOnlyList<Position> all;
                try { all = await Service.PositionsAsync(null, link, ct).ConfigureAwait(false); }
                catch (ApiException e) { throw e.With("PositionClose", requestId, link.Id); }
                catch (OperationCanceledException e) { throw TradeLockerAccount.NotSent("PositionClose", requestId, link.Id, e); }
                var position = all.FirstOrDefault(p => p.Id == positionId);
                if (position is null) throw new ApiException("POSITION_NOT_FOUND", "POSITION_NOT_FOUND: " + positionId, StatusCode.NotFound, null, "PositionClose", requestId, link.Id);
                quantity = position.Quantity ?? throw NoSize(positionId, requestId, link.Id);
            }
            return await Service.Account.PositionCloseAsync(new ClosePositionRequest { ClientRequestId = requestId, PositionId = positionId, Quantity = quantity }, link, ct).ConfigureAwait(false);
        }

        /// <summary>
        /// Closes every open position (of one symbol when given), one after another, and returns one result per position. It stops after an unknown
        /// outcome; the positions after it are returned as not tried. A refused close does not stop it.
        /// When you cancel it, it throws <see cref="TradeStoppedException"/>, or <see cref="TradeOutcomeUnknownException"/> when a close was on its way.
        /// Both have everything that was done in Results. An answer can be SUBMITTED: call WaitForResultAsync on the command, then read the positions.
        /// </summary>
        public async Task<IReadOnlyList<CloseResult>> CloseAllAsync(string? symbol = null, CancellationToken ct = default)
        {
            var link = Service.Account.Current;
            return await CloseEachAsync(await Service.PositionsAsync(symbol, link, ct).ConfigureAwait(false), link, ct).ConfigureAwait(false);
        }

        internal async Task<IReadOnlyList<CloseResult>> CloseEachAsync(IEnumerable<Position> positions, Link link, CancellationToken ct)
        {
            var account = Service.Account; var done = new List<CloseResult>(); var stop = false; TradeOutcomeUnknownException? lost = null; var lastSent = "";
            foreach (var p in positions)
            {
                if (stop || ct.IsCancellationRequested || account.IsClosed) { done.Add(new CloseResult(p.Id, "", null, null, false)); continue; }
                var requestId = TradeLockerAccount.RequestId("");
                if (p.Quantity is null) { done.Add(new CloseResult(p.Id, "", null, NoSize(p.Id, requestId, link.Id), true)); continue; }
                CloseResult result;
                try { result = new CloseResult(p.Id, requestId, await account.PositionCloseAsync(new ClosePositionRequest { ClientRequestId = requestId, PositionId = p.Id, Quantity = p.Quantity }, link, ct).ConfigureAwait(false), null, true); }
                catch (ApiException e)
                {
                    result = new CloseResult(p.Id, requestId, null, e, e.Code != "CANCELLED_BEFORE_SENDING" && e.Code != TradeLockerAccount.ClientClosed);
                    lost = e as TradeOutcomeUnknownException;
                }
                done.Add(result);
                if (result.Attempted) lastSent = requestId;
                // An answer can be "unknown" too. A stop after it must not look like "everything is known".
                if (result.Command?.State == CommandState.ExecutionUnknown)
                    lost = new TradeOutcomeUnknownException("PositionClose", requestId, link, new RpcException(new Status(StatusCode.Cancelled, "you stopped after an answer with an unknown outcome")), false);
                stop = result.IsUnknown;
            }
            if (!ct.IsCancellationRequested && !account.IsClosed) return done;
            // A stop is never swallowed by a normal return, and no result is lost.
            if (lost != null) { lost.Results = done; throw lost; }
            if (ct.IsCancellationRequested) throw new TradeStoppedException(done, null, ct);
            if (lastSent.Length == 0) throw TradeLockerAccount.Closed("PositionClose", "", link.Id); // disposed before anything was sent
            throw new TradeOutcomeUnknownException("PositionClose", lastSent, link, new RpcException(new Status(StatusCode.Cancelled, "the account object was disposed")), false) { Results = done };
        }

        private static ApiException NoSize(string positionId, string requestId, string connection) =>
            new ApiException("POSITION_SIZE_UNKNOWN", "POSITION_SIZE_UNKNOWN: the broker did not give the size of position " + positionId + ". Nothing was sent.", StatusCode.FailedPrecondition, null, "PositionClose", requestId, connection);
        private static void NeedId(string id) { if (string.IsNullOrEmpty(id)) throw new ArgumentException("the position id is empty"); }
    }
}
