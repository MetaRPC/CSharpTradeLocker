using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Net.Http;
using System.Runtime.CompilerServices;
using System.Runtime.Serialization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Grpc.Core;
using Grpc.Net.Client;
using MetaRPC.TradeLocker.Api;

namespace MetaRPC.TradeLocker
{
    /// <summary>
    /// One TradeLocker sign-in on the MetaRPC cloud: one method per API call. Reads are retried when the service is briefly unavailable.
    /// Trading calls are sent exactly once (see <see cref="TradeOutcomeUnknownException"/>).
    /// Every call, stream and helper keeps the connection that was current when it started. A later <see cref="ConnectAsync"/> never moves it.
    /// </summary>
    [DebuggerDisplay("{ToString(),nq}")]
    public sealed class TradeLockerAccount : IDisposable
    {
        /// <summary>Production gRPC endpoint.</summary>
        public const string DefaultServer = "https://tl.mrpc.pro:443";

        private readonly GrpcChannel _channel;
        private readonly Authentication.AuthenticationClient _auth;
        private readonly Connection.ConnectionClient _connection;
        private readonly AccountHelper.AccountHelperClient _account;
        private readonly MarketInfo.MarketInfoClient _market;
        private readonly TradingHelper.TradingHelperClient _trading;
        private readonly QuoteHistory.QuoteHistoryClient _history;
        private readonly SubscriptionService.SubscriptionServiceClient _streams;
        private readonly Capabilities.CapabilitiesClient _capabilities;
        private static readonly Empty Nothing = new Empty();
        private readonly string _chosenId;
        private volatile bool _chosenUsed; // something was sent with the constructor's id, so it may be open
        private readonly CancellationTokenSource _closing = new CancellationTokenSource();
        private readonly object _gate = new object();
        private readonly List<string> _open = new List<string>();
        private readonly List<Opening> _openings = new List<Opening>();       // Connects on their way
        private readonly HashSet<string> _unclear = new HashSet<string>();     // ids of Connects that got no clear answer
        private readonly Dictionary<string, Slot> _slots = new Dictionary<string, Slot>();
        private volatile Link _link;
        [DebuggerBrowsable(DebuggerBrowsableState.Never)] private readonly string _apiKey;
        private readonly Dictionary<string, string> _unanswered = new Dictionary<string, string>(); // grant and account -> the id of a Connect that lost its answer

        /// <summary>The gRPC endpoint this account talks to.</summary>
        public string GrpcServer { get; }
        /// <summary>No key was given, so this is a trial: about 15 minutes, 3 connections per sign-in, connection ids chosen by the service. Never trade unattended with it.</summary>
        public bool IsTrial => string.Equals(_apiKey, "TRIAL", StringComparison.OrdinalIgnoreCase);
        /// <summary>The current connection. Set by <see cref="ConnectAsync"/>. With an API key you can pass a GUID to the constructor to get the same id on every run.</summary>
        [JsonIgnore, IgnoreDataMember, DebuggerBrowsable(DebuggerBrowsableState.Never)] public string Id => _link.Id;
        /// <summary>
        /// Every connection this object opened, or may have opened when a Connect lost its answer, and has not disconnected. Connecting again does
        /// not close the earlier connection. Each one is billed until <see cref="DisconnectAsync"/>.
        /// </summary>
        [JsonIgnore, IgnoreDataMember, DebuggerBrowsable(DebuggerBrowsableState.Never)] public IReadOnlyList<string> ConnectionIds { get { lock (_gate) return _open.ToArray(); } }
        /// <summary>The grant from the last sign-in. Save it to connect later without signing in again.</summary>
        [JsonIgnore, IgnoreDataMember, DebuggerBrowsable(DebuggerBrowsableState.Never)] public string GrantId { get; private set; } = "";
        /// <summary>The broker accounts the last sign-in returned. Show them and let the person choose.</summary>
        public IReadOnlyList<ProviderAccount> Accounts { get; private set; } = Array.Empty<ProviderAccount>();
        /// <summary>Time limit of one ordinary call, its retries included.</summary>
        public TimeSpan CallTimeout { get => _callTimeout; set => _callTimeout = CheckTime(value, nameof(value)); }
        private TimeSpan _callTimeout = TimeSpan.FromSeconds(30);
        /// <summary>A stream without an event for this long is dropped and subscribed again.</summary>
        public TimeSpan StreamSilence { get => _streamSilence; set => _streamSilence = CheckTime(value, nameof(value)); }
        private TimeSpan _streamSilence = TimeSpan.FromSeconds(45);

        /// <summary>
        /// Called each time a stream lost the service and is about to subscribe again. It runs on a background
        /// thread, not on your UI thread and not in your loop. An exception it throws is ignored.
        /// </summary>
        public event Action<StreamReconnect>? StreamReconnecting;

        /// <summary>Creates the client. No network call is made.</summary>
        /// <param name="apiKey">Your MetaRPC key. Without it MRPC_API_KEY is used, and without that a trial.</param>
        /// <param name="grpcServer">Another server. Plain http:// works only for this computer.</param>
        /// <param name="id">A GUID of your own for the connection. A trial ignores it.</param>
        /// <param name="httpHandler">Your own network handler for gRPC. Redirects are turned off in it. Use it for nothing else and dispose it yourself.</param>
        public TradeLockerAccount(string? apiKey = null, string? grpcServer = null, string? id = null, HttpMessageHandler? httpHandler = null)
        {
            var key = string.IsNullOrWhiteSpace(apiKey) ? Environment.GetEnvironmentVariable("MRPC_API_KEY") : apiKey;
            _apiKey = string.IsNullOrWhiteSpace(key) ? "TRIAL" : CheckText(key!.Trim(), nameof(apiKey));
            GrpcServer = string.IsNullOrWhiteSpace(grpcServer) ? DefaultServer : Transport.CheckServer(grpcServer!.Trim());
            if (!string.IsNullOrEmpty(id)) CheckId(id!, nameof(id));
            _chosenId = OneSpelling(id ?? "");
            _link = new Link(SlotOf(_chosenId));
            var handler = new OnceHandler(httpHandler is null ? Transport.CreateHandler() : Transport.WithoutRedirects(httpHandler));
            // MaxRetryAttempts = 1 and no service config: the library itself must never replay a trade.
            var options = new GrpcChannelOptions { MaxRetryAttempts = 1, HttpHandler = handler, DisposeHttpClient = httpHandler is null };
#if NET8_0_OR_GREATER
            options.DisableResolverServiceConfig = true;
#endif
            _channel = GrpcChannel.ForAddress(GrpcServer, options);
            _auth = new Authentication.AuthenticationClient(_channel);
            _connection = new Connection.ConnectionClient(_channel);
            _account = new AccountHelper.AccountHelperClient(_channel);
            _market = new MarketInfo.MarketInfoClient(_channel);
            _trading = new TradingHelper.TradingHelperClient(_channel);
            _history = new QuoteHistory.QuoteHistoryClient(_channel);
            _streams = new SubscriptionService.SubscriptionServiceClient(_channel);
            _capabilities = new Capabilities.CapabilitiesClient(_channel);
        }

        // ---------------------------------------------------------------- sign-in

        /// <summary>Signs in with the TradeLocker e-mail, password and broker server. The password is sent once and not kept by this class.</summary>
        public Task<AuthenticationReply> AuthenticateWithPasswordAsync(string email, string password, string server, CancellationToken cancellationToken = default) =>
            AuthenticateAsync(new AuthenticationRequest { Email = email, Password = password, Server = server }, cancellationToken);

        /// <summary>The raw sign-in call. Fills <see cref="GrantId"/> and <see cref="Accounts"/>. Not retried.</summary>
        public async Task<AuthenticationReply> AuthenticateAsync(AuthenticationRequest request, CancellationToken cancellationToken = default)
        {
            var reply = await Once(_auth.AuthenticateAsync, request, "", CallTimeout, cancellationToken).ConfigureAwait(false);
            GrantId = reply.GrantId;
            Accounts = new List<ProviderAccount>(reply.Accounts);
            return reply;
        }

        /// <summary>
        /// Opens one account of the grant and makes it the current connection (<see cref="Id"/>). Not retried. The connection is billed until
        /// <see cref="DisconnectAsync"/>. Earlier connections of this object stay open.
        /// If the answer is lost, the id stays in <see cref="ConnectionIds"/>. Call this again for the same account: the same id is sent, so no second
        /// connection is opened (a trial always gets a new one).
        /// Cancelling throws <see cref="ConnectStoppedException"/> with the id, and only ends your wait. A Connect that was sent runs on to its time limit, and Disconnect waits for it.
        /// </summary>
        public async Task<ConnectionData> ConnectAsync(string accountId, string? grantId = null, CancellationToken cancellationToken = default)
        {
            if (string.IsNullOrEmpty(accountId)) throw new ArgumentException("the account id is empty", nameof(accountId));
            cancellationToken.ThrowIfCancellationRequested();
            Opening o;
            lock (_gate)
            {
                var grant = grantId ?? GrantId; var key = grant + "\n" + accountId;
                if (_unanswered.TryGetValue(key, out var earlier)) _unanswered.Remove(key); // two Connects at the same time never share a lost id
                var id = _chosenId.Length > 0 ? _chosenId : earlier ?? Guid.NewGuid().ToString();
                o = new Opening(id, key, grant, accountId, earlier, !_open.Contains(id), SlotOf(id));
                lock (o.Slot.Gate) o.Slot.Connecting.Add(accountId);
                _openings.Add(o);
            }
            var work = OpenAsync(o);
            if (cancellationToken.CanBeCanceled)
            {
                var stopped = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                using (cancellationToken.Register(() => stopped.TrySetResult(true)))
                    if (await Task.WhenAny(work, stopped.Task).ConfigureAwait(false) != work)
                    {
                        lock (_gate) if (!o.Done) { o.Abandoned = true; _unanswered[o.Key] = o.Id; Remember(o.Id); }
                        if (o.Abandoned)
                        {
                            // The call itself goes on: cancelling it on the wire would let a Disconnect overtake it and leave the connection open.
                            _ = work.ContinueWith(x => x.Exception, CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                            throw new ConnectStoppedException(o.Id, cancellationToken);
                        }
                    }
            }
            return await work.ConfigureAwait(false);
        }

        /// <summary>A Connect on its way. It runs to its own time limit, also when the caller stopped waiting for it.</summary>
        private sealed class Opening
        {
            internal readonly string Id, Key, Grant, AccountId; internal readonly string? Earlier; internal readonly bool Created; internal readonly Slot Slot;
            internal bool Abandoned, Done;
            internal readonly TaskCompletionSource<bool> Finished = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            internal Opening(string id, string key, string grant, string accountId, string? earlier, bool created, Slot slot)
            { Id = id; Key = key; Grant = grant; AccountId = accountId; Earlier = earlier; Created = created; Slot = slot; }
        }

        private async Task<ConnectionData> OpenAsync(Opening o)
        {
            var wire = new Wire();
            try
            {
                var reply = await Once(_connection.ConnectAsync, new ConnectRequest { GrantId = o.Grant, AccountId = o.AccountId }, o.Id, CallTimeout, CancellationToken.None, wire).ConfigureAwait(false);
                if (string.IsNullOrEmpty(reply.Data?.Id)) throw new ApiException("CONNECT_ANSWER_INVALID", "CONNECT_ANSWER_INVALID: the answer has no connection id.", StatusCode.Unknown, null, "", "", o.Id);
                lock (_gate)
                {
                    o.Done = true;
                    if (reply.Data!.Id != o.Id) // a trial: the service chose another id
                    {
                        _open.Remove(o.Id); _unclear.Remove(o.Id); if (o.Id == _chosenId) _chosenUsed = false;
                        if (o.Abandoned) _unanswered.Remove(o.Key);
                    }
                    Remember(reply.Data.Id);
                    _unclear.Remove(reply.Data.Id);
                    var opened = SlotOf(reply.Data.Id);
                    opened.Bind(o.AccountId);
                    lock (o.Slot.Gate) o.Slot.Connecting.Remove(o.AccountId);
                    if (!o.Abandoned) { _link = new Link(opened); GrantId = o.Grant; } // who stopped waiting gets no new current connection
                }
                return reply.Data;
            }
            catch (Exception e)
            {
                var refused = e.InnerException is RpcException r && wire.Refused(r) || e is ApiException { Code: ClientClosed };
                lock (_gate)
                {
                    o.Done = true;
                    lock (o.Slot.Gate) o.Slot.Connecting.Remove(o.AccountId);
                    if (!refused) { _unanswered[o.Key] = o.Id; Remember(o.Id); o.Slot.Unclear(o.AccountId); _unclear.Add(o.Id); } // it may be open, and for this account
                    else
                    {
                        if (o.Abandoned) { _unanswered.Remove(o.Key); if (o.Created) _open.Remove(o.Id); }
                        if (o.Earlier != null) _unanswered[o.Key] = o.Earlier; // a refusal of this try says nothing about the earlier one
                    }
                }
                throw;
            }
            finally { lock (_gate) _openings.Remove(o); o.Finished.TrySetResult(true); }
        }

        /// <summary>Waits for every Connect that is on its way (of one id when given). Each has its own time limit.</summary>
        private Task OpeningsAsync(string? id = null)
        {
            lock (_gate) return Task.WhenAll(System.Linq.Enumerable.ToList(System.Linq.Enumerable.Select(System.Linq.Enumerable.Where(_openings, o => id is null || o.Id == id), o => o.Finished.Task)));
        }

        private void Remember(string id) { if (!_open.Contains(id)) _open.Add(id); }
        private Slot SlotOf(string id) { lock (_gate) { if (!_slots.TryGetValue(id, out var s)) _slots[id] = s = new Slot(id); return s; } }

        /// <summary>The current connection, for a call or helper that starts now.</summary>
        internal Link Current => _link;
        internal Link LinkTo(string connectionId) => new Link(SlotOf(OneSpelling(CheckText(connectionId, nameof(connectionId)))));
        internal bool IsClosed => _closing.IsCancellationRequested;

        /// <summary>Checks the current connection without opening a new one.</summary>
        public async Task<ConnectionReply> ConnectByTokenAsync(CancellationToken cancellationToken = default)
        {
            var link = Current;
            var reply = await Read(_connection.ConnectByTokenAsync, Nothing, cancellationToken, link).ConfigureAwait(false);
            if (reply.Data != null) link.Slot.Told(reply.Data.AccountId);
            lock (_gate) { Remember(link.Id); _unclear.Remove(link.Id); } // it is open, so DisconnectAll must close it
            return reply;
        }

        /// <summary>Repairs the broker link of the current connection. Nothing is sent to the market.</summary>
        public async Task<ReconnectReply> ReconnectAsync(bool force = false, CancellationToken cancellationToken = default)
        {
            var link = Current;
            var request = new ReconnectRequest();
            if (force) request.ForceReconnection = true;
            if (link.Problem() is { } problem) throw problem;
            var reply = await Once(_connection.ReconnectAsync, request, link.Id, CallTimeout, cancellationToken).ConfigureAwait(false);
            lock (_gate) Remember(link.Id);
            return reply;
        }

        /// <summary>
        /// Closes a connection (the current one when none is given) and ends its billing. Open positions and orders stay at the broker.
        /// Closing your program or disposing this object does NOT do this. It takes no cancellation token on purpose, so that it also works when you
        /// have just cancelled everything else. It first waits for a Connect of the same id that is still on its way, then gives up after 10 seconds.
        /// After a Connect without a clear answer, "not found" is believed only when it stays that way for 5 seconds.
        /// </summary>
        public async Task DisconnectAsync(string? connectionId = null)
        {
            var id = OneSpelling(CheckText(connectionId ?? Id, nameof(connectionId)));
            await OpeningsAsync(id).ConfigureAwait(false); // a Disconnect must not overtake a Connect
            Stopwatch? gone = null;
            while (true)
            {
                try
                {
                    await Once(_connection.DisconnectAsync, Nothing, id, DisconnectLimit, CancellationToken.None).ConfigureAwait(false);
                    Forget(id);
                    return;
                }
                catch (ApiException e) when (e.Code == "TERMINAL_INSTANCE_NOT_FOUND")
                {
                    bool unclear;
                    lock (_gate) unclear = _unclear.Contains(id);
                    gone ??= Stopwatch.StartNew();
                    if (!unclear || gone.Elapsed >= BelieveGone) { Forget(id); throw; }
                }
                await Task.Delay(500).ConfigureAwait(false); // a Connect without a clear answer may still arrive
            }
        }

        /// <summary>
        /// Closes every connection in <see cref="ConnectionIds"/>, and the id you gave to the constructor when it was used. Connections that are already gone count as closed. It tries all of them, never
        /// throws, and returns the ids that could not be closed. Those may still be billed: try again, or disconnect them later by id.
        /// </summary>
        public async Task<IReadOnlyList<string>> DisconnectAllAsync()
        {
            await OpeningsAsync().ConfigureAwait(false);
            var ids = new List<string>(ConnectionIds);
            if (_chosenUsed && !ids.Contains(_chosenId)) ids.Add(_chosenId);
            var failed = await Task.WhenAll(System.Linq.Enumerable.Select(ids, async id =>
            {
                try { await DisconnectAsync(id).ConfigureAwait(false); return ""; }
                catch (ApiException e) when (e.Code == "TERMINAL_INSTANCE_NOT_FOUND") { return ""; }
                catch (Exception) { return id; }
            })).ConfigureAwait(false);
            return Array.FindAll(failed, id => id.Length > 0);
        }

        private static readonly TimeSpan DisconnectLimit = TimeSpan.FromSeconds(10), BelieveGone = TimeSpan.FromSeconds(5);

        private void Forget(string id)
        {
            lock (_gate)
            {
                if (id == _chosenId) _chosenUsed = false;
                _open.Remove(id); _unclear.Remove(id);
                foreach (var key in System.Linq.Enumerable.ToList(_unanswered.Keys)) if (_unanswered[key] == id) _unanswered.Remove(key);
                SlotOf(id).Closed();
            }
        }

        // ---------------------------------------------------------------- reads

        /// <summary>What this deployment supports. Needs no connection.</summary>
        public Task<CapabilitiesReply> GetCapabilitiesAsync(CancellationToken cancellationToken = default) => Read(_capabilities.GetCapabilitiesAsync, Nothing, cancellationToken, new Link(new Slot("")));
        /// <summary>Balance, equity, margin and profit. A missing value means "not available", never zero.</summary>
        public Task<AccountSummaryReply> AccountSummaryAsync(CancellationToken cancellationToken = default) => Read(_account.AccountSummaryAsync, Nothing, cancellationToken);
        /// <summary>Open positions and pending orders.</summary>
        public Task<Snapshot> OpenedOrdersAsync(CancellationToken cancellationToken = default) => OpenedOrdersAsync(Current, cancellationToken);
        internal Task<Snapshot> OpenedOrdersAsync(Link link, CancellationToken cancellationToken) => Read(_account.OpenedOrdersAsync, Nothing, cancellationToken, link);
        /// <summary>Deals in a time range of at most 31 days. Limit is 1 to 1000. Check HasMore: when it is true, ask again with a smaller range.</summary>
        /// <remarks>TradeLocker usually returns only the current broker session. Check Coverage: CURRENT_PROVIDER_SESSION or REQUESTED_INTERVAL. Profit is often missing.</remarks>
        public Task<HistoryReply> HistoryAsync(HistoryRequest request, CancellationToken cancellationToken = default) => Read(_account.HistoryAsync, request, cancellationToken);
        /// <summary>Recent events and commands of this connection.</summary>
        public Task<JournalReply> JournalAsync(CancellationToken cancellationToken = default) => Read(_account.JournalAsync, Nothing, cancellationToken);
        /// <summary>All instruments.</summary>
        public Task<InstrumentsReply> SymbolsAsync(CancellationToken cancellationToken = default) => SymbolsAsync(Current, cancellationToken);
        internal Task<InstrumentsReply> SymbolsAsync(Link link, CancellationToken cancellationToken) => Read(_market.SymbolsAsync, Nothing, cancellationToken, link);
        /// <summary>One instrument with all its details.</summary>
        public Task<Instrument> SymbolInfoAsync(string symbolId, CancellationToken cancellationToken = default) => Read(_market.SymbolInfoAsync, new SymbolRequest { SymbolId = symbolId }, cancellationToken);
        /// <summary>Current bid and ask.</summary>
        public Task<Quote> QuoteAsync(string symbolId, CancellationToken cancellationToken = default) => QuoteAsync(symbolId, Current, cancellationToken);
        internal Task<Quote> QuoteAsync(string symbolId, Link link, CancellationToken cancellationToken) => Read(_market.QuoteAsync, new SymbolRequest { SymbolId = symbolId }, cancellationToken, link);
        /// <summary>Margin an order would need (when the provider can tell).</summary>
        public Task<RequiredMarginReply> RequiredMarginAsync(RequiredMarginRequest request, CancellationToken cancellationToken = default) => Read(_market.RequiredMarginAsync, request, cancellationToken);
        /// <summary>Price bars in a time range of at most 31 days. Periods: M1 M5 M15 M30 H1 H4 D1 W1 MN1. Limit is 1 to 1000.</summary>
        public Task<BarsReply> BarsAsync(BarsRequest request, CancellationToken cancellationToken = default) => BarsAsync(request, Current, cancellationToken);
        internal Task<BarsReply> BarsAsync(BarsRequest request, Link link, CancellationToken cancellationToken) => Read(_history.BarsAsync, request, cancellationToken, link);
        /// <summary>
        /// The stored state of a trading command. The service looks it up on ONE connection. Without <paramref name="connectionId"/> that is the
        /// connection this object sent it on. If it sent the same request id on several connections you get AMBIGUOUS_REQUEST_ID: say which one.
        /// </summary>
        public Task<Command> GetCommandAsync(string operation, string clientRequestId, string? connectionId = null, CancellationToken cancellationToken = default) =>
            GetCommandAsync(operation, clientRequestId, connectionId is null ? WhereSent(operation, clientRequestId, out _) : LinkTo(connectionId), CallTimeout, cancellationToken);

        internal async Task<Command> GetCommandAsync(string operation, string clientRequestId, Link link, TimeSpan timeout, CancellationToken cancellationToken)
        {
            try
            {
                var command = await Read(_trading.GetCommandAsync, new GetCommandRequest { Operation = operation, ClientRequestId = clientRequestId }, cancellationToken, link, timeout).ConfigureAwait(false);
                command.Link = link;
                return command;
            }
            catch (ApiException e) { throw e.With(operation, clientRequestId, link.Id); }
        }

        // ---------------------------------------------------------------- trading: sent exactly once, never replayed

        /// <summary>Places an order. Quantities are UNITS, not lots.</summary>
        public Task<Command> OrderSendAsync(PlaceOrderRequest request, CancellationToken cancellationToken = default) => OrderSendAsync(request, Current, cancellationToken);
        internal Task<Command> OrderSendAsync(PlaceOrderRequest request, Link link, CancellationToken cancellationToken)
        {
            request = (request ?? throw new ArgumentNullException(nameof(request))).Clone(); request.ClientRequestId = RequestId(request.ClientRequestId);
            return Trade("OrderSend", request.ClientRequestId, _trading.OrderSendAsync, request, link, cancellationToken, request.Type != "market");
        }
        /// <summary>Cancels a pending order.</summary>
        public Task<Command> OrderCancelAsync(CancelOrderRequest request, CancellationToken cancellationToken = default)
        {
            request = (request ?? throw new ArgumentNullException(nameof(request))).Clone(); request.ClientRequestId = RequestId(request.ClientRequestId);
            return Trade("OrderCancel", request.ClientRequestId, _trading.OrderCancelAsync, request, Current, cancellationToken);
        }
        /// <summary>Changes a pending order.</summary>
        public Task<Command> OrderModifyAsync(ModifyOrderRequest request, CancellationToken cancellationToken = default)
        {
            request = (request ?? throw new ArgumentNullException(nameof(request))).Clone(); request.ClientRequestId = RequestId(request.ClientRequestId);
            return Trade("OrderModify", request.ClientRequestId, _trading.OrderModifyAsync, request, Current, cancellationToken);
        }
        /// <summary>Closes a position or part of it. The quantity (UNITS) is required; <c>CloseAsync</c> of the top layer fills in the whole position.</summary>
        public Task<Command> PositionCloseAsync(ClosePositionRequest request, CancellationToken cancellationToken = default) => PositionCloseAsync(request, Current, cancellationToken);
        internal Task<Command> PositionCloseAsync(ClosePositionRequest request, Link link, CancellationToken cancellationToken)
        {
            request = (request ?? throw new ArgumentNullException(nameof(request))).Clone(); request.ClientRequestId = RequestId(request.ClientRequestId);
            return Trade("PositionClose", request.ClientRequestId, _trading.PositionCloseAsync, request, link, cancellationToken);
        }
        /// <summary>Changes the stop loss or take profit of a position.</summary>
        public Task<Command> PositionModifyAsync(ModifyPositionRequest request, CancellationToken cancellationToken = default)
        {
            request = (request ?? throw new ArgumentNullException(nameof(request))).Clone(); request.ClientRequestId = RequestId(request.ClientRequestId);
            return Trade("PositionModify", request.ClientRequestId, _trading.PositionModifyAsync, request, Current, cancellationToken);
        }

        // ---------------------------------------------------------------- streams

        /// <summary>
        /// Live quotes of 1 to 20 symbols. The stream belongs to the connection that is current now. It subscribes again when the service is briefly
        /// away; event sequence numbers then start again. Cancel the token to end it.
        /// When your loop is slow you get only the newest quote of each symbol. TimestampMs says how old it is.
        /// </summary>
        public IAsyncEnumerable<StreamEvent> OnQuotesAsync(IEnumerable<string> symbolIds, CancellationToken cancellationToken = default)
        {
            var request = new SubscribeRequest(); request.SymbolIds.AddRange(symbolIds);
            if (request.SymbolIds.Count < 1 || request.SymbolIds.Count > 20) throw new ArgumentException("Subscribe to 1 to 20 symbols.", nameof(symbolIds));
            return Stream("OnQuotes", _streams.OnQuotes, request, Current, cancellationToken);
        }
        /// <summary>
        /// Positions and orders. Every event is the full list. It comes on every change and is also repeated while nothing changes, so compare it
        /// with the previous one to find out what changed. When your loop is slow you get only the newest list.
        /// </summary>
        public IAsyncEnumerable<StreamEvent> OnTradeAsync(CancellationToken cancellationToken = default) => Stream("OnTrade", _streams.OnTrade, Nothing, Current, cancellationToken);
        /// <summary>Account figures, at least once a second. When your loop is slow you get only the newest ones.</summary>
        public IAsyncEnumerable<StreamEvent> OnAccountAsync(CancellationToken cancellationToken = default) => Stream("OnAccount", _streams.OnAccount, Nothing, Current, cancellationToken);

        // ---------------------------------------------------------------- plumbing

        /// <summary>Exact decimal text for the wire.</summary>
        public static DecimalValue Dec(decimal value) => new DecimalValue { Value = value.ToString("0.############################", CultureInfo.InvariantCulture) };
        /// <summary>The decimal of a reply, or null when the provider did not send it.</summary>
        public static decimal? Dec(DecimalValue? value) =>
            value is null || value.Value.Length == 0 ? (decimal?)null : decimal.Parse(value.Value, NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture);

        /// <summary>The server and whether it is connected. Never the key and never a connection id.</summary>
        public override string ToString() => "TradeLockerAccount(" + GrpcServer + (IsTrial ? ", trial" : "") + ", " + ConnectionIds.Count + " connection(s))";

        internal const string ClientClosed = "CLIENT_CLOSED";
        internal static ApiException Closed(string operation = "", string clientRequestId = "", string connectionId = "") =>
            new ApiException(ClientClosed, ClientClosed + ": this account object is disposed. This call was not sent.", StatusCode.Cancelled, null, operation, clientRequestId, connectionId);

        internal static string RequestId(string given)
        {
            if (string.IsNullOrEmpty(given)) return Guid.NewGuid().ToString("N");
            var ok = given.Length >= 8 && given.Length <= 100;
            foreach (var c in given) ok &= (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_';
            return ok ? given : throw new ArgumentException("client_request_id must be 8 to 100 letters, digits, - or _.");
        }

        private static void CheckId(string id, string name)
        {
            if (!Guid.TryParseExact(id, "D", out _) && !Guid.TryParseExact(id, "N", out _)) throw new ArgumentException("The connection id must be a GUID without braces.", name);
        }

        /// <summary>The spelling the service uses: lower case with dashes. One connection must never have two names here.</summary>
        private static string OneSpelling(string id) => Guid.TryParseExact(id, "D", out var g) || Guid.TryParseExact(id, "N", out g) ? g.ToString("D") : id;

        /// <summary>Text that goes into a header: no line breaks or other signs a header cannot carry. Read from a file, an id often ends with one.</summary>
        private static string CheckText(string text, string name)
        {
            foreach (var c in text) if (c < ' ' || c > '~') throw new ArgumentException("it contains a line break or another character that cannot be sent", name);
            return text;
        }

        /// <summary>A time limit must be a real one: not negative, not infinite, at most a day.</summary>
        internal static TimeSpan CheckTime(TimeSpan value, string name, bool zero = false)
        {
            if (value < TimeSpan.Zero || (value == TimeSpan.Zero && !zero) || value > TimeSpan.FromDays(1)) throw new ArgumentOutOfRangeException(name, "a time limit must be " + (zero ? "0" : "more than 0") + " to 24 hours");
            return value;
        }

        // Where trades were sent, so that a question about one never goes to another connection.
        private const int RememberedTrades = 50_000;
        private readonly Dictionary<string, List<(Link Link, bool Resting)>> _sent = new Dictionary<string, List<(Link, bool)>>();
        private readonly Queue<string> _sentOrder = new Queue<string>();

        private void RememberTrade(string operation, string clientRequestId, Link link, bool resting)
        {
            var key = operation + "\n" + clientRequestId;
            lock (_sent)
            {
                if (!_sent.TryGetValue(key, out var list))
                {
                    _sent[key] = list = new List<(Link, bool)>(1); _sentOrder.Enqueue(key);
                    if (_sentOrder.Count > RememberedTrades) _sent.Remove(_sentOrder.Dequeue());
                }
                var at = list.FindIndex(x => x.Link.Id == link.Id);
                if (at < 0) list.Add((link, resting)); else list[at] = (link, resting);
            }
        }

        /// <summary>The connection a trade was sent on. Several: never guess.</summary>
        internal Link WhereSent(string operation, string clientRequestId, out bool resting)
        {
            lock (_sent)
            {
                resting = false;
                if (!_sent.TryGetValue(operation + "\n" + clientRequestId, out var list)) return Current;
                if (list.Count > 1) throw new ApiException("AMBIGUOUS_REQUEST_ID", "AMBIGUOUS_REQUEST_ID: " + operation + " " + clientRequestId + " was sent on " + list.Count + " connections. Pass the connection id.", StatusCode.FailedPrecondition, null, operation, clientRequestId);
                resting = list[0].Resting;
                return list[0].Link;
            }
        }

        private Metadata Headers(string id)
        {
            if (id.Length > 0 && id == _chosenId) _chosenUsed = true; // whatever is sent with it, and whatever comes back: it may be open
            var headers = new Metadata { { "apikey", _apiKey } };
            if (id.Length > 0) headers.Add("id", id);
            return headers;
        }

        /// <summary>A call that is sent once and not retried.</summary>
        private async Task<TReply> Once<TRequest, TReply>(Func<TRequest, CallOptions, AsyncUnaryCall<TReply>> method, TRequest request, string id, TimeSpan timeout, CancellationToken cancellationToken, Wire? wire = null)
        {
            if (request is null) throw new ArgumentNullException(nameof(request));
            Wire.Current.Value = wire ?? new Wire();
            try
            {
                using var call = method(request, new CallOptions(Headers(id), DateTime.UtcNow + timeout, cancellationToken));
                return await call.ResponseAsync.ConfigureAwait(false);
            }
            catch (ObjectDisposedException) { throw Closed("", "", id); }
            catch (RpcException e) when (cancellationToken.IsCancellationRequested) { throw new OperationCanceledException("The call was cancelled.", e, cancellationToken); }
            catch (RpcException e) { throw ApiException.From(e, connectionId: id); }
        }

        /// <summary>A call that changes nothing: up to 3 tries within one time limit, always on the same connection.</summary>
        private async Task<TReply> Read<TRequest, TReply>(Func<TRequest, CallOptions, AsyncUnaryCall<TReply>> method, TRequest request, CancellationToken cancellationToken, Link? on = null, TimeSpan? timeout = null)
        {
            var link = on ?? Current; var deadline = DateTime.UtcNow + (timeout ?? CallTimeout);
            if (request is null) throw new ArgumentNullException(nameof(request));
            for (var attempt = 1; ; attempt++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (link.Problem() is { } problem) throw problem;
                var wait = TimeSpan.FromMilliseconds(250 * attempt);
                var wire = new Wire(false); // also: a read made from inside a trade (a network handler) is not part of that trade
                Wire.Current.Value = wire;
                try
                {
                    using var call = method(request, new CallOptions(Headers(link.Id), deadline, cancellationToken));
                    var reply = await call.ResponseAsync.ConfigureAwait(false);
                    if (link.Stale) throw link.Problem()!; // the id moved while we waited: the answer can be the other account's
                    return reply;
                }
                catch (ObjectDisposedException) { throw Closed("", "", link.Id); }
                catch (RpcException e) when (cancellationToken.IsCancellationRequested) { throw new OperationCanceledException("The call was cancelled.", e, cancellationToken); }
                catch (RpcException) when (IsClosed) { throw Closed("", "", link.Id); }
                catch (RpcException e) when (e.StatusCode == StatusCode.Unavailable && attempt < 3 && DateTime.UtcNow + wait < deadline) { }
                catch (RpcException e) { throw Failed(e, wire, link); }
                await Task.Delay(wait, cancellationToken).ConfigureAwait(false);
            }
        }

        private static ApiException Failed(RpcException e, Wire wire, Link link)
        {
            var error = ApiException.From(e, connectionId: link.Id);
            error.FromServer = wire.Sent() == e.StatusCode;
            return error;
        }

        /// <summary>A trading call: sent exactly once, on exactly one connection.</summary>
        private async Task<Command> Trade<TRequest>(string operation, string clientRequestId, Func<TRequest, CallOptions, AsyncUnaryCall<Command>> method, TRequest request,
            Link link, CancellationToken cancellationToken, bool resting = false)
        {
            if (cancellationToken.IsCancellationRequested) throw NotSent(operation, clientRequestId, link.Id);
            if (link.Problem(operation, clientRequestId) is { } problem) throw problem;
            RememberTrade(operation, clientRequestId, link, resting);
            var wire = new Wire();
            Wire.Current.Value = wire;
            AsyncUnaryCall<Command> call;
            try { call = method(request, new CallOptions(Headers(link.Id), DateTime.UtcNow + CallTimeout, cancellationToken)); }
            catch (ObjectDisposedException) { throw Closed(operation, clientRequestId, link.Id); }
            try
            {
                using (call)
                {
                    var command = await call.ResponseAsync.ConfigureAwait(false);
                    if (command.State == CommandState.Unspecified)
                        throw Unknown(new RpcException(new Status(StatusCode.Unknown, "The answer was empty.")));
                    command.Link = link; command.Resting = resting;
                    return command;
                }
            }
            catch (RpcException e) when (wire.Refused(e)) { throw ApiException.From(e, operation, clientRequestId, link.Id); }
            catch (RpcException e) { throw Unknown(e); }
            catch (Exception e) when (!(e is ApiException)) { throw Unknown(new RpcException(new Status(StatusCode.Unknown, e.Message, e))); }

            TradeOutcomeUnknownException Unknown(RpcException cause) => new TradeOutcomeUnknownException(operation, clientRequestId, link, cause, resting);
        }

        internal static ApiException NotSent(string operation, string clientRequestId, string connectionId, Exception? inner = null) =>
            new ApiException("CANCELLED_BEFORE_SENDING", "CANCELLED_BEFORE_SENDING: you cancelled the call before it was sent. Nothing was traded.", StatusCode.Cancelled, inner, operation, clientRequestId, connectionId);

        private async IAsyncEnumerable<StreamEvent> Stream<TRequest>(string name, Func<TRequest, CallOptions, AsyncServerStreamingCall<StreamEvent>> open, TRequest request, Link link,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            if (cancellationToken.IsCancellationRequested) yield break;
            // A reader of its own takes the events from the network, so a slow loop gets the newest event and never an old one.
            var box = new Mailbox(); var ended = new CancellationTokenSource(); // never disposed: the caller may cancel at any moment, also while this ends
            var reader = Task.Run(() => ReadStream(name, open, request, link, box, ended.Token));
            using var stopped = cancellationToken.Register(() => { box.End(null); ended.Cancel(); });
            try
            {
                while (true)
                {
                    StreamEvent? item;
                    try { item = await box.TakeAsync().ConfigureAwait(false); }
                    catch (Exception) when (cancellationToken.IsCancellationRequested) { yield break; }
                    if (item is null || cancellationToken.IsCancellationRequested) yield break;
                    yield return item;
                }
            }
            finally
            {
                ended.Cancel();
                await Task.WhenAny(reader, Task.Delay(TimeSpan.FromSeconds(5))).ConfigureAwait(false); // it never throws; a reconnect handler that hangs must not hold the loop
            }
        }

        private async Task ReadStream<TRequest>(string name, Func<TRequest, CallOptions, AsyncServerStreamingCall<StreamEvent>> open, TRequest request, Link link, Mailbox box, CancellationToken cancellationToken)
        {
            var first = TimeSpan.FromMilliseconds(500); var wait = first;
            Wire.Current.Value = null;
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    ApiException? reason = null;
                    if (link.Problem() is { } problem) { if (!problem.Resubscribes) throw problem; reason = problem; }
                    else
                        using (var silence = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
                        using (var call = open(request, new CallOptions(Headers(link.Id), null, silence.Token)))
                            while (reason is null)
                                try
                                {
                                    silence.CancelAfter(StreamSilence);
                                    if (await call.ResponseStream.MoveNext(silence.Token).ConfigureAwait(false))
                                    {
                                        if (link.Stale) throw link.Problem()!;
                                        box.Put(call.ResponseStream.Current); wait = first;
                                    }
                                    // The service ends streams normally when it is updated; the client is expected to subscribe again.
                                    else reason = new ApiException("STREAM_ENDED", "STREAM_ENDED: the service ended the stream; subscribing again.", StatusCode.OK, null, "", "", link.Id);
                                }
                                catch (Exception) when (cancellationToken.IsCancellationRequested) { return; }
                                catch (Exception) when (IsClosed) { throw Closed("", "", link.Id); }
                                catch (Exception e) when (silence.IsCancellationRequested && !(e is ApiException))
                                { reason = new ApiException("STREAM_SILENT", "STREAM_SILENT: no event for " + StreamSilence.TotalSeconds.ToString(CultureInfo.InvariantCulture) + " s; subscribing again.", StatusCode.Unavailable, null, "", "", link.Id); }
                                catch (RpcException e)
                                {
                                    var error = ApiException.From(e, connectionId: link.Id);
                                    if (!error.Resubscribes) throw error;
                                    reason = error;
                                }
                    if (cancellationToken.IsCancellationRequested) return;
                    Tell(new StreamReconnect(name, reason, link.Id));
                    using var pause = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _closing.Token);
                    await Task.Delay(wait, pause.Token).ConfigureAwait(false);
                    wait = TimeSpan.FromMilliseconds(Math.Min(wait.TotalMilliseconds * 2, 10_000));
                }
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested) { }
            catch (Exception) when (IsClosed) { box.End(Closed("", "", link.Id)); }
            catch (Exception e) { box.End(e); }
            finally { box.End(null); }
        }

        private void Tell(StreamReconnect what)
        {
            var handlers = StreamReconnecting;
            if (handlers is null) return;
            foreach (Action<StreamReconnect> h in handlers.GetInvocationList())
                try { h(what); } catch (Exception) { } // a mistake in the caller's handler must not end the stream
        }

        /// <summary>Closes the network channel and ends running streams with CLIENT_CLOSED. It does NOT disconnect the account and does not end its billing: call <see cref="DisconnectAllAsync"/> first.</summary>
        public void Dispose()
        {
            _closing.Cancel(); _channel.Dispose();
        }
    }
}
