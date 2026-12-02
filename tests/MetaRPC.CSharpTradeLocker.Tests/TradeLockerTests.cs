using System.Collections.Concurrent;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text.Json;
using Grpc.Core;
using MetaRPC.TradeLocker.Api;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace MetaRPC.TradeLocker.Tests;

/// <summary>What the fake service saw and how it should answer.</summary>
public sealed class FakeState
{
    public int SymbolsCalls, SendCalls, ConnectCalls, StreamCalls, GetCommandCalls, FailReads, FailStreams, FailGetCommand, FailConnect, EmptySymbolLists, NextConnection, PositionReads;
    public StatusCode? SendFailure;
    public string SendDetail = "";
    public PlaceOrderRequest? LastOrder;
    public string? KeyOnAuth, IdOnAuth, IdOnSummary, KeyOnSummary, LastRequestId;
    public bool EmptyAnswer, Hang, ServiceChoosesIds, FailPositions;
    public CommandState SendState = CommandState.Completed, CommandState = CommandState.Completed;
    public Position? SendConfirmed;
    public string SendOrderId = "", SendPositionId = "", CommandOrderId = "", CommandPositionId = "";
    public Status? ConnectStatus, GetCommandStatus, ReadStatus;
    public AuthenticationRequest? Auth;
    public HistoryRequest? LastHistory;
    public BarsRequest? LastBars;
    /// <summary>One entry per call: method and connection id.</summary>
    public readonly ConcurrentQueue<(string Method, string Id)> Calls = new();
    public readonly ConcurrentQueue<ClosePositionRequest> Closes = new();
    public Func<ClosePositionRequest, Command>? OnClose;
    public Func<string, Task>? BeforeSymbols, BeforePositions;
    public Action? AfterSend;
    public Func<string, ServerCallContext, Task>? OnSend;
    public Func<Task>? OnConnect;
    public bool ConnectAborted;
    public readonly ConcurrentDictionary<string, bool> Open = new();
    public Func<GetCommandRequest, string, Command?>? OnGetCommand;
    public Func<string, ServerCallContext, Task>? OnDisconnect;
    public readonly List<Position> Positions = new();
    public List<Instrument> Symbols = new() { new() { Id = "7", Name = "EURUSD" } };
    /// <summary>Other symbols for one connection.</summary>
    public readonly Dictionary<string, List<Instrument>> SymbolsOf = new();
    /// <summary>What each subscription of a stream does, in order. The last one repeats.</summary>
    public readonly List<Func<IServerStreamWriter<StreamEvent>, ServerCallContext, Task>> StreamScript = new();
    public void Saw(string method, ServerCallContext c) => Calls.Enqueue((method, c.RequestHeaders.GetValue("id") ?? ""));
    public List<string> IdsOf(string method) => Calls.Where(x => x.Method == method).Select(x => x.Id).ToList();
}

public sealed class FakeAuth(FakeState s) : Authentication.AuthenticationBase
{
    public override Task<AuthenticationReply> Authenticate(AuthenticationRequest r, ServerCallContext c)
    {
        s.Auth = r; s.KeyOnAuth = c.RequestHeaders.GetValue("apikey"); s.IdOnAuth = c.RequestHeaders.GetValue("id");
        var reply = new AuthenticationReply { GrantId = "grant-1" };
        reply.Accounts.Add(new ProviderAccount { AccountId = "42", AccountNumber = "1001", Currency = "USD" });
        return Task.FromResult(reply);
    }
}
public sealed class FakeConnection(FakeState s) : Api.Connection.ConnectionBase
{
    public override async Task<ConnectionReply> Connect(ConnectRequest r, ServerCallContext c)
    {
        s.ConnectCalls++; s.Saw("Connect", c);
        if (s.OnConnect != null) await s.OnConnect();
        s.ConnectAborted |= c.CancellationToken.IsCancellationRequested;
        if (r.GrantId != "grant-1") throw new RpcException(new Status(StatusCode.NotFound, "GRANT_NOT_FOUND: sign in again"));
        if (s.FailConnect-- > 0) throw new RpcException(s.ConnectStatus ?? new Status(StatusCode.Unavailable, ""));
        var id = s.ServiceChoosesIds ? "service-" + ++s.NextConnection : c.RequestHeaders.GetValue("id");
        s.Open[id!] = true; s.Saw("Opened", c);
        return new ConnectionReply { Data = new ConnectionData { Id = id, AccountId = r.AccountId, Environment = "demo" } };
    }
    public override Task<ConnectionReply> ConnectByToken(Empty r, ServerCallContext c) => Task.FromResult(new ConnectionReply { Data = new ConnectionData { Id = c.RequestHeaders.GetValue("id"), AccountId = "42", Environment = "demo" } });
    public override Task<ReconnectReply> Reconnect(ReconnectRequest r, ServerCallContext c) => Task.FromResult(new ReconnectReply { Data = new ReconnectData { Id = c.RequestHeaders.GetValue("id"), AccountId = "42" } });
    public override async Task<Empty> Disconnect(Empty r, ServerCallContext c)
    {
        s.Saw("Disconnect", c);
        if (s.OnDisconnect != null) await s.OnDisconnect(c.RequestHeaders.GetValue("id") ?? "", c);
        return c.RequestHeaders.GetValue("id") == "gone" ? throw new RpcException(new Status(StatusCode.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: x")) : new Empty();
    }
}
public sealed class FakeAccount(FakeState s) : AccountHelper.AccountHelperBase
{
    public override Task<AccountSummaryReply> AccountSummary(Empty r, ServerCallContext c)
    {
        s.Saw("AccountSummary", c); s.IdOnSummary = c.RequestHeaders.GetValue("id"); s.KeyOnSummary = c.RequestHeaders.GetValue("apikey");
        if (s.ReadStatus is { } bad) throw new RpcException(bad);
        return Task.FromResult(new AccountSummaryReply { Balance = new DecimalValue { Value = "10000.12345678" } });
    }
    public override async Task<Snapshot> OpenedOrders(Empty r, ServerCallContext c)
    {
        s.Saw("OpenedOrders", c); s.PositionReads++;
        if (s.BeforePositions != null) await s.BeforePositions(c.RequestHeaders.GetValue("id") ?? "");
        if (s.FailPositions) throw new RpcException(new Status(StatusCode.FailedPrecondition, "HTTP_401"));
        var snapshot = new Snapshot();
        lock (s.Positions) foreach (var p in s.Positions) snapshot.Positions.Add(p.Clone());
        return snapshot;
    }
    public override Task<HistoryReply> History(HistoryRequest r, ServerCallContext c) { s.LastHistory = r; return Task.FromResult(new HistoryReply { HasMore = true, Coverage = "REQUESTED_INTERVAL" }); }
}
public sealed class FakeCapabilities : Capabilities.CapabilitiesBase
{
    public override Task<CapabilitiesReply> GetCapabilities(Empty r, ServerCallContext c) => Task.FromResult(new CapabilitiesReply());
}
public sealed class FakeHistory(FakeState s) : QuoteHistory.QuoteHistoryBase
{
    public override Task<BarsReply> Bars(BarsRequest r, ServerCallContext c) { s.Saw("Bars", c); s.LastBars = r; return Task.FromResult(new BarsReply()); }
}
public sealed class FakeMarket(FakeState s) : MarketInfo.MarketInfoBase
{
    public override async Task<InstrumentsReply> Symbols(Empty r, ServerCallContext c)
    {
        s.SymbolsCalls++; s.Saw("Symbols", c); var id = c.RequestHeaders.GetValue("id") ?? "";
        if (s.BeforeSymbols != null) await s.BeforeSymbols(id);
        if (s.FailReads-- > 0) throw new RpcException(new Status(StatusCode.Unavailable, "SERVICE_STARTING: wait"));
        var reply = new InstrumentsReply();
        if (s.EmptySymbolLists-- <= 0) reply.Instruments.AddRange((s.SymbolsOf.TryGetValue(id, out var own) ? own : s.Symbols).Select(x => x.Clone()));
        return reply;
    }
    public override Task<Quote> Quote(SymbolRequest r, ServerCallContext c)
    {
        s.Saw("Quote", c);
        return Task.FromResult(new Quote { SymbolId = r.SymbolId, Bid = new DecimalValue { Value = "1.1" }, Ask = new DecimalValue { Value = "1.2" } });
    }
}
public sealed class FakeTrading(FakeState s) : TradingHelper.TradingHelperBase
{
    private async Task<Command> Answer(string operation, string id, ServerCallContext c)
    {
        s.SendCalls++; s.LastRequestId = id; s.Saw(operation, c);
        if (s.OnSend != null) await s.OnSend(operation, c);
        if (s.Hang) await Task.Delay(Timeout.Infinite, c.CancellationToken);
        s.AfterSend?.Invoke();
        if (s.EmptyAnswer) return new Command();
        if (s.SendFailure is { } code) throw new RpcException(new Status(code, s.SendDetail));
        return new Command { ClientRequestId = id, Operation = operation, State = s.SendState, OrderId = s.SendOrderId, PositionId = s.SendPositionId, ConfirmedPosition = s.SendConfirmed?.Clone() };
    }
    public override Task<Command> OrderSend(PlaceOrderRequest r, ServerCallContext c) { s.LastOrder = r; return Answer("OrderSend", r.ClientRequestId, c); }
    public override Task<Command> OrderCancel(CancelOrderRequest r, ServerCallContext c) => Answer("OrderCancel", r.ClientRequestId, c);
    public override Task<Command> OrderModify(ModifyOrderRequest r, ServerCallContext c) => Answer("OrderModify", r.ClientRequestId, c);
    public override Task<Command> PositionClose(ClosePositionRequest r, ServerCallContext c)
    {
        s.Closes.Enqueue(r);
        if (s.OnClose is null) return Answer("PositionClose", r.ClientRequestId, c);
        s.SendCalls++; s.Saw("PositionClose", c);
        var command = s.OnClose(r); command.ClientRequestId = r.ClientRequestId; command.Operation = "PositionClose";
        return Task.FromResult(command);
    }
    public override Task<Command> PositionModify(ModifyPositionRequest r, ServerCallContext c) => Answer("PositionModify", r.ClientRequestId, c);
    public override Task<Command> GetCommand(GetCommandRequest r, ServerCallContext c)
    {
        s.GetCommandCalls++; s.Saw("GetCommand", c);
        if (s.OnGetCommand?.Invoke(r, c.RequestHeaders.GetValue("id") ?? "") is { } own) { own.ClientRequestId = r.ClientRequestId; own.Operation = r.Operation; return Task.FromResult(own); }
        if (s.FailGetCommand-- > 0) throw new RpcException(s.GetCommandStatus ?? new Status(StatusCode.Unavailable, ""));
        return Task.FromResult(new Command { ClientRequestId = r.ClientRequestId, Operation = r.Operation, State = s.CommandState, OrderId = s.CommandOrderId, PositionId = s.CommandPositionId });
    }
}
public sealed class FakeStreams(FakeState s) : SubscriptionService.SubscriptionServiceBase
{
    private Task Play(IServerStreamWriter<StreamEvent> w, ServerCallContext c)
    {
        s.Saw("Stream", c); var n = s.StreamCalls++;
        return s.StreamScript[Math.Min(n, s.StreamScript.Count - 1)](w, c);
    }
    public override async Task OnQuotes(SubscribeRequest r, IServerStreamWriter<StreamEvent> w, ServerCallContext c)
    {
        if (s.StreamScript.Count > 0) { await Play(w, c); return; }
        s.StreamCalls++; s.Saw("Stream", c);
        await w.WriteAsync(new StreamEvent { Sequence = 1, Kind = "quote", Quote = new Quote { SymbolId = r.SymbolIds[0] } });
        if (s.FailStreams-- > 0) throw new RpcException(new Status(StatusCode.Unavailable, "SERVICE_STARTING: wait"));
    }
    public override Task OnTrade(Empty r, IServerStreamWriter<StreamEvent> w, ServerCallContext c) => Play(w, c);
    public override Task OnAccount(Empty r, IServerStreamWriter<StreamEvent> w, ServerCallContext c) => Play(w, c);
}

public sealed class AccountTests : IAsyncLifetime
{
    private readonly FakeState _state = new();
    private WebApplication _app = null!;
    private TradeLockerAccount _account = null!;
    private TradeLockerService _service = null!;
    private TradeLockerSugar _sugar = null!;

    public async Task InitializeAsync()
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseTestServer();
        builder.Services.AddGrpc();
        builder.Services.AddSingleton(_state);
        _app = builder.Build();
        _app.MapGrpcService<FakeAuth>(); _app.MapGrpcService<FakeConnection>(); _app.MapGrpcService<FakeAccount>(); _app.MapGrpcService<FakeHistory>();
        _app.MapGrpcService<FakeMarket>(); _app.MapGrpcService<FakeTrading>(); _app.MapGrpcService<FakeStreams>(); _app.MapGrpcService<FakeCapabilities>();
        await _app.StartAsync();
        _account = New(); _service = new TradeLockerService(_account); _sugar = new TradeLockerSugar(_service);
    }
    public async Task DisposeAsync() { _account.Dispose(); await _app.DisposeAsync(); }

    private TradeLockerAccount New(string key = "key-1", string? id = null) => new(key, "http://localhost", id, _app.GetTestServer().CreateHandler());
    private Task<AuthenticationReply> Authenticate() =>
        _account.AuthenticateWithPasswordAsync("a@example.com", "secret", "DEMO");
    /// <summary>Signs in, connects and returns the connection id.</summary>
    private async Task<string> SignIn() { await Authenticate(); await _account.ConnectAsync("42"); return _account.Id; }
    private Task<string> ConnectOther() => Connect("43");
    private async Task<string> Connect(string account) { await _account.ConnectAsync(account, "grant-1"); return _account.Id; }
    private static TimeSpan Ms(int n) => TimeSpan.FromMilliseconds(n);
    private static Position Pos(string id, string symbol = "7", string? size = "1500", string side = "buy") =>
        new() { Id = id, SymbolId = symbol, Side = side, Quantity = size is null ? null : new DecimalValue { Value = size } };
    private static Status Bad(StatusCode code, string detail = "") => new(code, detail);
    private static Func<IServerStreamWriter<StreamEvent>, ServerCallContext, Task> Fails(StatusCode code, string detail) => (_, _) => throw new RpcException(new Status(code, detail));
    private static async Task Events(IServerStreamWriter<StreamEvent> w, ServerCallContext c)
    { for (ulong i = 1; !c.CancellationToken.IsCancellationRequested; i++) { await w.WriteAsync(new StreamEvent { Sequence = i }); await Task.Delay(20); } }
    private static Task Silence(IServerStreamWriter<StreamEvent> w, ServerCallContext c) => Task.Delay(Timeout.Infinite, c.CancellationToken);
    private async Task<TradeOutcomeUnknownException> LoseAnOrder() { _state.SendFailure = StatusCode.Unavailable; var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _sugar.BuyMarketAsync("EURUSD", 1000m)); _state.SendFailure = null; return e; }

    // ------------------------------------------------------------ sign-in, connect, keys

    [Fact]
    public async Task SignInSendsTheKeyWithoutAnIdAndConnectSetsTheId()
    {
        await SignIn();
        Assert.Equal("key-1", _state.KeyOnAuth); Assert.Null(_state.IdOnAuth);
        Assert.Equal("a@example.com", _state.Auth!.Email); Assert.Equal("DEMO", _state.Auth.Server);
        Assert.Equal("grant-1", _account.GrantId);
        Assert.Equal(10000.12345678m, await _service.BalanceAsync());
        Assert.Equal(_account.Id, _state.IdOnSummary); Assert.Equal("key-1", _state.KeyOnSummary);
    }

    [Fact]
    public async Task ARefusedConnectKeepsTheReasonAndIsNotRetried()
    {
        var e = await Assert.ThrowsAsync<ApiException>(() => _account.ConnectAsync("42", "wrong"));
        Assert.Equal("GRANT_NOT_FOUND", e.Code); Assert.Equal(StatusCode.NotFound, e.StatusCode); Assert.Equal(1, _state.ConnectCalls);
        Assert.Equal("", _account.Id); Assert.Empty(_account.ConnectionIds);
    }

    [Fact]
    public async Task EveryConnectSendsANewGuidOfItsOwn()
    {
        var one = await SignIn(); var two = await Connect("42");
        Assert.True(Guid.TryParseExact(one, "D", out _)); Assert.NotEqual(one, two);
        Assert.Equal(new[] { one, two }, _state.IdsOf("Connect"));
    }

    [Fact]
    public async Task ALostConnectIsRepeatedWithTheSameId()
    {
        await Authenticate(); _state.FailConnect = 1;
        var e = await Assert.ThrowsAsync<ApiException>(() => _account.ConnectAsync("42"));
        Assert.Equal(e.ConnectionId, Assert.Single(_account.ConnectionIds)); Assert.Equal("", _account.Id); Assert.Equal(1, _state.ConnectCalls);
        var id = await Connect("42"); Assert.Equal(e.ConnectionId, id); Assert.Equal(id, Assert.Single(_account.ConnectionIds));
        Assert.NotEqual(id, await Connect("42")); // used once
    }

    [Fact]
    public async Task ALostConnectOfOneAccountIsNotReusedForAnother()
    {
        await Authenticate(); _state.FailConnect = 1;
        var e = await Assert.ThrowsAsync<ApiException>(() => _account.ConnectAsync("42"));
        Assert.NotEqual(e.ConnectionId, await ConnectOther());
    }

    [Fact]
    public async Task ARefusedConnectIsNotRepeatedWithTheSameId()
    {
        await Authenticate(); _state.FailConnect = 1; _state.ConnectStatus = Bad(StatusCode.ResourceExhausted, "SESSION_LIMIT_REACHED: 100");
        await Assert.ThrowsAsync<ApiException>(() => _account.ConnectAsync("42")); await Connect("42");
        Assert.Equal(2, _state.IdsOf("Connect").Distinct().Count()); Assert.Single(_account.ConnectionIds);
    }

    [Fact]
    public async Task ATrialUsesTheIdTheServiceReturns()
    {
        _state.ServiceChoosesIds = true; await Authenticate(); _state.FailConnect = 1;
        await Assert.ThrowsAsync<ApiException>(() => _account.ConnectAsync("42"));
        Assert.Equal("service-1", await Connect("42")); Assert.Equal("service-1", Assert.Single(_account.ConnectionIds));
    }

    [Fact]
    public async Task AFixedIdIsSentOnEveryConnect()
    {
        const string id = "0f8fad5b-d9cb-469f-a165-708677289501";
        using var a = New(id: id); await a.ConnectAsync("42", "grant-1"); await a.ConnectAsync("42", "grant-1");
        Assert.Equal(new[] { id, id }, _state.IdsOf("Connect")); Assert.Equal(id, Assert.Single(a.ConnectionIds));
        using var n = New(id: "0f8fad5bd9cb469fa165708677289501");
        Assert.Throws<ArgumentException>(() => New(id: "{0f8fad5b-d9cb-469f-a165-708677289501}")); Assert.Throws<ArgumentException>(() => New(id: "not-a-guid"));
    }

    [Fact]
    public async Task ConnectingAgainKeepsTheEarlierConnectionAndEachCanBeClosed()
    {
        var one = await SignIn(); var two = await ConnectOther();
        Assert.Equal(new[] { one, two }, _account.ConnectionIds); Assert.Equal(two, _account.Id);
        await _account.DisconnectAsync(one); Assert.Equal(two, Assert.Single(_account.ConnectionIds));
        await _account.DisconnectAsync(); Assert.Empty(_account.ConnectionIds);
        Assert.Equal(new[] { one, two }, _state.IdsOf("Disconnect"));
    }

    [Fact]
    public async Task AFailedDisconnectKeepsTheIdUnlessTheConnectionIsGone()
    {
        await SignIn(); _state.OnDisconnect = (_, _) => throw new RpcException(Bad(StatusCode.Unavailable));
        await Assert.ThrowsAsync<ApiException>(() => _account.DisconnectAsync()); Assert.Single(_account.ConnectionIds); _state.OnDisconnect = null;
        _state.ServiceChoosesIds = true; await ConnectOther();
        await Assert.ThrowsAsync<ApiException>(() => _account.DisconnectAsync("gone")); Assert.Equal(2, _account.ConnectionIds.Count);
    }

    [Fact]
    public void ABlankKeyNeverReachesTheService()
    {
        var before = Environment.GetEnvironmentVariable("MRPC_API_KEY");
        try
        {
            Environment.SetEnvironmentVariable("MRPC_API_KEY", null);
            using var a = new TradeLockerAccount("  "); Assert.True(a.IsTrial); Assert.Equal("https://tl.mrpc.pro:443", a.GrpcServer);
            Environment.SetEnvironmentVariable("MRPC_API_KEY", "from-env");
            using var b = new TradeLockerAccount(); Assert.False(b.IsTrial);
            using var c = new TradeLockerAccount("trial"); Assert.True(c.IsTrial);
        }
        finally { Environment.SetEnvironmentVariable("MRPC_API_KEY", before); }
    }

    [Theory]
    [InlineData("http://tl.mrpc.pro")] [InlineData("http://10.0.0.1:80")] [InlineData("http://localhost.example.com")] [InlineData("http://127.0.0.1@example.com")] [InlineData("ftp://localhost")] [InlineData("https://")]
    public void APlainServerIsRefusedUnlessItIsThisComputer(string server) => Assert.Throws<ArgumentException>(() => new TradeLockerAccount("k", server));

    [Theory]
    [InlineData("http://localhost:5", "http://localhost:5")] [InlineData("http://127.0.0.1:5", "http://127.0.0.1:5")] [InlineData("http://[::1]:5", "http://[::1]:5")]
    [InlineData("https://example.com", "https://example.com")] [InlineData("tl.mrpc.pro:443", "https://tl.mrpc.pro:443")]
    public void ALocalOrEncryptedServerIsAccepted(string server, string want) { using var a = new TradeLockerAccount("k", server); Assert.Equal(want, a.GrpcServer); }

    // ------------------------------------------------------------ reads and errors

    [Fact]
    public async Task ReadsAreRetriedTwiceAtMost()
    {
        _state.FailReads = 2;
        Assert.Single((await _account.SymbolsAsync()).Instruments); Assert.Equal(3, _state.SymbolsCalls);
        _state.FailReads = 5; _state.SymbolsCalls = 0;
        var e = await Assert.ThrowsAsync<ApiException>(() => _account.SymbolsAsync());
        Assert.Equal("SERVICE_STARTING", e.Code); Assert.Equal(3, _state.SymbolsCalls);
    }

    [Fact]
    public async Task ARetriedReadStaysOnItsConnection()
    {
        var one = await SignIn(); _state.FailReads = 1;
        _state.BeforeSymbols = async _ => { if (_state.SymbolsCalls == 1) await ConnectOther(); };
        await _account.SymbolsAsync();
        Assert.Equal(new[] { one, one }, _state.IdsOf("Symbols")); Assert.NotEqual(one, _account.Id);
    }

    [Fact]
    public async Task RetriesNeverPassTheTimeLimitOfTheCall()
    {
        await _account.SymbolsAsync(); _state.SymbolsCalls = 0; // the first call is slow, it must not use up the limit
        _state.FailReads = 9; _account.CallTimeout = Ms(240);
        Assert.Equal("SERVICE_STARTING", (await Assert.ThrowsAsync<ApiException>(() => _account.SymbolsAsync())).Code); Assert.Equal(1, _state.SymbolsCalls);
    }

    [Fact]
    public async Task ACancelledReadIsAlwaysAnOperationCanceledException()
    {
        using var stop = new CancellationTokenSource(); _state.BeforeSymbols = _ => { stop.Cancel(); return Task.Delay(300); };
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _account.SymbolsAsync(stop.Token));
        using var later = new CancellationTokenSource(); _state.FailReads = 9; _state.BeforeSymbols = _ => { later.CancelAfter(80); return Task.CompletedTask; };
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _account.SymbolsAsync(later.Token)); // in the pause between two tries
    }

    [Theory]
    [InlineData("REAUTHENTICATION_REQUIRED", "REAUTHENTICATION_REQUIRED")] [InlineData("RATE_LIMITED", "RATE_LIMITED")] [InlineData("HTTP_401", "HTTP_401")]
    [InlineData("GRANT_NOT_FOUND: sign in", "GRANT_NOT_FOUND")] [InlineData("Command not found.", "FailedPrecondition")] [InlineData("Two WORDS", "FailedPrecondition")]
    [InlineData("AB", "FailedPrecondition")] [InlineData("", "FailedPrecondition")] [InlineData("lower_case", "FailedPrecondition")]
    public async Task TheCodeIsTheReasonTheServiceGave(string detail, string code)
    {
        _state.ReadStatus = Bad(StatusCode.FailedPrecondition, detail);
        Assert.Equal(code, (await Assert.ThrowsAsync<ApiException>(() => _account.AccountSummaryAsync())).Code);
    }

    [Fact]
    public async Task ADisposedObjectGivesOneKindOfError()
    {
        var a = New(); a.Dispose();
        Assert.Equal("CLIENT_CLOSED", (await Assert.ThrowsAsync<ApiException>(() => a.AccountSummaryAsync())).Code);
        Assert.Equal("CLIENT_CLOSED", (await Assert.ThrowsAsync<ApiException>(() => a.ConnectAsync("42", "grant-1"))).Code); Assert.Empty(a.ConnectionIds);
        var e = await Assert.ThrowsAsync<ApiException>(() => a.OrderSendAsync(new PlaceOrderRequest { ClientRequestId = "my-request-3" }));
        Assert.Equal(("CLIENT_CLOSED", "my-request-3"), (e.Code, e.ClientRequestId)); Assert.Equal(0, _state.SendCalls);
        Assert.Equal("CLIENT_CLOSED", (await Assert.ThrowsAsync<ApiException>(async () => { await foreach (var _ in a.OnTradeAsync()) { } })).Code);
    }

    [Fact]
    public async Task HistoryAndBarsHaveLimitsAndADefault()
    {
        var to = DateTimeOffset.UtcNow; var from = to.AddDays(-31);
        Assert.True((await _service.HistoryAsync(from, to)).HasMore); Assert.Equal(1000, _state.LastHistory!.Limit);
        Assert.Equal(from.ToUnixTimeMilliseconds(), _state.LastHistory.FromMs); Assert.Equal(to.ToUnixTimeMilliseconds(), _state.LastHistory.ToMs);
        await _service.BarsAsync("eurusd", "M5", from, to, 10);
        Assert.Equal(("7", "M5", 10), (_state.LastBars!.SymbolId, _state.LastBars.Period, _state.LastBars.Limit));
        await Assert.ThrowsAsync<ArgumentException>(() => _service.BarsAsync("EURUSD", "M2", from, to));
        await Assert.ThrowsAsync<ArgumentException>(() => Task.Run(() => _service.HistoryAsync(from.AddSeconds(-1), to)));
        await Assert.ThrowsAsync<ArgumentException>(() => Task.Run(() => _service.HistoryAsync(to, from)));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => Task.Run(() => _service.HistoryAsync(from, to, 0)));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _service.BarsAsync("EURUSD", "M5", from, to, 1001));
    }

    // ------------------------------------------------------------ symbols

    [Fact]
    public async Task SymbolsBelongToTheConnection()
    {
        var one = await SignIn(); await _sugar.BuyMarketAsync("EURUSD", 1m); Assert.Equal("7", _state.LastOrder!.SymbolId);
        var two = await ConnectOther(); _state.SymbolsOf[two] = new() { new() { Id = "99", Name = "EURUSD" }, new() { Id = "7", Name = "XAUUSD" } };
        await _sugar.BuyMarketAsync("EURUSD", 1m); Assert.Equal("99", _state.LastOrder!.SymbolId);
        _state.Positions.Add(Pos("gold", "7")); _state.Positions.Add(Pos("euro", "99"));
        Assert.Equal("euro", Assert.Single(await _service.PositionsAsync("EURUSD")).Id);
        await _sugar.BuyMarketAsync("EURUSD", 1m);
        Assert.Equal(new[] { one, two }, _state.IdsOf("Symbols")); Assert.Equal(new[] { one, two, two }, _state.IdsOf("OrderSend"));
    }

    [Fact]
    public async Task AnEmptyListIsNeverKeptAndAMissIsReadOnceMore()
    {
        _state.EmptySymbolLists = 2;
        Assert.Equal("SYMBOL_NOT_FOUND", (await Assert.ThrowsAsync<ApiException>(() => _service.SymbolAsync("EURUSD"))).Code);
        Assert.Equal("7", (await _service.SymbolAsync("EURUSD")).Id); Assert.Equal(3, _state.SymbolsCalls);
        _state.Symbols.Add(new() { Id = "8", Name = "NEW" });
        Assert.Equal("8", (await _service.SymbolAsync("NEW")).Id); Assert.Equal(4, _state.SymbolsCalls);
        await _service.SymbolAsync("EURUSD"); Assert.Equal(4, _state.SymbolsCalls);
        await Assert.ThrowsAsync<ApiException>(() => _service.SymbolAsync("NOPE")); Assert.Equal(5, _state.SymbolsCalls);
    }

    [Fact]
    public async Task AnAmbiguousNameSendsNothing()
    {
        _state.Symbols = new() { new() { Id = "1", Name = "Dup" }, new() { Id = "2", Name = "DUP" }, new() { Id = "3", Name = "Same" }, new() { Id = "4", Name = "Same" }, new() { Id = "5", Name = "7" }, new() { Id = "7", Name = "Seven" }, new() { Id = "8", Name = "Only" } };
        foreach (var name in new[] { "dup", "Same", "same" })
            Assert.Equal("SYMBOL_AMBIGUOUS", (await Assert.ThrowsAsync<ApiException>(() => _sugar.BuyMarketAsync(name, 1m))).Code);
        Assert.Equal(0, _state.SendCalls);
        Assert.Equal("1", (await _service.SymbolAsync("Dup")).Id); Assert.Equal("2", (await _service.SymbolAsync("DUP")).Id); Assert.Equal("8", (await _service.SymbolAsync("ONLY")).Id);
        Assert.Equal("5", (await _service.SymbolAsync("7")).Id); Assert.Equal("7", (await _service.SymbolByIdAsync("7")).Id); Assert.Equal("8", (await _service.SymbolAsync("8")).Id);
        await Assert.ThrowsAsync<ApiException>(() => _service.SymbolByIdAsync("Only"));
    }

    // ------------------------------------------------------------ one operation, one connection

    [Fact]
    public async Task AnOrderStaysOnTheConnectionItStartedOn()
    {
        var one = await SignIn(); _state.BeforeSymbols = _ => ConnectOther();
        var c = await _sugar.BuyMarketAsync("EURUSD", 1m);
        Assert.Equal(new[] { one }, _state.IdsOf("OrderSend")); Assert.Equal(one, c.ConnectionId); Assert.NotEqual(one, _account.Id);
    }

    [Fact]
    public async Task ACloseStaysOnTheConnectionItStartedOn()
    {
        var one = await SignIn(); _state.Positions.Add(Pos("p1")); _state.Positions.Add(Pos("p2"));
        _state.BeforePositions = _ => ConnectOther(); await _sugar.CloseAsync("p1");
        var two = _account.Id; _state.BeforePositions = null;
        _state.OnClose = _ => { ConnectOther().Wait(); return new Command { State = CommandState.Completed }; };
        await _sugar.CloseAllAsync();
        Assert.Equal(new[] { one, two, two }, _state.IdsOf("PositionClose"));
    }

    [Fact]
    public async Task QuotesBarsAndPositionsStayOnTheConnectionTheyStartedOn()
    {
        var one = await SignIn(); _state.BeforeSymbols = async _ => { _state.BeforeSymbols = null; await ConnectOther(); };
        await _service.QuoteAsync("EURUSD"); Assert.Equal(new[] { one }, _state.IdsOf("Quote"));
        await _account.ConnectAsync("42"); var three = _account.Id; _state.BeforeSymbols = async _ => { _state.BeforeSymbols = null; await ConnectOther(); };
        await _service.BarsAsync("EURUSD", "M1", DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow); Assert.Equal(new[] { three }, _state.IdsOf("Bars"));
        await _account.ConnectAsync("42"); var five = _account.Id; _state.BeforeSymbols = async _ => { _state.BeforeSymbols = null; await ConnectOther(); };
        await _service.PositionsAsync("EURUSD"); Assert.Equal(new[] { five }, _state.IdsOf("OpenedOrders"));
    }

    [Fact]
    public async Task AStreamStaysOnTheConnectionItStartedOn()
    {
        var one = await SignIn(); _state.StreamScript.Add(async (w, _) => { await w.WriteAsync(new StreamEvent { Sequence = 1 }); throw new RpcException(Bad(StatusCode.Unavailable)); });
        var told = new List<StreamReconnect>(); _account.StreamReconnecting += told.Add; var n = 0; var stream = _account.OnTradeAsync();
        await ConnectOther(); // before the first event, and it must not matter
        await foreach (var _ in stream) if (++n == 3) break;
        Assert.Equal(new[] { one, one, one }, _state.IdsOf("Stream")); Assert.All(told, t => Assert.Equal((one, "OnTrade"), (t.ConnectionId, t.Stream)));
    }

    [Fact]
    public async Task WaitingAndResolvingAskTheConnectionThatSentTheTrade()
    {
        var one = await SignIn(); _state.SendState = CommandState.Submitted; var c = await _sugar.BuyMarketAsync("EURUSD", 1m); var lost = await LoseAnOrder();
        Assert.Equal(one, lost.ConnectionId); Assert.Contains(lost.ClientRequestId, lost.Message);
        var two = await ConnectOther();
        await _service.WaitForResultAsync(c); await _service.ResolveOutcomeAsync(lost);
        _state.SendState = CommandState.ExecutionUnknown; var unknown = await _sugar.BuyMarketAsync("EURUSD", 1m); await Connect("42");
        var settled = await _service.ResolveOutcomeAsync(unknown); Assert.Equal(two, settled!.ConnectionId);
        await _account.GetCommandAsync("OrderSend", "my-request-1", one);
        Assert.Equal(new[] { one, one, two, one }, _state.IdsOf("GetCommand"));
    }

    // ------------------------------------------------------------ trades: exactly once, and what a lost answer looks like

    [Theory]
    [InlineData(StatusCode.Unavailable)] [InlineData(StatusCode.DeadlineExceeded)] [InlineData(StatusCode.Unknown)] [InlineData(StatusCode.Internal)] [InlineData(StatusCode.Cancelled)]
    public async Task ATradeThatLostItsAnswerIsNeverSentAgain(StatusCode code)
    {
        var id = await SignIn(); _state.SendFailure = code; _state.SendDetail = "SERVICE_STARTING: wait"; // a service being updated can say this after the trade ran
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _sugar.BuyMarketAsync("EURUSD", 1000m));
        Assert.Equal(1, _state.SendCalls); Assert.Equal("OrderSend", e.Operation); Assert.Equal("TRADE_OUTCOME_UNKNOWN", e.Code); Assert.Equal(id, e.ConnectionId);
        Assert.Equal(_state.LastOrder!.ClientRequestId, e.ClientRequestId); Assert.Equal(32, e.ClientRequestId.Length);
        var command = await _service.ResolveOutcomeAsync(e);
        Assert.Equal(CommandState.Completed, command!.State); Assert.Equal(e.ClientRequestId, command.ClientRequestId); Assert.Equal(1, _state.SendCalls);
    }

    public static IEnumerable<object[]> EveryTradeAndStatus() =>
        from op in new[] { "OrderCancel", "OrderModify", "PositionClose", "PositionModify" }
        from code in new[] { StatusCode.Unavailable, StatusCode.DeadlineExceeded, StatusCode.Unknown, StatusCode.Internal, StatusCode.Cancelled }
        select new object[] { op, code };
    public static IEnumerable<object[]> EveryTrade() => new[] { "OrderSend", "OrderCancel", "OrderModify", "PositionClose", "PositionModify" }.Select(x => new object[] { x });

    private static Task<Command> SendTrade(TradeLockerAccount a, string operation, string id = "", CancellationToken ct = default) => operation switch
    {
        "OrderSend" => a.OrderSendAsync(new PlaceOrderRequest { ClientRequestId = id, Type = "market" }, ct),
        "OrderCancel" => a.OrderCancelAsync(new CancelOrderRequest { ClientRequestId = id, OrderId = "1" }, ct),
        "OrderModify" => a.OrderModifyAsync(new ModifyOrderRequest { ClientRequestId = id, OrderId = "1" }, ct),
        "PositionClose" => a.PositionCloseAsync(new ClosePositionRequest { ClientRequestId = id, PositionId = "1" }, ct),
        _ => a.PositionModifyAsync(new ModifyPositionRequest { ClientRequestId = id, PositionId = "1" }, ct),
    };

    [Theory]
    [MemberData(nameof(EveryTradeAndStatus))]
    public async Task TheOtherTradesAreNeverSentAgainEither(string operation, StatusCode code)
    {
        _state.SendFailure = code;
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => SendTrade(_account, operation));
        Assert.Equal(1, _state.SendCalls); Assert.Equal(operation, e.Operation); Assert.Equal(_state.LastRequestId, e.ClientRequestId);
    }

    [Theory]
    [MemberData(nameof(EveryTrade))]
    public async Task ARefusalIsAnOrdinaryErrorThatCarriesTheIds(string operation)
    {
        var id = await SignIn(); _state.SendFailure = StatusCode.PermissionDenied; _state.SendDetail = "API_KEY_READ_ONLY: no trading";
        var e = await Assert.ThrowsAsync<ApiException>(() => SendTrade(_account, operation, "my-request-7"));
        Assert.Equal(("API_KEY_READ_ONLY", operation, "my-request-7", id), (e.Code, e.Operation, e.ClientRequestId, e.ConnectionId)); Assert.Equal(1, _state.SendCalls);
    }

    [Theory]
    [InlineData(StatusCode.InvalidArgument, "bad", false)] [InlineData(StatusCode.PermissionDenied, "API key does not allow trading.", false)] [InlineData(StatusCode.AlreadyExists, "other payload", false)]
    [InlineData(StatusCode.ResourceExhausted, "AUTHORITY_BUSY: wait", false)] [InlineData(StatusCode.Aborted, "SOME_REASON", false)]
    [InlineData(StatusCode.ResourceExhausted, "Bandwidth exhausted", true)] [InlineData(StatusCode.Aborted, "", true)] [InlineData(StatusCode.DataLoss, "", true)]
    public async Task OnlyAReasonOrAnOrdinaryStatusIsARefusal(StatusCode code, string detail, bool unknown)
    {
        _state.SendFailure = code; _state.SendDetail = detail;
        var e = await Assert.ThrowsAnyAsync<ApiException>(() => SendTrade(_account, "OrderSend"));
        Assert.Equal(unknown, e is TradeOutcomeUnknownException); Assert.Equal(_state.LastRequestId, e.ClientRequestId);
    }

    [Fact]
    public async Task ATradeTheCallerCancelsKeepsItsRequestId()
    {
        _state.Hang = true;
        using var stop = new CancellationTokenSource(300);
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => SendTrade(_account, "OrderSend", "my-request-9", stop.Token));
        Assert.Equal("my-request-9", e.ClientRequestId); Assert.Equal(1, _state.SendCalls);
    }

    [Fact]
    public async Task ATradeCancelledBeforeItWasSentSaysSo()
    {
        using var stop = new CancellationTokenSource(); stop.Cancel();
        var e = await Assert.ThrowsAsync<ApiException>(() => SendTrade(_account, "OrderSend", "my-request-8", stop.Token));
        Assert.Equal(("CANCELLED_BEFORE_SENDING", "my-request-8"), (e.Code, e.ClientRequestId));
        using var later = new CancellationTokenSource(); _state.BeforeSymbols = _ => { later.Cancel(); return Task.Delay(200); };
        e = await Assert.ThrowsAsync<ApiException>(() => _service.OrderAsync("EURUSD", "buy", "market", 1m, clientRequestId: "my-request-8", ct: later.Token));
        Assert.Equal(("CANCELLED_BEFORE_SENDING", "my-request-8"), (e.Code, e.ClientRequestId)); Assert.Equal(0, _state.SendCalls);
    }

    [Fact]
    public async Task ErrorsBeforeATradeCarryTheRequestIdToo()
    {
        Assert.Equal(("SYMBOL_NOT_FOUND", "OrderSend", "my-request-6"), await Ids(() => _service.OrderAsync("NOPE", "buy", "market", 1m, clientRequestId: "my-request-6")));
        Assert.Equal(32, (await Assert.ThrowsAsync<ApiException>(() => _sugar.CloseAsync("gone"))).ClientRequestId.Length);
        _state.FailPositions = true;
        Assert.Equal(("HTTP_401", "OrderSend", "my-request-6"), await Ids(() => _service.MarketAndWaitAsync("EURUSD", "buy", 1m, "my-request-6")));
        Assert.Equal("PositionClose", (await Assert.ThrowsAsync<ApiException>(() => _sugar.CloseAsync("p1"))).Operation);
        Assert.Equal(0, _state.SendCalls);
        static async Task<(string, string, string)> Ids(Func<Task> f) { var e = await Assert.ThrowsAsync<ApiException>(f); return (e.Code, e.Operation, e.ClientRequestId); }
    }

    [Fact]
    public async Task ATradeThatTimesOutIsUnknown()
    {
        _state.Hang = true; _account.CallTimeout = Ms(300);
        await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => SendTrade(_account, "OrderSend"));
        Assert.Equal(1, _state.SendCalls);
    }

    [Fact]
    public async Task DisposingDuringATradeIsUnknown()
    {
        _state.Hang = true; using var a = New(); var t = SendTrade(a, "OrderSend", "my-request-5");
        while (_state.SendCalls == 0) await Task.Delay(10);
        a.Dispose(); Assert.Equal("my-request-5", (await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => t)).ClientRequestId);
    }

    [Fact]
    public async Task AnEmptyAnswerIsUnknownToo()
    {
        _state.EmptyAnswer = true;
        await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => SendTrade(_account, "OrderSend"));
    }

    [Theory]
    [InlineData("short")] [InlineData("has space 1")] [InlineData("bad/char/12")]
    public async Task ABadRequestIdIsRefusedBeforeAnythingIsSent(string id)
    {
        await Assert.ThrowsAsync<ArgumentException>(() => Task.Run(() => SendTrade(_account, "OrderSend", id)));
        await Assert.ThrowsAsync<ArgumentException>(() => _service.OrderAsync("EURUSD", "buy", "market", 1m, clientRequestId: id));
        Assert.Equal(0, _state.SendCalls);
    }

    // ------------------------------------------------------------ waiting

    [Theory]
    [InlineData(CommandState.Accepted)] [InlineData(CommandState.Dispatching)] [InlineData(CommandState.Submitted)] [InlineData(CommandState.ExecutionUnknown)]
    public async Task WaitingAsksUntilTheResultIsFinalAndNeverClaimsSuccess(CommandState open)
    {
        _state.SendState = open; _state.CommandState = open; _state.SendOrderId = _state.CommandOrderId = "o1"; // a market order never counts as resting
        var c = await _sugar.BuyMarketAsync("EURUSD", 1m);
        var last = await _service.WaitForResultAsync(c, Ms(2600)); Assert.Equal(open, last.State); Assert.True(_state.GetCommandCalls >= 3);
        Assert.Equal(open, (await _service.ResolveOutcomeAsync(c, Ms(300)))!.State);
        var t = _service.WaitForResultAsync(c); await Task.Delay(400); _state.CommandState = CommandState.Completed; _state.CommandPositionId = "p9";
        Assert.Equal((CommandState.Completed, "p9"), ((await t).State, (await t).PositionId));
        Assert.Equal(1, _state.SendCalls);
    }

    [Fact]
    public async Task AMarketOrderIsWaitedForLongerThanARestingOne()
    {
        _state.SendState = _state.CommandState = CommandState.Submitted; _state.SendOrderId = _state.CommandOrderId = "o1"; // what TradeLocker answers first
        var t = _service.WaitForResultAsync(await _sugar.BuyMarketAsync("EURUSD", 1m)); await Task.Delay(7500); Assert.False(t.IsCompleted); // a resting order ends after about 4 s
        _state.CommandState = CommandState.Completed; Assert.Equal(CommandState.Completed, (await t).State);
    }

    [Theory]
    [InlineData(CommandState.Completed)] [InlineData(CommandState.Rejected)] [InlineData(CommandState.ExpiredBeforeDispatch)]
    public async Task AFinalResultIsNotAskedAgain(CommandState state)
    {
        _state.SendState = state; var c = await _sugar.BuyMarketAsync("EURUSD", 1m);
        Assert.Same(c, await _service.WaitForResultAsync(c)); Assert.Same(c, await _service.ResolveOutcomeAsync(c)); Assert.Equal(0, _state.GetCommandCalls);
        _state.CommandState = state; Assert.Equal(state, (await _service.WaitForResultAsync("OrderSend", c.ClientRequestId)).State); Assert.Equal(1, _state.GetCommandCalls);
    }

    [Theory]
    [InlineData(StatusCode.Unavailable, "")] [InlineData(StatusCode.DeadlineExceeded, "")] [InlineData(StatusCode.FailedPrecondition, "RATE_LIMITED")] [InlineData(StatusCode.ResourceExhausted, "AUTHORITY_BUSY: wait")]
    public async Task WaitingGoesOnWhileTheServiceIsAway(StatusCode code, string detail)
    {
        _state.SendState = CommandState.Submitted; var c = await _sugar.BuyMarketAsync("EURUSD", 1m);
        _state.GetCommandStatus = Bad(code, detail); _state.FailGetCommand = 5;
        Assert.Equal(CommandState.Completed, (await _service.WaitForResultAsync(c)).State);
        _state.FailGetCommand = int.MaxValue; Assert.Same(c, await _service.WaitForResultAsync(c, Ms(1500))); // never reached: the command as it was
        Assert.Same(c, await _service.ResolveOutcomeAsync(c, Ms(500)));
    }

    [Fact]
    public async Task WaitingEndsOnARealError()
    {
        _state.SendState = CommandState.Submitted; var c = await _sugar.BuyMarketAsync("EURUSD", 1m);
        _state.GetCommandStatus = Bad(StatusCode.PermissionDenied, "INSUFFICIENT_FUNDS: top up"); _state.FailGetCommand = 1;
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _service.WaitForResultAsync(c)); Assert.Equal(("INSUFFICIENT_FUNDS", c.ClientRequestId, "OrderSend"), (e.QuestionError!.Code, e.ClientRequestId, e.Operation));
        _state.FailGetCommand = 1; Assert.Equal("INSUFFICIENT_FUNDS", (await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _service.ResolveOutcomeAsync(c))).QuestionError!.Code);
        var lost = await LoseAnOrder(); _state.FailGetCommand = 1; Assert.Same(lost, await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _service.ResolveOutcomeAsync(lost))); Assert.Equal("INSUFFICIENT_FUNDS", lost.QuestionError!.Code);
    }

    [Fact]
    public async Task ARestingOrderIsNotWaitedForForever()
    {
        _state.SendState = _state.CommandState = CommandState.Submitted; _state.SendOrderId = _state.CommandOrderId = "o1"; var clock = System.Diagnostics.Stopwatch.StartNew();
        var c = await _service.WaitForResultAsync(await _sugar.BuyLimitAsync("EURUSD", 1m, 1m));
        Assert.Equal((CommandState.Submitted, "o1"), (c.State, c.OrderId)); Assert.True(_state.GetCommandCalls >= 1);
        await _service.WaitForResultAsync("OrderSend", c.ClientRequestId, pendingOrder: true);
        _state.SendFailure = StatusCode.Unavailable;
        var lost = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _sugar.SellStopAsync("EURUSD", 1m, 1m));
        Assert.Equal(CommandState.Submitted, (await _service.ResolveOutcomeAsync(lost))!.State);
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(20), "took " + clock.Elapsed);
    }

    [Fact]
    public async Task NoRecordIsNullOnlyForThatAnswerAfterWaiting()
    {
        var lost = await LoseAnOrder(); _state.GetCommandStatus = Bad(StatusCode.NotFound, "Command not found."); _state.FailGetCommand = 2;
        Assert.Equal(CommandState.Completed, (await _service.ResolveOutcomeAsync(lost))!.State); // the trade reached the service a moment later
        _state.FailGetCommand = int.MaxValue; Assert.Null(await _service.ResolveOutcomeAsync(lost, Ms(600)));
        _state.GetCommandStatus = Bad(StatusCode.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: connect again");
        Assert.Same(lost, await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _service.ResolveOutcomeAsync(lost, Ms(600)))); Assert.Equal("TERMINAL_INSTANCE_NOT_FOUND", lost.QuestionError!.Code);
        Assert.Equal(1, _state.SendCalls);
    }

    [Fact]
    public async Task ResolvingThrowsTheSameExceptionWhenTheServiceCannotBeReached()
    {
        var lost = await LoseAnOrder(); _state.FailGetCommand = int.MaxValue;
        Assert.Same(lost, await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _service.ResolveOutcomeAsync(lost, Ms(1500)))); Assert.Equal(1, _state.SendCalls);
        _state.FailGetCommand = 6; Assert.Equal(CommandState.Completed, (await _service.ResolveOutcomeAsync(lost))!.State);
    }

    [Fact]
    public void TheDefaultWaitIsLongerThanTheServiceWorksOnATrade() => Assert.Equal(TimeSpan.FromSeconds(45), TradeLockerService.DefaultWait);

    // ------------------------------------------------------------ market order and its position

    [Fact]
    public async Task AMarketOrderReturnsTheRealSizeOfItsPosition()
    {
        _state.Positions.Add(Pos("old")); _state.SendPositionId = "new"; _state.AfterSend = () => { lock (_state.Positions) _state.Positions.Add(Pos("new", size: "500")); };
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 1000m);
        Assert.Equal(("new", 500m, CommandState.Completed), (r.Position!.Id, r.Size, r.Command.State)); Assert.Contains("500", r.ToString());
    }

    [Theory]
    [InlineData("700")] [InlineData("5000")] [InlineData("300")]
    public async Task APositionWithoutTheBrokersIdIsNeverTakenAsOurs(string size)
    {
        _state.Positions.Add(Pos("old")); _state.Positions.Add(Pos("other", "8")); _state.AfterSend = () => { lock (_state.Positions) { _state.Positions.Add(Pos("foreign", size: size)); _state.Positions.Add(Pos("gold", "8")); } };
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 700m); // killed: COMPLETED without a position id, while another trade opens one
        Assert.Null(r.Position); Assert.Null(r.Filled); Assert.Null(r.Size); Assert.Equal("foreign", Assert.Single(r.Candidates).Id); Assert.Contains("cannot be told", r.ToString()); Assert.Empty(r.OlderChanged);
    }

    [Fact]
    public async Task APositionThatAppearsLaterIsNotTakenEither()
    {
        _state.AfterSend = () => _ = Task.Run(async () => { await Task.Delay(2000); lock (_state.Positions) _state.Positions.Add(Pos("foreign", size: "500")); });
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m); Assert.Null(r.Position); Assert.Equal("foreign", Assert.Single(r.Candidates).Id);
    }

    [Theory]
    [InlineData(true)] [InlineData(false)]
    public async Task FilledIsNeverMoreThanOrdered(bool netted)
    {
        if (netted) _state.Positions.Add(Pos("p", size: "1000")); _state.SendPositionId = "p"; _state.AfterSend = () => { lock (_state.Positions) { _state.Positions.Clear(); _state.Positions.Add(Pos("p", size: "7000")); } };
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 1000m); Assert.Equal("p", r.Position!.Id); Assert.Null(r.Filled); Assert.Equal(netted, r.ExistedBefore);
    }

    [Fact]
    public async Task TheConfirmedPositionCountsAsTheBrokersId()
    {
        _state.SendConfirmed = Pos("c9", size: "400"); _state.AfterSend = () => { lock (_state.Positions) { _state.Positions.Add(Pos("foreign", size: "400")); _state.Positions.Add(Pos("c9", size: "400")); } };
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 400m); Assert.Equal(("c9", 400m), (r.Position!.Id, r.Filled)); Assert.Equal(2, r.Candidates.Count);
    }

    [Fact]
    public async Task ARejectedOrderNeverGetsAPosition()
    {
        _state.SendState = CommandState.Rejected; _state.SendPositionId = "foreign"; _state.AfterSend = () => { lock (_state.Positions) _state.Positions.Add(Pos("foreign", size: "500")); };
        Assert.Null((await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m)).Position);
    }

    [Theory]
    [InlineData("gone", "")] [InlineData("gone", "net")] [InlineData("smaller", "")] [InlineData("smaller", "net")]
    public async Task AnOlderPositionThatIsGoneOrSmallerIsReported(string how, string id)
    {
        _state.Positions.Add(Pos("net", size: "1000")); _state.SendPositionId = id; _state.AfterSend = () => { lock (_state.Positions) { _state.Positions.Clear(); if (how == "smaller") _state.Positions.Add(Pos("net", size: "400")); } };
        var r = await _sugar.SellMarketAndWaitAsync("EURUSD", 1000m);
        Assert.True(r.ExistedBefore); Assert.Null(r.Filled); if (how == "smaller" && id == "net") { Assert.Equal("net", r.Position!.Id); Assert.Contains("cannot tell", r.ToString()); }
        else { Assert.Null(r.Position); Assert.Equal("net", Assert.Single(r.OlderChanged)); Assert.Contains("an older position changed, cannot tell what this order did", r.ToString()); }
    }

    [Fact]
    public async Task NothingChangedIsStillNothing()
    {
        _state.Positions.Add(Pos("old")); var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 1000m); // killed
        Assert.Null(r.Position); Assert.False(r.ExistedBefore); Assert.Empty(r.OlderChanged); Assert.Empty(r.Candidates); Assert.Contains("no position", r.ToString());
    }

    [Fact]
    public async Task AGrownPositionIsFoundToo()
    {
        _state.Positions.Add(Pos("net", size: "1000")); _state.SendPositionId = "net"; _state.AfterSend = () => { lock (_state.Positions) _state.Positions[0] = Pos("net", size: "1500"); };
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m); Assert.Equal(("net", 1500m), (r.Position!.Id, r.Size));
    }

    [Fact]
    public async Task TwoNewPositionsAreNotGuessed()
    {
        _state.AfterSend = () => { lock (_state.Positions) { _state.Positions.Add(Pos("a")); _state.Positions.Add(Pos("b")); } };
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m); Assert.Null(r.Position); Assert.Equal(2, r.Candidates.Count); Assert.Null(r.Size);
    }

    [Fact]
    public async Task ACompletedOrderWithoutAPositionSaysSo()
    {
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m);
        Assert.Null(r.Position); Assert.Null(r.ReadError); Assert.Empty(r.Candidates); Assert.Contains("no position", r.ToString());
    }

    [Fact]
    public async Task ARejectedOrderHasNoPosition()
    {
        _state.SendState = CommandState.Rejected; var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m);
        Assert.Equal(CommandState.Rejected, r.Command.State); Assert.Null(r.Position); Assert.Equal(1, _state.PositionReads);
    }

    [Fact]
    public async Task TheCommandIsKeptWhenSomethingFailsAfterTheOrder()
    {
        _state.AfterSend = () => _state.FailPositions = true;
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m);
        Assert.Equal((CommandState.Completed, "HTTP_401"), (r.Command.State, r.ReadError!.Code)); Assert.Contains("may be open", r.ToString());
        _state.FailPositions = false; _state.SendState = CommandState.Submitted; _state.GetCommandStatus = Bad(StatusCode.PermissionDenied, "INSUFFICIENT_FUNDS: x"); _state.FailGetCommand = 1;
        Assert.Equal(CommandState.Submitted, (await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m)).Command.State);
    }

    [Fact]
    public async Task ALostMarketOrderIsResolvedAndNeverSentAgain()
    {
        _state.SendFailure = StatusCode.Unavailable; _state.CommandPositionId = "new"; _state.AfterSend = () => { lock (_state.Positions) _state.Positions.Add(Pos("new")); };
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m); Assert.Equal("new", r.Position!.Id); Assert.Equal(1, _state.SendCalls);
        _state.AfterSend = null; _state.GetCommandStatus = Bad(StatusCode.NotFound, "Command not found."); _state.FailGetCommand = int.MaxValue;
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _sugar.BuyMarketAndWaitAsync("EURUSD", 500m, Ms(500))); Assert.Equal(_state.LastRequestId, e.ClientRequestId);
        Assert.Equal(2, _state.SendCalls);
    }

    [Fact]
    public async Task AMarketOrderWithWaitStaysOnItsConnection()
    {
        var one = await SignIn(); _state.SendState = CommandState.Submitted; _state.CommandPositionId = "new"; _state.BeforeSymbols = async _ => { _state.BeforeSymbols = null; await ConnectOther(); };
        _state.AfterSend = () => { lock (_state.Positions) _state.Positions.Add(Pos("new")); ConnectOther().Wait(); };
        Assert.Equal("new", (await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m)).Position!.Id);
        foreach (var m in new[] { "OrderSend", "OpenedOrders", "GetCommand" }) Assert.Equal(new[] { one }, _state.IdsOf(m).Distinct());
    }

    // ------------------------------------------------------------ orders and closes

    [Fact]
    public async Task OrdersCarryExactDecimalsAndTheCallersRequestId()
    {
        await _service.OrderAsync("eurusd", "buy", "limit", 1000.5m, 1.00001m, 0.00001m, null, "my-request-1");
        var o = _state.LastOrder!;
        Assert.Equal(("7", "buy", "limit", "1000.5", "1.00001", "0.00001", "my-request-1"), (o.SymbolId, o.Side, o.Type, o.Quantity.Value, o.Price.Value, o.StopLoss.Value, o.ClientRequestId));
        Assert.Null(o.TakeProfit);
    }

    [Fact]
    public async Task BadOrdersAreRefusedBeforeAnythingIsSent()
    {
        await Assert.ThrowsAsync<ArgumentException>(() => _service.OrderAsync("EURUSD", "long", "market", 1m));
        await Assert.ThrowsAsync<ArgumentException>(() => _service.OrderAsync("EURUSD", "buy", "limit", 1m));
        await Assert.ThrowsAsync<ArgumentException>(() => _service.OrderAsync("EURUSD", "buy", "market", 1m, 1m));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _service.OrderAsync("EURUSD", "buy", "limit", 1m, -1m));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _service.OrderAsync("EURUSD", "buy", "market", 0m));
        await Assert.ThrowsAsync<ArgumentException>(() => _sugar.ProtectAsync("p1")); await Assert.ThrowsAsync<ArgumentException>(() => _sugar.ProtectAsync("", 1m));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _sugar.ProtectAsync("p1", 0m)); await Assert.ThrowsAsync<ArgumentException>(() => _sugar.ClearProtectionAsync("p1", false, false));
        await Assert.ThrowsAsync<ArgumentException>(() => _sugar.CloseAsync("")); await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _sugar.CloseAsync("p1", 0m));
        Assert.Equal("SYMBOL_NOT_FOUND", (await Assert.ThrowsAsync<ApiException>(() => _service.OrderAsync("NOPE", "buy", "market", 1m))).Code);
        Assert.Equal(0, _state.SendCalls);
    }

    [Fact]
    public async Task ClosingAWholePositionSendsItsSize()
    {
        _state.Positions.Add(Pos("p1")); _state.Positions.Add(Pos("p2", size: null));
        await _sugar.CloseAsync("p1"); Assert.Equal("1500", Assert.Single(_state.Closes).Quantity.Value);
        Assert.Equal("POSITION_NOT_FOUND", (await Assert.ThrowsAsync<ApiException>(() => _sugar.CloseAsync("gone"))).Code);
        Assert.Equal("POSITION_SIZE_UNKNOWN", (await Assert.ThrowsAsync<ApiException>(() => _sugar.CloseAsync("p2"))).Code);
        Assert.Single(_state.Closes);
    }

    [Fact]
    public async Task CloseAllReturnsOneResultPerPositionAndGoesOnAfterARefusal()
    {
        _state.Positions.AddRange(new[] { Pos("p1"), Pos("p2"), Pos("nosize", size: null), Pos("p3", size: "7") });
        _state.OnClose = r => r.PositionId == "p2" ? throw new RpcException(Bad(StatusCode.FailedPrecondition, "MARKET_CLOSED")) : new Command { State = r.PositionId == "p1" ? CommandState.Rejected : CommandState.Completed };
        var all = await _sugar.CloseAllAsync();
        Assert.Equal(new[] { "p1", "p2", "nosize", "p3" }, all.Select(x => x.PositionId)); Assert.All(all, x => { Assert.True(x.Attempted); Assert.False(x.IsUnknown); });
        Assert.Equal(CommandState.Rejected, all[0].Command!.State); Assert.Equal("MARKET_CLOSED", all[1].Error!.Code); Assert.Equal("POSITION_SIZE_UNKNOWN", all[2].Error!.Code); Assert.Equal(CommandState.Completed, all[3].Command!.State);
        Assert.Equal(_state.Closes.Select(x => x.ClientRequestId), new[] { all[0], all[1], all[3] }.Select(x => x.ClientRequestId)); Assert.Equal(new[] { "1500", "1500", "7" }, _state.Closes.Select(x => x.Quantity.Value));
    }

    [Theory]
    [InlineData(true)] [InlineData(false)]
    public async Task CloseAllStopsAfterAnUnknownOutcomeAndLosesNothing(bool exception)
    {
        _state.Positions.AddRange(new[] { Pos("p1"), Pos("p2"), Pos("p3"), Pos("p4") });
        _state.OnClose = r => r.PositionId != "p2" ? new Command { State = CommandState.Completed } : exception ? throw new RpcException(Bad(StatusCode.Unavailable)) : new Command { State = CommandState.ExecutionUnknown };
        var all = await _sugar.CloseAllAsync();
        Assert.Equal(new[] { true, true, false, false }, all.Select(x => x.Attempted)); Assert.Equal(new[] { false, true, false, false }, all.Select(x => x.IsUnknown));
        Assert.Equal(_state.Closes.Select(x => x.ClientRequestId), all.Take(2).Select(x => x.ClientRequestId)); Assert.Equal(2, _state.Closes.Count);
        Assert.Equal(CommandState.Completed, all[0].Command!.State); Assert.Contains("not tried", all[3].ToString());
        if (exception) Assert.Equal(all[1].ClientRequestId, Assert.IsType<TradeOutcomeUnknownException>(all[1].Error).ClientRequestId);
    }

    [Fact]
    public async Task CancellingCloseAllWhileACloseIsOnItsWayThrowsTheUnknownOutcomeWithAllResults()
    {
        _state.Positions.AddRange(new[] { Pos("p1"), Pos("p2"), Pos("p3") }); using var stop = new CancellationTokenSource();
        _state.OnClose = r => { if (r.PositionId == "p2") { stop.Cancel(); Thread.Sleep(300); } return new Command { State = CommandState.Completed }; };
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => _sugar.CloseAllAsync(null, stop.Token));
        Assert.Equal(new[] { true, true, false }, e.Results.Select(x => x.Attempted)); Assert.Equal(CommandState.Completed, e.Results[0].Command!.State);
        Assert.Equal(e.ClientRequestId, e.Results[1].ClientRequestId); Assert.Equal(2, _state.Closes.Count);
    }

    // CloseAll walks over the positions one by one. These tests hand it a list that does something between two of them: an exact moment, no clock.
    private static IEnumerable<Position> Walk(params object[] steps) { foreach (var s in steps) if (s is Position p) yield return p; else ((Action)s)(); }
    private async Task<IReadOnlyList<CloseResult>> CloseEach(TradeLockerAccount a, IEnumerable<Position> positions, CancellationToken ct)
    {
        var link = typeof(TradeLockerAccount).GetProperty("Current", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(a);
        return await (Task<IReadOnlyList<CloseResult>>)typeof(TradeLockerSugar).GetMethod("CloseEachAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.Invoke(new TradeLockerSugar(a), new[] { positions, link!, ct })!;
    }

    [Theory]
    [InlineData(false)] [InlineData(true)]
    public async Task CancellingCloseAllBetweenTwoClosesThrowsWithAllResults(bool afterTheLast)
    {
        using var stop = new CancellationTokenSource(); Action cancel = stop.Cancel;
        var e = await Assert.ThrowsAsync<TradeStoppedException>(() => CloseEach(_account, afterTheLast ? Walk(Pos("p1"), Pos("p2"), cancel) : Walk(Pos("p1"), cancel, Pos("p2")), stop.Token));
        Assert.Equal(new[] { true, afterTheLast }, e.Results.Select(x => x.Attempted)); Assert.Equal(afterTheLast ? 2 : 1, _state.Closes.Count); // nothing left the program after the stop
        Assert.All(e.Results.Where(x => x.Attempted), x => Assert.Equal(CommandState.Completed, x.Command!.State)); Assert.Equal(_state.Closes.Select(x => x.ClientRequestId), e.Results.Where(x => x.Attempted).Select(x => x.ClientRequestId));
        Assert.IsAssignableFrom<OperationCanceledException>(e); // the caller's own stop goes on
    }

    [Fact]
    public async Task CancellingBeforeTheFirstCloseSendsNothing()
    {
        using var stop = new CancellationTokenSource(); var e = await Assert.ThrowsAsync<TradeStoppedException>(() => CloseEach(_account, Walk((Action)stop.Cancel, Pos("p1")), stop.Token));
        Assert.False(Assert.Single(e.Results).Attempted); Assert.Empty(_state.Closes);
    }

    [Theory]
    [InlineData("leaving")] [InlineData("at the service")] [InlineData("answered")]
    public async Task CancellingDuringACloseIsUnknownWhereverTheCloseIs(string where)
    {
        // "leaving": cut before it left the program. The SDK cannot know that, so unknown is right. "at the service": it got there. "answered": the answer is on its way back.
        using var stop = new CancellationTokenSource(); var n = 0; Action<string> cut = path => { if (path.EndsWith("PositionClose") && ++n == 2) stop.Cancel(); };
        using var a = new TradeLockerAccount("key-1", "http://localhost", null, where == "leaving" ? new Before(_app.GetTestServer().CreateHandler(), cut) : where == "answered" ? new Pause(_app.GetTestServer().CreateHandler(), cut) : _app.GetTestServer().CreateHandler());
        if (where == "at the service") _state.OnClose = r => { if (r.PositionId == "p2") { stop.Cancel(); Thread.Sleep(50); } return new Command { State = CommandState.Completed }; };
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => CloseEach(a, Walk(Pos("p1"), Pos("p2"), Pos("p3")), stop.Token));
        Assert.Equal(new[] { "p1", "p2" }.Take(where == "leaving" ? 1 : 2), _state.Closes.Select(x => x.PositionId)); // what really got there
        Assert.Equal(new[] { true, true, false }, e.Results.Select(x => x.Attempted)); Assert.Equal(new[] { false, true, false }, e.Results.Select(x => x.IsUnknown)); Assert.Equal(e.ClientRequestId, e.Results[1].ClientRequestId);
        if (where != "leaving") Assert.Equal(e.ClientRequestId, _state.Closes.Last().ClientRequestId);
    }

    [Theory]
    [InlineData(CommandState.ExecutionUnknown, true)] [InlineData(CommandState.Completed, false)] [InlineData(CommandState.Submitted, false)] [InlineData(CommandState.Rejected, false)]
    public async Task AStopAfterAnAnswerIsStoppedOnlyWhenNothingIsUnknown(CommandState state, bool unknown)
    {
        using var stop = new CancellationTokenSource(); _state.OnClose = _ => new Command { State = state };
        var e = await Assert.ThrowsAnyAsync<Exception>(() => CloseEach(_account, Walk(Pos("p1"), (Action)stop.Cancel, Pos("p2")), stop.Token)); Assert.Single(_state.Closes);
        if (!unknown) { Assert.Equal(state, Assert.IsType<TradeStoppedException>(e).Results[0].Command!.State); return; }
        var lost = Assert.IsType<TradeOutcomeUnknownException>(e); Assert.Equal((_state.Closes.Single().ClientRequestId, "PositionClose"), (lost.ClientRequestId, lost.Operation)); Assert.Equal(new[] { true, false }, lost.Results.Select(x => x.Attempted)); Assert.True(lost.Results[0].IsUnknown);
    }

    [Fact]
    public async Task DisposingBetweenTwoClosesLosesNothing()
    {
        var a = New(); var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => CloseEach(a, Walk(Pos("p1"), (Action)a.Dispose, Pos("p2")), default));
        Assert.Equal(_state.Closes.Single().ClientRequestId, e.ClientRequestId); Assert.Equal(new[] { true, false }, e.Results.Select(x => x.Attempted));
        var b = New(); Assert.Equal("CLIENT_CLOSED", (await Assert.ThrowsAsync<ApiException>(() => CloseEach(b, Walk((Action)b.Dispose, Pos("p1")), default))).Code); Assert.Single(_state.Closes); // nothing was sent: no outcome is unknown
    }

    [Theory]
    [InlineData(CommandState.Completed, true)] [InlineData(CommandState.Rejected, true)] [InlineData(CommandState.Submitted, false)] [InlineData(CommandState.ExecutionUnknown, false)] [InlineData(CommandState.Dispatching, false)]
    public void AStoppedOrderIsStoppedOnlyWhenItsResultIsFinal(CommandState state, bool final)
    {
        var assembly = typeof(TradeLockerAccount).Assembly; var flags = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic;
        var result = Activator.CreateInstance(typeof(TradeResult), flags, null, new object?[] { new Command { State = state }, null, Array.Empty<Position>(), null, false, null, null }, null)!; var link = typeof(TradeLockerAccount).GetProperty("Current", flags)!.GetValue(_account)!;
        var e = Assert.Throws<System.Reflection.TargetInvocationException>(() => typeof(TradeLockerService).GetMethod("Stopped", flags)!.Invoke(null, new[] { result, "my-request-1", link, CancellationToken.None })).InnerException!;
        if (final) Assert.Same(result, Assert.IsType<TradeStoppedException>(e).Result); else { var lost = Assert.IsType<TradeOutcomeUnknownException>(e); Assert.Same(result, lost.Result); Assert.Equal("my-request-1", lost.ClientRequestId); }
    }

    /// <summary>Calls back before a request leaves the program.</summary>
    private sealed class Before(HttpMessageHandler inner, Action<string> before) : DelegatingHandler(inner)
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage r, CancellationToken ct) { before(r.RequestUri!.AbsolutePath); return base.SendAsync(r, ct); }
    }

    [Fact]
    public async Task ADisposeDuringCloseAllLosesNothing()
    {
        _state.Positions.AddRange(new[] { Pos("p1"), Pos("p2") }); var a = New();
        _state.OnClose = _ => { a.Dispose(); Thread.Sleep(200); return new Command { State = CommandState.Completed }; };
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => new TradeLockerSugar(a).CloseAllAsync());
        Assert.Equal(new[] { true, false }, e.Results.Select(x => x.Attempted)); Assert.Equal(_state.Closes.Single().ClientRequestId, e.ClientRequestId);
    }

    /// <summary>Calls back after an answer arrived and before the SDK sees it.</summary>
    private sealed class Pause(HttpMessageHandler inner, Action<string> after) : DelegatingHandler(inner)
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage r, CancellationToken ct)
        {
            var answer = await base.SendAsync(r, CancellationToken.None); // the whole answer is here already
            var copy = new HttpResponseMessage(answer.StatusCode) { Content = new ByteArrayContent(await answer.Content.ReadAsByteArrayAsync()), RequestMessage = r, Version = answer.Version };
            foreach (var h in answer.Content.Headers) copy.Content.Headers.TryAddWithoutValidation(h.Key, h.Value);
            foreach (var h in answer.TrailingHeaders) copy.TrailingHeaders.TryAddWithoutValidation(h.Key, h.Value);
            foreach (var h in answer.Headers) copy.Headers.TryAddWithoutValidation(h.Key, h.Value);
            after(r.RequestUri!.AbsolutePath);
            return copy;
        }
    }

    // ------------------------------------------------------------ streams

    [Fact]
    public void AQuoteStreamNeedsOneToTwentySymbols()
    {
        Assert.Throws<ArgumentException>(() => { _account.OnQuotesAsync(Array.Empty<string>()); });
        Assert.Throws<ArgumentException>(() => { _account.OnQuotesAsync(Enumerable.Range(0, 21).Select(i => i.ToString())); });
    }

    [Fact]
    public async Task AStreamReconnectsWhenTheServiceIsBrieflyAway()
    {
        _state.FailStreams = 1; var seen = 0; using var stop = new CancellationTokenSource(20000); var told = new List<string>(); _account.StreamReconnecting += e => told.Add(e.Stream + " " + e.Reason.Code);
        await foreach (var e in _account.OnQuotesAsync(new[] { "7" }, stop.Token)) { Assert.Equal("7", e.Quote.SymbolId); if (++seen == 3) break; }
        // the first end was an outage, the second a normal end (a deploy): both subscribe again
        Assert.Equal(3, seen); Assert.True(_state.StreamCalls >= 3); Assert.Equal(new[] { "OnQuotes SERVICE_STARTING", "OnQuotes STREAM_ENDED" }, told.Take(2)); // the reader may be one step ahead
    }

    [Theory]
    [InlineData(StatusCode.Internal, "stream reset", "Internal")] [InlineData(StatusCode.Unknown, "", "Unknown")] [InlineData(StatusCode.Cancelled, "", "Cancelled")] [InlineData(StatusCode.Unavailable, "PROVIDER_UNAVAILABLE", "PROVIDER_UNAVAILABLE")]
    [InlineData(StatusCode.ResourceExhausted, "Trade consumer is too slow; resynchronize.", "ResourceExhausted")] [InlineData(StatusCode.ResourceExhausted, "AUTHORITY_BUSY: wait", "AUTHORITY_BUSY")]
    [InlineData(StatusCode.FailedPrecondition, "RATE_LIMITED", "RATE_LIMITED")] [InlineData(StatusCode.FailedPrecondition, "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE", "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE")]
    [InlineData(StatusCode.FailedPrecondition, "ACCOUNT_RESYNCHRONIZATION_REQUIRED", "ACCOUNT_RESYNCHRONIZATION_REQUIRED")] [InlineData(StatusCode.Aborted, "AUTHORITY_BUSY", "AUTHORITY_BUSY")]
    public async Task AStreamSubscribesAgainAfter(StatusCode code, string detail, string told)
    {
        _state.StreamScript.Add(Fails(code, detail)); _state.StreamScript.Add(Events); var reasons = new List<string>(); _account.StreamReconnecting += e => reasons.Add(e.Reason.Code);
        using var limit = new CancellationTokenSource(10000);
        await foreach (var _ in _account.OnTradeAsync(limit.Token)) break;
        Assert.False(limit.IsCancellationRequested); Assert.Equal(new[] { told }, reasons); Assert.Equal(2, _state.StreamCalls);
    }

    [Theory]
    [InlineData(StatusCode.PermissionDenied, "INSUFFICIENT_FUNDS: top up", "INSUFFICIENT_FUNDS")] [InlineData(StatusCode.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: x", "TERMINAL_INSTANCE_NOT_FOUND")]
    [InlineData(StatusCode.FailedPrecondition, "REAUTHENTICATION_REQUIRED", "REAUTHENTICATION_REQUIRED")] [InlineData(StatusCode.Internal, "SOME_REASON: x", "SOME_REASON")] [InlineData(StatusCode.Cancelled, "SOME_REASON", "SOME_REASON")]
    [InlineData(StatusCode.Unknown, "SOME_REASON", "SOME_REASON")] [InlineData(StatusCode.Unauthenticated, "", "Unauthenticated")] [InlineData(StatusCode.InvalidArgument, "x", "InvalidArgument")]
    public async Task AStreamStopsOnARealError(StatusCode code, string detail, string want)
    {
        _state.StreamScript.Add(Fails(code, detail));
        using var limit = new CancellationTokenSource(10000); // a stream that does not stop ends quietly then, and the test fails
        var e = await Assert.ThrowsAsync<ApiException>(async () => { await foreach (var _ in _account.OnAccountAsync(limit.Token)) { } });
        Assert.Equal(want, e.Code); Assert.Equal(1, _state.StreamCalls);
    }

    [Fact]
    public async Task TheWaitGrowsUntilAnEventArrives()
    {
        _state.StreamScript.Add(Fails(StatusCode.Unavailable, "")); _state.StreamScript.Add(Fails(StatusCode.Unavailable, "")); // 0.5 s, then 1 s
        _state.StreamScript.Add(async (w, _) => { await w.WriteAsync(new StreamEvent()); throw new RpcException(Bad(StatusCode.Unavailable)); }); // 0.5 s again
        _state.StreamScript.Add(Events); var clock = System.Diagnostics.Stopwatch.StartNew(); var at = new List<double>(); _account.StreamReconnecting += _ => at.Add(clock.Elapsed.TotalSeconds);
        var n = 0; await foreach (var _ in _account.OnTradeAsync()) if (++n == 2) break;
        Assert.Equal(3, at.Count); Assert.InRange(at[1] - at[0], 0.45, 1.9); Assert.InRange(at[2] - at[1], 0.95, 1.9); Assert.InRange(clock.Elapsed.TotalSeconds - at[2], 0.45, 1.9); // without growth the second is 0.5, without a new start the third is 2
    }

    [Fact]
    public async Task ASilentStreamIsDroppedAndSubscribedAgain()
    {
        Assert.Equal(TimeSpan.FromSeconds(45), _account.StreamSilence);
        _account.StreamSilence = Ms(1500); _state.StreamScript.Add(async (w, c) => { await w.WriteAsync(new StreamEvent()); await Silence(w, c); }); _state.StreamScript.Add(Silence); _state.StreamScript.Add(Events);
        var told = new List<string>(); _account.StreamReconnecting += e => told.Add(e.Reason.Code); var n = 0; using var limit = new CancellationTokenSource(30000);
        await foreach (var _ in _account.OnTradeAsync(limit.Token)) if (++n == 5) break;
        Assert.Equal(new[] { "STREAM_SILENT", "STREAM_SILENT" }, told);
    }

    [Fact]
    public async Task ASlowReaderIsNotASilentStream()
    {
        // The loop holds one event until the service has sent 60 more, and for twice the time limit. Counted, so a slow computer changes nothing.
        ulong sent = 0; _state.StreamScript.Add(async (w, c) => { for (ulong i = 1; !c.CancellationToken.IsCancellationRequested; i++) { await w.WriteAsync(new StreamEvent { Sequence = i }); Volatile.Write(ref sent, i); await Task.Delay(20); } });
        _account.StreamSilence = Ms(1500); var told = 0; _account.StreamReconnecting += _ => told++; ulong last = 0; var n = 0;
        await foreach (var e in _account.OnTradeAsync())
        {
            if (n > 0) Assert.True(e.Sequence > last + 20, "got the old event " + e.Sequence + " after " + last);
            if (++n == 3) break;
            last = e.Sequence; await Task.Delay(3000); for (var i = 0; i < 600 && Volatile.Read(ref sent) < last + 60; i++) await Task.Delay(50);
        }
        Assert.Equal(0, told);
    }

    [Fact]
    public async Task AMistakeInTheReconnectHandlerDoesNotEndTheStream()
    {
        _state.StreamScript.Add(Fails(StatusCode.Unavailable, "")); _state.StreamScript.Add(Events); var told = 0;
        _account.StreamReconnecting += _ => throw new InvalidOperationException("mistake"); _account.StreamReconnecting += _ => told++;
        await foreach (var _ in _account.OnTradeAsync()) break;
        Assert.Equal(1, told); // the second handler was still called
    }

    [Theory]
    [InlineData("silence")] [InlineData("events")] [InlineData("away")] [InlineData("break")]
    public async Task CancellingAStreamAlwaysEndsItQuietly(string how)
    {
        using var stop = new CancellationTokenSource(); var told = 0; _account.StreamReconnecting += _ => { if (stop.IsCancellationRequested) told++; };
        _state.StreamScript.Add(how switch
        {
            "silence" => Silence, "events" => Events, "away" => Fails(StatusCode.Unavailable, ""),
            _ => (_, _) => { stop.Cancel(); throw new RpcException(Bad(StatusCode.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: x")); }, // breaks at the very moment of the cancel
        });
        var t = Task.Run(async () => { await foreach (var _ in _account.OnTradeAsync(stop.Token)) { } });
        await Task.Delay(300); stop.Cancel(); Assert.Same(t, await Task.WhenAny(t, Task.Delay(5000))); await t; Assert.Equal(0, told); // and nobody is told about a reconnect
    }

    [Theory]
    [InlineData(true)] [InlineData(false)]
    public async Task DisposingEndsAStreamWithOneKindOfError(bool away)
    {
        _state.StreamScript.Add(away ? Fails(StatusCode.Unavailable, "") : Silence); var a = New();
        var t = Task.Run(async () => { await foreach (var _ in a.OnTradeAsync()) { } });
        await Task.Delay(700); a.Dispose(); Assert.Same(t, await Task.WhenAny(t, Task.Delay(5000)));
        Assert.Equal("CLIENT_CLOSED", (await Assert.ThrowsAsync<ApiException>(() => t)).Code);
    }

    // ------------------------------------------------------------ version 3: a reused connection id

    private const string Fixed = "0f8fad5b-d9cb-469f-a165-708677289501";

    [Fact]
    public async Task AReusedIdReadsTheSymbolsOfTheNewAccount()
    {
        using var a = New(id: Fixed); var s = new TradeLockerSugar(a); await a.ConnectAsync("42", "grant-1"); await s.BuyMarketAsync("EURUSD", 1m); Assert.Equal("7", _state.LastOrder!.SymbolId);
        await a.DisconnectAsync(); _state.Symbols = new() { new() { Id = "99", Name = "EURUSD" }, new() { Id = "7", Name = "XAUUSD" } };
        await a.ConnectAsync("43", "grant-1"); await s.BuyMarketAsync("EURUSD", 1m); Assert.Equal("99", _state.LastOrder!.SymbolId);
        _state.Symbols = new() { new() { Id = "55", Name = "EURUSD" } }; await a.ConnectAsync("43", "grant-1"); await s.BuyMarketAsync("EURUSD", 1m); Assert.Equal("55", _state.LastOrder!.SymbolId); // every Connect reads again
    }

    [Fact]
    public async Task AListThatWasBeingReadDuringTheChangeIsNotKept()
    {
        using var a = New(id: Fixed); var s = new TradeLockerService(a); await a.ConnectAsync("42", "grant-1");
        _state.BeforeSymbols = async _ => { _state.BeforeSymbols = null; await a.DisconnectAsync(); await a.ConnectAsync("43", "grant-1"); };
        var e = await Assert.ThrowsAsync<ApiException>(() => s.OrderAsync("EURUSD", "buy", "market", 1m, clientRequestId: "my-request-4"));
        Assert.Equal(("CONNECTION_REUSED", "my-request-4"), (e.Code, e.ClientRequestId)); Assert.Equal(0, _state.SendCalls);
        _state.Symbols = new() { new() { Id = "99", Name = "EURUSD" } }; Assert.Equal("99", (await s.SymbolAsync("EURUSD")).Id);
    }

    [Fact]
    public async Task AListReadAcrossAReconnectToTheSameAccountIsUsedButNotKept()
    {
        using var a = New(id: Fixed); var s = new TradeLockerService(a); await a.ConnectAsync("42", "grant-1");
        _state.BeforeSymbols = async _ => { _state.BeforeSymbols = null; await a.DisconnectAsync(); await a.ConnectAsync("42", "grant-1"); };
        Assert.Equal("7", (await s.SymbolAsync("EURUSD")).Id); _state.Symbols = new() { new() { Id = "99", Name = "EURUSD" } };
        Assert.Equal("99", (await s.SymbolAsync("EURUSD")).Id);
    }

    [Fact]
    public async Task AnIdTakenUpByTokenAndThenMovedElsewhereCarriesNothingOfTheOldAccount()
    {
        // Another program closed the connection, so this object never saw a Disconnect. It knows the first account only from ConnectByToken.
        using var a = New(id: Fixed); await a.ConnectByTokenAsync(); using var limit = new CancellationTokenSource(10000); _state.StreamScript.Add(Events); var old = a.OnTradeAsync(limit.Token);
        await a.ConnectAsync("43", "grant-1");
        Assert.Equal("CONNECTION_REUSED", (await Assert.ThrowsAsync<ApiException>(async () => { await foreach (var _ in old) { } })).Code); Assert.Equal(0, _state.StreamCalls);
    }

    [Fact]
    public async Task AHelperOfTheOldAccountSendsNothingOnTheReusedId()
    {
        using var a = New(id: Fixed); var s = new TradeLockerSugar(a); await a.ConnectAsync("42", "grant-1"); _state.Positions.Add(Pos("p1")); _state.Positions.Add(Pos("p2"));
        Func<Task> move = async () => { await a.DisconnectAsync(); await a.ConnectAsync(a.Accounts.Count == 0 && _state.ConnectCalls % 2 == 1 ? "43" : "42", "grant-1"); };
        _state.BeforePositions = async _ => { _state.BeforePositions = null; await move(); };
        Assert.Equal("CONNECTION_REUSED", (await Assert.ThrowsAsync<ApiException>(() => s.CloseAsync("p1"))).Code); Assert.Empty(_state.Closes);
        _state.OnClose = _ => { move().Wait(); return new Command { State = CommandState.Completed }; };
        var all = await s.CloseAllAsync(); Assert.Single(_state.Closes); Assert.Equal("CONNECTION_REUSED", all[1].Error!.Code);
    }

    [Fact]
    public async Task AReadThatWasOnItsWayDuringTheMoveReturnsNothingOfTheOtherAccount()
    {
        using var a = New(id: Fixed); await a.ConnectAsync("42", "grant-1"); _state.Positions.Add(Pos("other account"));
        _state.BeforePositions = async _ => { _state.BeforePositions = null; await a.DisconnectAsync(); await a.ConnectAsync("43", "grant-1"); };
        Assert.Equal("CONNECTION_REUSED", (await Assert.ThrowsAsync<ApiException>(() => new TradeLockerService(a).PositionsAsync())).Code);
        Assert.Single(await new TradeLockerService(a).PositionsAsync());
    }

    [Fact]
    public async Task AStreamOfTheOldAccountEndsOnTheReusedId()
    {
        using var a = New(id: Fixed); await a.ConnectAsync("42", "grant-1");
        _state.StreamScript.Add(async (w, c) => { await w.WriteAsync(new StreamEvent { Sequence = 1 }); await a.DisconnectAsync(); await a.ConnectAsync("43", "grant-1"); throw new RpcException(Bad(StatusCode.Unavailable)); });
        _state.StreamScript.Add(Events); using var limit = new CancellationTokenSource(10000);
        var e = await Assert.ThrowsAsync<ApiException>(async () => { await foreach (var _ in a.OnTradeAsync(limit.Token)) { } });
        Assert.Equal("CONNECTION_REUSED", e.Code); Assert.Equal(1, _state.StreamCalls);
    }

    [Fact]
    public async Task AStreamOfTheSameAccountGoesOn()
    {
        using var a = New(id: Fixed); await a.ConnectAsync("42", "grant-1");
        _state.StreamScript.Add(async (w, c) => { await w.WriteAsync(new StreamEvent { Sequence = 1 }); await a.DisconnectAsync(); await a.ConnectAsync("42", "grant-1"); throw new RpcException(Bad(StatusCode.Unavailable)); });
        _state.StreamScript.Add(Events); using var limit = new CancellationTokenSource(10000); var n = 0;
        await foreach (var _ in a.OnTradeAsync(limit.Token)) if (++n == 3) break;
        Assert.Equal(3, n);
    }

    [Fact]
    public async Task NothingIsSentWhileAnIdIsMoving()
    {
        using var a = New(id: Fixed); await a.ConnectAsync("42", "grant-1"); _state.FailConnect = 1; _state.ConnectStatus = Bad(StatusCode.AlreadyExists, "CONNECTION_ID_IN_USE: x");
        ApiException? during = null; _state.OnConnect = async () => { if (during is null) during = await Assert.ThrowsAsync<ApiException>(() => SendTrade(a, "OrderSend", "my-request-2")); };
        await Assert.ThrowsAsync<ApiException>(() => a.ConnectAsync("43", "grant-1"));
        Assert.Equal("CONNECTION_CHANGING", during!.Code); Assert.Equal(0, _state.SendCalls);
        await SendTrade(a, "OrderSend"); Assert.Equal(1, _state.SendCalls); // the Connect was refused: the first account goes on
    }

    // ------------------------------------------------------------ version 3: from the reviews of the other languages

    [Theory]
    [InlineData(false, "D")] [InlineData(true, "D")] [InlineData(false, "UPPER")] [InlineData(true, "UPPER")] [InlineData(false, "N")] [InlineData(true, "N")] [InlineData(true, "UPPERN")]
    public async Task AnIdWhoseNewConnectIsLateOrLostCarriesNothingOfTheOldAccount(bool lost, string spelling)
    {
        using var a = New(id: Spell(spelling)); await a.ConnectAsync("42", "grant-1"); await a.DisconnectAsync(); ApiException? during = null; using var limit = new CancellationTokenSource(); var old = a.OnTradeAsync(limit.Token);
        _state.OnConnect = async () => during ??= await Assert.ThrowsAsync<ApiException>(() => SendTrade(a, "OrderSend", "my-request-2")); if (lost) _state.FailConnect = 1;
        if (lost) await Assert.ThrowsAsync<ApiException>(() => a.ConnectAsync("43", "grant-1")); else await a.ConnectAsync("43", "grant-1");
        Assert.Equal("CONNECTION_CHANGING", during!.Code); Assert.Equal(0, _state.SendCalls);
        if (lost) Assert.Equal("CONNECTION_REUSED", (await Assert.ThrowsAsync<ApiException>(() => SendTrade(a, "OrderSend"))).Code);
        Assert.Equal("CONNECTION_REUSED", (await Assert.ThrowsAsync<ApiException>(async () => { await foreach (var _ in old) { } })).Code); Assert.Equal((0, 0), (_state.SendCalls, _state.StreamCalls));
        await a.ConnectAsync("43", "grant-1"); await SendTrade(a, "OrderSend"); Assert.Equal(1, _state.SendCalls); Assert.Equal(Fixed, Assert.Single(a.ConnectionIds));
    }

    private static string Spell(string how) => how switch { "UPPER" => Fixed.ToUpperInvariant(), "N" => Fixed.Replace("-", ""), "UPPERN" => Fixed.Replace("-", "").ToUpperInvariant(), _ => Fixed };

    [Theory]
    [InlineData("UPPER")] [InlineData("N")] [InlineData("UPPERN")]
    public async Task AnIdHasOneSpelling(string spelling)
    {
        using var a = New(id: Spell(spelling)); Assert.Equal(Fixed, a.Id); await a.ConnectAsync("42", "grant-1"); var s = new TradeLockerService(a);
        await s.WaitForResultAsync("OrderSend", "my-request-1", connectionId: Spell(spelling)); await a.GetCommandAsync("OrderSend", "my-request-1", Spell(spelling)); await a.DisconnectAsync(Spell(spelling)); Assert.Empty(a.ConnectionIds);
        Assert.All(_state.Calls, c => Assert.Equal(Fixed, c.Id)); Assert.Equal(4, _state.Calls.Count(c => c.Method != "Opened"));
        _state.Symbols = new() { new() { Id = "99", Name = "EURUSD" } }; await a.ConnectAsync("43", "grant-1"); Assert.Equal("99", (await s.SymbolAsync("EURUSD")).Id);
    }

    [Fact]
    public async Task RequestIdsKeepTheirSpelling()
    {
        // The service tells "Signal-0001" and "signal-0001" apart, so the SDK must too.
        var one = await SignIn(); await SendTrade(_account, "OrderSend", "Signal-0001"); Assert.Equal("Signal-0001", _state.LastRequestId); await ConnectOther(); await SendTrade(_account, "OrderSend", "signal-0001");
        await _account.GetCommandAsync("OrderSend", "Signal-0001"); Assert.Equal(one, _state.IdsOf("GetCommand").Single());
    }

    [Fact]
    public async Task ALostConnectToTheSameAccountBlocksNothing()
    {
        using var a = New(id: Fixed); await a.ConnectAsync("42", "grant-1"); _state.FailConnect = 1; await Assert.ThrowsAsync<ApiException>(() => a.ConnectAsync("42", "grant-1"));
        await SendTrade(a, "OrderSend"); Assert.Equal(1, _state.SendCalls);
    }

    [Theory]
    [InlineData("token")] [InlineData("reconnect")] [InlineData("read")] [InlineData("trade")] [InlineData("stream")] [InlineData("failed read")] [InlineData("lost trade")] [InlineData("refused connect")]
    public async Task AnIdThatIsTakenUpAgainIsClosedByDisconnectAll(string how)
    {
        using var a = New(id: Fixed);
        switch (how)
        {
            case "token": await a.ConnectByTokenAsync(); break;
            case "reconnect": await a.ReconnectAsync(); break;
            case "read": await a.AccountSummaryAsync(); break;
            case "trade": await SendTrade(a, "PositionClose"); break;
            case "stream": _state.StreamScript.Add(Events); await foreach (var _ in a.OnAccountAsync()) break; break;
            case "failed read": _state.ReadStatus = Bad(StatusCode.DeadlineExceeded); await Assert.ThrowsAsync<ApiException>(() => a.AccountSummaryAsync()); break;
            case "lost trade": _state.SendFailure = StatusCode.Unavailable; await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => SendTrade(a, "OrderSend")); break;
            default: await Assert.ThrowsAsync<ApiException>(() => a.ConnectAsync("42", "wrong")); break;
        }
        if (how is "token" or "reconnect") Assert.Equal(Fixed, Assert.Single(a.ConnectionIds));
        Assert.Empty(await a.DisconnectAllAsync()); Assert.Equal(Fixed, Assert.Single(_state.IdsOf("Disconnect"))); Assert.Empty(await a.DisconnectAllAsync()); Assert.Single(_state.IdsOf("Disconnect"));
        using var never = New(id: Fixed); await never.GetCapabilitiesAsync(); Assert.Empty(await never.DisconnectAllAsync()); Assert.Single(_state.IdsOf("Disconnect")); // never used: nothing to close
    }

    [Fact]
    public async Task ConnectByTokenAndThenConnectToTheSameAccountKeepsStreamsAndLostTrades()
    {
        using var a = New(id: Fixed); await a.ConnectByTokenAsync(); var s = new TradeLockerService(a); _state.SendFailure = StatusCode.Unavailable; var lost = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => SendTrade(a, "OrderSend")); _state.SendFailure = null;
        await a.ConnectAsync("42", "grant-1"); Assert.Equal(CommandState.Completed, (await s.ResolveOutcomeAsync(lost))!.State);
        await a.DisconnectAsync(); await a.ConnectAsync("43", "grant-1"); Assert.Equal("CONNECTION_REUSED", (await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => s.ResolveOutcomeAsync(lost))).QuestionError!.Code);
    }

    [Theory]
    [InlineData("symbols")] [InlineData("positions")]
    public async Task AStopBeforeTheBuyWasSentSendsNothing(string at)
    {
        using var stop = new CancellationTokenSource(); Func<string, Task> cancel = _ => { stop.Cancel(); return Task.Delay(100); };
        if (at == "symbols") _state.BeforeSymbols = cancel; else _state.BeforePositions = cancel;
        Assert.Equal("CANCELLED_BEFORE_SENDING", (await Assert.ThrowsAsync<ApiException>(() => _sugar.BuyMarketAndWaitAsync("EURUSD", 1m, null, stop.Token))).Code); Assert.Equal(0, _state.SendCalls);
    }

    [Fact]
    public async Task AnUnknownSizeNeverMeansEverything()
    {
        Assert.DoesNotContain(typeof(TradeLockerSugar).GetMethods().Where(m => m.Name == "CloseAsync").SelectMany(m => m.GetParameters()), x => x.ParameterType == typeof(decimal?));
        _state.Positions.Add(Pos("p1")); await _sugar.CloseAsync("p1", 400m); await _sugar.CloseAsync("p1"); Assert.Equal(new[] { "400", "1500" }, _state.Closes.Select(x => x.Quantity.Value));
    }

    [Fact]
    public async Task JsonShowsNoSecret()
    {
        var id = await SignIn(); var c = await SendTrade(_account, "OrderSend"); Assert.Equal(id, c.ConnectionId); StreamReconnect? told = null; _account.StreamReconnecting += e => told = e;
        _state.StreamScript.Add(Fails(StatusCode.Unavailable, "")); _state.StreamScript.Add(Events); await foreach (var _ in _account.OnTradeAsync()) break;
        var values = new List<object> { _account, _service, _sugar, c, new AuthenticationRequest { AccessToken = "secret", RefreshToken = "secret", Email = "secret", Password = "secret" }, new AuthenticationReply { GrantId = "grant-1" }, new ConnectRequest { GrantId = "grant-1" }, new ConnectionReply { Data = new ConnectionData { Id = id } }, new ReconnectReply { Data = new ReconnectData { Id = id } }, new { told!.Stream, told.ConnectionId }.Stream };
        values.AddRange(new object[] { await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => { using var stop = new CancellationTokenSource(); _state.OnConnect = () => { stop.Cancel(); return Task.Delay(200); }; await _account.ConnectAsync("43", null, stop.Token); }) });
        foreach (var text in values.Select(v => Newtonsoft.Json.JsonConvert.SerializeObject(v, new Newtonsoft.Json.JsonSerializerSettings { ReferenceLoopHandling = Newtonsoft.Json.ReferenceLoopHandling.Ignore, Error = (_, x) => x.ErrorContext.Handled = true })).Concat(_account.ConnectionIds.Take(0)))
            foreach (var secret in new[] { "key-1", id, _account.ConnectionIds[^1], "grant-1", "secret" }) Assert.False(text.Contains(secret), "Newtonsoft shows " + secret + ": " + text);
        Assert.DoesNotContain(id, Newtonsoft.Json.JsonConvert.SerializeObject(new ApiException("X", "X", StatusCode.Unknown, null, "OrderSend", "my-request-1", id)));
        var quoted = new object[] { new ConnectRequest { AccountId = "a\"b\\c" }, new ConnectionData { Id = id, AccountId = "a\"b", Environment = "x\"y" }, new ReconnectData { Id = id, AccountId = "a\"b" } };
        foreach (var q in quoted) { JsonDocument.Parse(JsonSerializer.Serialize(q, q.GetType())); JsonDocument.Parse(q.ToString()!); }
        values.RemoveAt(values.Count - 1);
        foreach (var v in values) { var text = JsonSerializer.Serialize(v, v.GetType()); foreach (var secret in new[] { "key-1", id, "grant-1", "secret" }) Assert.False(text.Contains(secret), secret + " is in " + v.GetType().Name + ": " + text); }
        foreach (var type in new[] { typeof(StreamReconnect), typeof(ApiException) }) Assert.NotEmpty(type.GetProperty("ConnectionId")!.GetCustomAttributes(typeof(System.Text.Json.Serialization.JsonIgnoreAttribute), true));
    }

    [Theory]
    [InlineData("\n")] [InlineData("\r\n")] [InlineData("\u00e9")]
    public async Task AnIdThatCannotBeAHeaderIsRefusedAtOnce(string end)
    {
        var id = await SignIn();
        await Assert.ThrowsAsync<ArgumentException>(() => _service.WaitForResultAsync("OrderSend", "my-request-1", connectionId: id + end)); await Assert.ThrowsAsync<ArgumentException>(() => _account.DisconnectAsync(id + end));
        await Assert.ThrowsAsync<ArgumentException>(() => Task.Run(() => _account.GetCommandAsync("OrderSend", "my-request-1", id + end))); Assert.Throws<ArgumentException>(() => New(key: "ke" + end + "y")); Assert.Equal(0, _state.GetCommandCalls);
    }

    [Fact]
    public async Task ANullRequestIsRefusedBeforeAnythingIsSent()
    {
        foreach (var f in new Func<Task>[] { () => _account.HistoryAsync(null!), () => _account.BarsAsync(null!), () => _account.RequiredMarginAsync(null!), () => _account.AuthenticateAsync(null!), () => _account.OrderSendAsync(null!), () => _account.OrderCancelAsync(null!), () => _account.OrderModifyAsync(null!), () => _account.PositionCloseAsync(null!), () => _account.PositionModifyAsync(null!) })
            await Assert.ThrowsAsync<ArgumentNullException>(() => Task.Run(f));
        await Assert.ThrowsAsync<ArgumentException>(() => _account.ConnectAsync(null!)); Assert.Empty(_account.ConnectionIds); Assert.Equal((0, 0), (_state.SendCalls, _state.ConnectCalls));
    }

    // ------------------------------------------------------------ version 3: where a trade was sent

    [Fact]
    public async Task OneRequestIdOnTwoConnectionsIsNeverGuessed()
    {
        var one = await SignIn(); _state.SendState = CommandState.Submitted; var c1 = await SendTrade(_account, "OrderSend", "signal-0001");
        var two = await ConnectOther(); _state.SendState = CommandState.Rejected; var c2 = await SendTrade(_account, "OrderSend", "signal-0001");
        _state.OnGetCommand = (_, id) => new Command { State = id == one ? CommandState.Completed : CommandState.Rejected };
        Assert.Equal(CommandState.Completed, (await _service.WaitForResultAsync(c1)).State); Assert.Equal(CommandState.Completed, (await _service.ResolveOutcomeAsync(c1))!.State);
        Assert.Equal(CommandState.Rejected, (await _service.WaitForResultAsync(c2)).State);
        foreach (var ask in new Func<Task>[] { () => _service.WaitForResultAsync("OrderSend", "signal-0001"), () => _service.WaitForResultAsync(c1.Clone()), () => _service.ResolveOutcomeAsync(c1.Clone()), () => _account.GetCommandAsync("OrderSend", "signal-0001") })
            Assert.Equal("AMBIGUOUS_REQUEST_ID", (await Assert.ThrowsAsync<ApiException>(ask)).Code);
        Assert.Equal(CommandState.Completed, (await _service.WaitForResultAsync("OrderSend", "signal-0001", connectionId: one)).State);
        Assert.Equal(CommandState.Rejected, (await _service.WaitForResultAsync(c1.Clone(), connectionId: two)).State);
    }

    [Fact]
    public async Task AnIdAloneIsAskedWhereItWasSent()
    {
        var one = await SignIn(); _state.SendState = CommandState.Submitted; var c = await SendTrade(_account, "OrderSend", "signal-0002"); await ConnectOther();
        await _service.WaitForResultAsync("OrderSend", "signal-0002"); await _service.WaitForResultAsync(c.Clone()); await _account.GetCommandAsync("OrderSend", "signal-0002");
        Assert.Equal(new[] { one, one, one }, _state.IdsOf("GetCommand"));
        await SendTrade(_account, "PositionClose", "signal-0002"); await _account.GetCommandAsync("OrderSend", "signal-0002"); Assert.Equal(one, _state.IdsOf("GetCommand").Last()); // another operation is another key
    }

    // ------------------------------------------------------------ version 3: stopping wins, and no request id is lost

    [Theory]
    [InlineData("cancel")] [InlineData("dispose")]
    public async Task StoppingTheHelperWhileItWaitsThrowsWithTheRequestId(string how)
    {
        using var a = New(); using var stop = new CancellationTokenSource(); _state.SendState = _state.CommandState = CommandState.Submitted; var t = new TradeLockerSugar(a).BuyMarketAndWaitAsync("EURUSD", 500m, null, stop.Token);
        while (_state.GetCommandCalls < 2) await Task.Delay(10);
        if (how == "cancel") stop.Cancel(); else a.Dispose();
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => t); Assert.Equal(("OrderSend", _state.LastRequestId), (e.Operation, e.ClientRequestId)); Assert.Equal(CommandState.Submitted, e.Result!.Command.State);
    }

    [Theory]
    [InlineData("cancel")] [InlineData("dispose")] [InlineData("broken number")]
    public async Task StoppingTheHelperWhileItLooksForThePositionThrowsWithTheRequestId(string how)
    {
        using var a = New(); using var stop = new CancellationTokenSource(); _state.SendPositionId = "p9"; if (how == "broken number") _state.AfterSend = () => { lock (_state.Positions) { _state.Positions.Add(Pos("p9", size: "1E5x")); } };
        var t = new TradeLockerSugar(a).BuyMarketAndWaitAsync("EURUSD", 500m, null, stop.Token); while (_state.PositionReads < 2) await Task.Delay(10); await Task.Delay(100);
        if (how == "cancel") stop.Cancel(); else if (how == "dispose") a.Dispose();
        var e = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => t); Assert.Equal(_state.LastRequestId, e.ClientRequestId); Assert.Equal(CommandState.Completed, e.Result!.Command.State);
    }

    [Fact]
    public async Task AStopAfterEverythingIsKnownStillThrows()
    {
        using var stop = new CancellationTokenSource(); _state.SendPositionId = "p9"; _state.AfterSend = () => { lock (_state.Positions) _state.Positions.Add(Pos("p9")); };
        using var a = new TradeLockerAccount("key-1", "http://localhost", null, new Pause(_app.GetTestServer().CreateHandler(), path => { if (path.EndsWith("OpenedOrders") && _state.SendCalls > 0) stop.Cancel(); }));
        var e = await Assert.ThrowsAnyAsync<Exception>(async () => await new TradeLockerSugar(a).BuyMarketAndWaitAsync("EURUSD", 500m, null, stop.Token));
        if (e is TradeStoppedException s) Assert.Equal("p9", s.Result!.Position!.Id); else Assert.Equal(_state.LastRequestId, Assert.IsType<TradeOutcomeUnknownException>(e).ClientRequestId);
    }

    [Fact]
    public async Task CancellingAWaitThrows()
    {
        using var stop = new CancellationTokenSource(); _state.SendState = _state.CommandState = CommandState.Submitted; var c = await _sugar.BuyMarketAsync("EURUSD", 1m); var lost = await LoseAnOrder();
        var t = _service.WaitForResultAsync(c, ct: stop.Token); var u = _service.ResolveOutcomeAsync(lost, ct: stop.Token); await Task.Delay(300); stop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => t); await Assert.ThrowsAnyAsync<OperationCanceledException>(() => u);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _service.WaitForResultAsync(new Command { State = CommandState.Completed }, ct: stop.Token));
    }

    [Fact]
    public async Task AStoppedLoopSendsNoFurtherTrade()
    {
        _state.Positions.Add(Pos("p1")); using var stop = new CancellationTokenSource(); _state.OnClose = _ => { if (_state.Closes.Count == 3) { stop.Cancel(); Thread.Sleep(200); } return new Command { State = CommandState.Completed }; };
        await Assert.ThrowsAnyAsync<Exception>(async () => { while (true) { await _sugar.CloseAllAsync(null, stop.Token); await _sugar.BuyMarketAsync("EURUSD", 1m); } });
        Assert.Equal(2, _state.IdsOf("OrderSend").Count);
    }

    [Fact]
    public async Task ResolvingOnADisposedObjectKeepsTheException()
    {
        var a = New(); _state.SendFailure = StatusCode.Unavailable; var lost = await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => SendTrade(a, "OrderSend")); a.Dispose();
        Assert.Same(lost, await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => new TradeLockerService(a).ResolveOutcomeAsync(lost)));
    }

    [Fact]
    public async Task NoTaskIsLeftWithAnErrorNobodySees()
    {
        var seen = new ConcurrentQueue<Exception>(); EventHandler<UnobservedTaskExceptionEventArgs> note = (_, e) => { if (e.Exception.ToString().Contains("MetaRPC.TradeLocker.")) seen.Enqueue(e.Exception); };
        TaskScheduler.UnobservedTaskException += note;
        try
        {
            for (var i = 0; i < 20; i++)
            {
                _state.StreamScript.Clear(); _state.StreamScript.Add(i % 2 == 0 ? Events : Fails(StatusCode.PermissionDenied, "INSUFFICIENT_FUNDS: x")); var a = New();
                try { await foreach (var _ in a.OnTradeAsync()) break; } catch (ApiException) { }
                _state.SendFailure = StatusCode.Unavailable; try { await SendTrade(a, "OrderSend"); } catch (TradeOutcomeUnknownException) { }
                _state.FailConnect = 1; try { await a.ConnectAsync("42", "grant-1"); } catch (ApiException) { }
                var left = a.OnTradeAsync().GetAsyncEnumerator(); try { await left.MoveNextAsync(); } catch (ApiException) { } // never disposed by a careless caller
                a.Dispose();
            }
            await Task.Delay(300); for (var i = 0; i < 3; i++) { GC.Collect(); GC.WaitForPendingFinalizers(); }
            Assert.Empty(seen);
        }
        finally { TaskScheduler.UnobservedTaskException -= note; }
    }

    // ------------------------------------------------------------ version 3: accounts that net positions

    [Theory]
    [InlineData("buy", "1000", "buy", "1500", "buy", 500)] [InlineData("buy", "1000", "buy", "600", "sell", null)] [InlineData("buy", "1000", "sell", "2000", "sell", null)]
    public async Task ANettedPositionSaysWhatThisOrderAdded(string oldSide, string oldSize, string newSide, string newSize, string order, int? filled)
    {
        _state.Positions.Add(Pos("net", size: oldSize, side: oldSide)); _state.SendPositionId = "net"; _state.AfterSend = () => { lock (_state.Positions) _state.Positions[0] = Pos("net", size: newSize, side: newSide); };
        var r = await _service.MarketAndWaitAsync("EURUSD", order, 500m);
        Assert.Equal("net", r.Position!.Id); Assert.True(r.ExistedBefore); Assert.Equal((decimal?)filled, r.Filled); Assert.Contains("existed before", r.ToString());
    }

    [Fact]
    public async Task ANewPositionIsWhollyFromThisOrder()
    {
        _state.SendPositionId = "new"; _state.AfterSend = () => { lock (_state.Positions) _state.Positions.Add(Pos("new", size: "700")); };
        var r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 1000m); Assert.False(r.ExistedBefore); Assert.Equal(700m, r.Filled);
        _state.AfterSend = () => { lock (_state.Positions) _state.Positions.Add(Pos("odd", size: "700", side: "sell")); }; _state.SendPositionId = "odd";
        r = await _sugar.BuyMarketAndWaitAsync("EURUSD", 1000m); Assert.Null(r.Filled);
    }

    [Fact]
    public async Task AnOldPositionIsReportedOnlyAfterItChanged()
    {
        _state.Positions.Add(Pos("net", size: "1000")); _state.SendPositionId = "net"; // the broker shows the fill a little later
        _state.AfterSend = () => _ = Task.Run(async () => { await Task.Delay(1500); lock (_state.Positions) _state.Positions[0] = Pos("net", size: "1500"); });
        Assert.Equal(500m, (await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m)).Filled);
    }

    [Fact]
    public async Task AFillThatShowsUpSecondsLaterIsFound()
    {
        _state.SendPositionId = "late"; _state.AfterSend = () => _ = Task.Run(async () => { await Task.Delay(6500); lock (_state.Positions) _state.Positions.Add(Pos("late")); });
        Assert.Equal("late", (await _sugar.BuyMarketAndWaitAsync("EURUSD", 500m)).Position!.Id);
    }

    // ------------------------------------------------------------ version 3: billing

    [Fact]
    public async Task ARefusalSaysNothingAboutAnEarlierLostConnect()
    {
        await Authenticate(); _state.FailConnect = 1; var lost = await Assert.ThrowsAsync<ApiException>(() => _account.ConnectAsync("42"));
        _state.FailConnect = 1; _state.ConnectStatus = Bad(StatusCode.ResourceExhausted, "AUTHORITY_BUSY: wait"); var refused = await Assert.ThrowsAsync<ApiException>(() => _account.ConnectAsync("42"));
        Assert.Equal(lost.ConnectionId, refused.ConnectionId); Assert.Equal(lost.ConnectionId, Assert.Single(_account.ConnectionIds));
        Assert.Equal(lost.ConnectionId, await Connect("42")); Assert.Single(_state.IdsOf("Connect").Distinct());
    }

    [Fact]
    public async Task ARefusalKeepsAConnectionThatWasOpenBefore()
    {
        using var a = New(id: Fixed); await a.ConnectAsync("42", "grant-1"); _state.FailConnect = 1; _state.ConnectStatus = Bad(StatusCode.AlreadyExists, "CONNECTION_ID_IN_USE: x");
        var e = await Assert.ThrowsAsync<ApiException>(() => a.ConnectAsync("43", "grant-1")); Assert.Equal(Fixed, e.ConnectionId); Assert.Equal(Fixed, Assert.Single(a.ConnectionIds));
        Assert.Empty(await a.DisconnectAllAsync()); Assert.Equal(Fixed, Assert.Single(_state.IdsOf("Disconnect"))); Assert.Empty(a.ConnectionIds);
    }

    [Fact]
    public async Task ACancelledConnectKeepsItsId()
    {
        await Authenticate(); using var stop = new CancellationTokenSource(); _state.OnConnect = async () => { stop.Cancel(); await Task.Delay(300); };
        var e = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _account.ConnectAsync("42", null, stop.Token)); Assert.Equal(Assert.Single(_account.ConnectionIds), Assert.IsType<ConnectStoppedException>(e).ConnectionId); Assert.Empty(e.Data);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _account.ConnectAsync("43", null, stop.Token)); Assert.Single(_account.ConnectionIds); // never sent
    }

    [Fact]
    public async Task DisconnectAllTriesEverythingAndReturnsWhatFailed()
    {
        _state.ServiceChoosesIds = true; await Authenticate(); var ids = new List<string>(); for (var i = 0; i < 4; i++) ids.Add(await Connect("4" + i));
        _state.OnDisconnect = (id, _) => id == ids[0] ? throw new RpcException(Bad(StatusCode.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: gone")) : id == ids[1] ? throw new RpcException(Bad(StatusCode.Unavailable)) : Task.CompletedTask;
        Assert.Equal(new[] { ids[1] }, await _account.DisconnectAllAsync()); Assert.Equal(new[] { ids[1] }, _account.ConnectionIds); Assert.Equal(4, _state.IdsOf("Disconnect").Distinct().Count());
        _state.OnDisconnect = null; Assert.Empty(await _account.DisconnectAllAsync()); Assert.Empty(await _account.DisconnectAllAsync());
        using var gone = New(); gone.Dispose(); Assert.Empty(await gone.DisconnectAllAsync());
    }

    [Fact]
    public async Task DisconnectHasAShortLimitOfItsOwn()
    {
        await SignIn(); _account.CallTimeout = TimeSpan.FromMinutes(5); _state.OnDisconnect = (_, c) => Task.Delay(Timeout.Infinite, c.CancellationToken); var clock = System.Diagnostics.Stopwatch.StartNew();
        Assert.Single(await _account.DisconnectAllAsync()); Assert.InRange(clock.Elapsed.TotalSeconds, 8, 14);
        Assert.DoesNotContain(typeof(TradeLockerAccount).GetMethod("DisconnectAsync")!.GetParameters(), p => p.ParameterType == typeof(CancellationToken)); // nothing can cancel it
    }

    // ------------------------------------------------------------ rule 15: Disconnect must not overtake Connect

    private void RealDisconnect() => _state.OnDisconnect = (id, _) => _state.Open.TryRemove(id, out var _) ? Task.CompletedTask : throw new RpcException(Bad(StatusCode.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: x"));

    [Theory]
    [InlineData(false, true)] [InlineData(true, true)] [InlineData(false, false)]
    public async Task AStoppedConnectRunsOnAndDisconnectWaitsForIt(bool trial, bool all)
    {
        // The service holds the Connect until the test lets go. The stop comes while it holds it.
        RealDisconnect(); _state.ServiceChoosesIds = trial; using var a = trial ? New() : New(id: Fixed); using var stop = new CancellationTokenSource(); var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously); _state.OnConnect = () => { stop.Cancel(); return hold.Task; };
        var e = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => a.ConnectAsync("42", "grant-1", stop.Token).WaitAsync(TimeSpan.FromSeconds(20))); // the stop did not have to wait
        Assert.Equal(Assert.Single(a.ConnectionIds), Assert.IsType<ConnectStoppedException>(e).ConnectionId);
        var close = all ? a.DisconnectAllAsync() : a.DisconnectAsync(); await Task.Delay(500); Assert.False(close.IsCompleted); Assert.Empty(_state.IdsOf("Disconnect")); hold.SetResult(); // it waits for the Connect
        await close; if (close is Task<IReadOnlyList<string>> errors) Assert.Empty(await errors);
        Assert.False(_state.ConnectAborted); Assert.Empty(_state.Open); Assert.Empty(a.ConnectionIds); Assert.Equal(trial ? "service-1" : Fixed, Assert.Single(_state.IdsOf("Disconnect")));
        Assert.Equal(new[] { "Connect", "Opened", "Disconnect" }, _state.Calls.Select(x => x.Method)); Assert.Equal(trial ? "" : Fixed, a.Id);
    }

    [Fact]
    public async Task AStoppedConnectDoesNotBecomeTheCurrentConnectionAndIsUsedByTheNextOne()
    {
        await SignIn(); var one = _account.Id; using var stop = new CancellationTokenSource(); _state.OnConnect = () => { stop.Cancel(); return Task.Delay(400); };
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _account.ConnectAsync("43", null, stop.Token)); await Task.Delay(900); Assert.Equal(one, _account.Id); Assert.Equal(2, _account.ConnectionIds.Count);
        _state.OnConnect = null; var two = await Connect("43"); Assert.Contains(two, _account.ConnectionIds); Assert.Equal(2, _account.ConnectionIds.Count);
    }

    [Fact]
    public async Task AStoppedConnectThatIsRefusedLeavesNothing()
    {
        await Authenticate(); _state.FailConnect = 1; _state.ConnectStatus = Bad(StatusCode.ResourceExhausted, "SESSION_LIMIT_REACHED: 100"); using var stop = new CancellationTokenSource(); var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously); _state.OnConnect = () => { stop.Cancel(); return hold.Task; };
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _account.ConnectAsync("42", null, stop.Token)); Assert.Single(_account.ConnectionIds); hold.SetResult();
        Assert.Empty(await _account.DisconnectAllAsync()); Assert.Empty(_account.ConnectionIds); Assert.Empty(_state.IdsOf("Disconnect"));
    }

    [Theory]
    [InlineData("lost")] [InlineData("timeout")]
    public async Task AConnectThatArrivesAfterAnUnclearAnswerIsStillClosed(string how)
    {
        RealDisconnect(); using var a = New(id: Fixed); if (how == "lost") _state.FailConnect = 1; else { a.CallTimeout = Ms(300); _state.OnConnect = () => Task.Delay(800); }
        await Assert.ThrowsAsync<ApiException>(() => a.ConnectAsync("42", "grant-1")); _state.Open.Clear();
        if (how == "lost") _ = Task.Run(async () => { await Task.Delay(2500); _state.Open[Fixed] = true; }); // the service finishes it late
        Assert.Empty(await a.DisconnectAllAsync()); Assert.Empty(_state.Open); Assert.Empty(a.ConnectionIds); Assert.True(_state.IdsOf("Disconnect").Count >= 2);
    }

    [Fact]
    public async Task NotFoundAfterAnUnclearConnectIsBelievedAfterFiveSeconds()
    {
        RealDisconnect(); await Authenticate(); _state.FailConnect = 1; await Assert.ThrowsAsync<ApiException>(() => _account.ConnectAsync("42")); var clock = System.Diagnostics.Stopwatch.StartNew();
        var t = _account.DisconnectAllAsync(); await Task.Delay(4000); Assert.False(t.IsCompleted); Assert.Single(_account.ConnectionIds);
        Assert.Empty(await t); Assert.InRange(clock.Elapsed.TotalSeconds, 4.9, 8); Assert.Empty(_account.ConnectionIds);
        await Connect("42"); _state.Open.Clear(); clock.Restart(); Assert.Equal("TERMINAL_INSTANCE_NOT_FOUND", (await Assert.ThrowsAsync<ApiException>(() => _account.DisconnectAsync())).Code); Assert.True(clock.Elapsed.TotalSeconds < 2); // a clear Connect: believed at once
    }

    [Fact]
    public async Task AnErrorBeforeTheFiveSecondsAreOverKeepsTheId()
    {
        await Authenticate(); _state.FailConnect = 1; await Assert.ThrowsAsync<ApiException>(() => _account.ConnectAsync("42")); var n = 0;
        _state.OnDisconnect = (_, _) => throw new RpcException(++n < 3 ? Bad(StatusCode.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: x") : Bad(StatusCode.Unavailable));
        Assert.Equal(Assert.Single(_account.ConnectionIds), Assert.Single(await _account.DisconnectAllAsync())); Assert.Single(_account.ConnectionIds);
    }

    // ------------------------------------------------------------ version 3: secrets, limits, streams

    [Fact]
    public async Task NothingThatIsPrintedShowsASecret()
    {
        var id = await SignIn(); var lost = await LoseAnOrder(); _state.StreamScript.Add(Fails(StatusCode.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: x")); StreamReconnect? told = null;
        var end = await Assert.ThrowsAsync<ApiException>(async () => { await foreach (var _ in _account.OnTradeAsync()) { } });
        _state.StreamCalls = 0; _state.StreamScript.Clear(); _state.StreamScript.Add(Fails(StatusCode.Unavailable, "")); _state.StreamScript.Add(Events); _account.StreamReconnecting += e => told = e; var stream = _account.OnTradeAsync(); await foreach (var _ in stream) break;
        var connect = await _account.ConnectAsync("42"); id = _account.Id; var reused = new ApiException("X", "X", StatusCode.Unknown, null, "OrderSend", "my-request-1", id);
        var request = new AuthenticationRequest { AccessToken = "tok-secret", RefreshToken = "tok-secret", Email = "mail-secret", Password = "pw-secret" };
        var texts = new object[] { _account, _service, _sugar, stream, lost, end, told!, reused, request, new AuthenticationReply { GrantId = "grant-1" }, new ConnectRequest { GrantId = "grant-1", AccountId = "42" }, connect, new ConnectionReply { Data = connect }, new ReconnectData { Id = id } }.Select(x => x.ToString()!)
            .Concat(new[] { JsonSerializer.Serialize(_account), JsonSerializer.Serialize(_service), JsonSerializer.Serialize(_sugar), new AggregateException(lost, end).ToString() }).ToList();
        foreach (var text in texts) foreach (var secret in new[] { "key-1", id, lost.ConnectionId, "grant-1", "secret" }) if (secret.Length > 0) Assert.False(text.Contains(secret), secret + " is in: " + text);
        Assert.Contains("my-request-1", reused.ToString()); Assert.Contains(lost.ClientRequestId, lost.ToString());
        foreach (var type in new[] { typeof(TradeLockerAccount) })
            Assert.DoesNotContain(type.GetProperties().Where(p => p.GetCustomAttributes(typeof(System.Diagnostics.DebuggerBrowsableAttribute), true).Length == 0), p => p.Name is "ApiKey" or "Id" or "GrantId" or "ConnectionIds");
    }

    [Fact]
    public async Task TimeLimitsAreChecked()
    {
        foreach (var bad in new[] { TimeSpan.Zero, Ms(-1), Timeout.InfiniteTimeSpan, TimeSpan.MaxValue, TimeSpan.FromDays(50) })
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => _account.CallTimeout = bad); Assert.Throws<ArgumentOutOfRangeException>(() => _account.StreamSilence = bad);
            if (bad == TimeSpan.Zero) continue; // 0 = ask once
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _service.WaitForResultAsync("OrderSend", "my-request-1", bad));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _service.ResolveOutcomeAsync(new Command { Operation = "OrderSend" }, bad));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _sugar.BuyMarketAndWaitAsync("EURUSD", 1m, bad));
        }
        var lost = await LoseAnOrder(); await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _service.ResolveOutcomeAsync(lost, Ms(-5))); Assert.Equal(1, _state.SendCalls);
        Assert.Equal(CommandState.Completed, (await _service.WaitForResultAsync("OrderSend", "my-request-1", TimeSpan.Zero)).State);
    }

    [Fact]
    public async Task StoppingAFastStreamNeverThrows()
    {
        _state.StreamScript.Add(async (w, c) => { for (ulong i = 1; !c.CancellationToken.IsCancellationRequested; i++) await w.WriteAsync(new StreamEvent { Sequence = i }); });
        for (var i = 0; i < 150; i++)
        {
            using var stop = new CancellationTokenSource(); var n = 0; var after = 0;
            var loop = Task.Run(async () => { await foreach (var _ in _account.OnTradeAsync(stop.Token)) { n++; if (stop.IsCancellationRequested) after++; } });
            while (n < 2 && !loop.IsCompleted) await Task.Yield();
            if (i % 3 == 0) stop.Cancel(); else if (i % 3 == 1) await Task.Run(stop.Cancel); else stop.CancelAfter(1);
            await loop.WaitAsync(TimeSpan.FromSeconds(10)); Assert.True(after <= 1);
        }
    }

    [Fact]
    public async Task QuotesKeepTheNewestOfEachSymbol()
    {
        var sent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _state.StreamScript.Add(async (w, c) =>
        {
            for (ulong i = 1; i <= 50; i++) foreach (var s in new[] { "7", "8" }) await w.WriteAsync(new StreamEvent { Sequence = i, Quote = new Quote { SymbolId = s, TimestampMs = (long)i } });
            sent.SetResult(); await Silence(w, c);
        });
        var seen = new List<(string, ulong)>();
        await foreach (var e in _account.OnQuotesAsync(new[] { "7", "8" })) { seen.Add((e.Quote.SymbolId, e.Sequence)); if (seen.Count == 1) { await sent.Task.WaitAsync(TimeSpan.FromSeconds(20)); await Task.Delay(1000); } if (seen.Count(x => x.Item2 == 50) == 2) break; }
        Assert.True(seen.Count <= 4, string.Join(" ", seen)); Assert.Contains(("7", 50UL), seen); Assert.Contains(("8", 50UL), seen);
    }

    [Fact]
    public async Task AReconnectHandlerThatHangsDoesNotHoldTheLoop()
    {
        _state.StreamScript.Add(Fails(StatusCode.Unavailable, "")); using var never = new ManualResetEventSlim(); using var stop = new CancellationTokenSource(500); _account.StreamReconnecting += _ => never.Wait(20000);
        var t = Task.Run(async () => { await foreach (var _ in _account.OnTradeAsync(stop.Token)) { } }); await t.WaitAsync(TimeSpan.FromSeconds(9)); never.Set();
    }
}

/// <summary>Real HTTP/2 on this computer: what reaches the wire, and how often.</summary>
public sealed class WireTests : IAsyncLifetime
{
    private WebApplication _app = null!;
    private string _url = "";
    private int _posts;
    private Func<HttpContext, Task> _answer = _ => Task.CompletedTask;

    public async Task InitializeAsync()
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0, l => l.Protocols = HttpProtocols.Http2));
        _app = builder.Build();
        _app.Run(async c =>
        {
            using var body = new MemoryStream(); await c.Request.Body.CopyToAsync(body); // throws when the client gives up before the body is complete
            if (body.Length > 0) Interlocked.Increment(ref _posts);
            await _answer(c);
        });
        await _app.StartAsync();
        _url = _app.Urls.First();
    }
    public async Task DisposeAsync() => await _app.DisposeAsync();

    private async Task<TradeOutcomeUnknownException> Lost(TradeLockerAccount a) =>
        await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => a.OrderSendAsync(new PlaceOrderRequest { ClientRequestId = "my-request-1", Type = "market" }));

    [Theory]
    [InlineData(1)] [InlineData(2)] [InlineData(7)] [InlineData(8)] [InlineData(11)] [InlineData(12)] [InlineData(13)]
    public async Task AResetStreamIsNotARefusal(int code)
    {
        _answer = c => { c.Features.Get<IHttpResetFeature>()!.Reset(code); return Task.CompletedTask; };
        using var a = new TradeLockerAccount("k", _url);
        Assert.Equal("my-request-1", (await Lost(a)).ClientRequestId); Assert.Equal(1, _posts);
    }

    [Theory]
    [InlineData(400)] [InlineData(401)] [InlineData(403)] [InlineData(404)] [InlineData(429)] [InlineData(500)] [InlineData(502)] [InlineData(503)]
    public async Task APageOfAProxyIsNotARefusal(int code)
    {
        _answer = c => { c.Response.StatusCode = code; c.Response.ContentType = "text/html"; return c.Response.WriteAsync("<html>"); };
        using var a = new TradeLockerAccount("k", _url);
        await Lost(a); Assert.Equal(1, _posts);
    }

    [Fact]
    public async Task AnAnswerWithoutAStatusIsNotARefusal()
    {
        _answer = async c => { c.Response.ContentType = "application/grpc"; await c.Response.Body.WriteAsync(new byte[] { 0, 0, 0, 0, 0 }); };
        using var a = new TradeLockerAccount("k", _url);
        await Lost(a); Assert.Equal(1, _posts);
    }

    [Fact]
    public async Task AnAnswerThatIsTooLargeIsNotARefusal()
    {
        _answer = async c => { c.Response.ContentType = "application/grpc"; await c.Response.Body.WriteAsync(new byte[] { 0, 0x7f, 0, 0, 0 }); c.Response.AppendTrailer("grpc-status", "0"); };
        using var a = new TradeLockerAccount("k", _url);
        await Lost(a); Assert.Equal(1, _posts);
    }

    [Fact]
    public async Task ARefusalTheServerSentIsARefusal()
    {
        _answer = c => { c.Response.ContentType = "application/grpc"; c.Response.Headers["grpc-status"] = "7"; c.Response.Headers["grpc-message"] = "API_KEY_READ_ONLY: no"; return Task.CompletedTask; };
        using var a = new TradeLockerAccount("k", _url);
        var e = await Assert.ThrowsAsync<ApiException>(() => a.OrderSendAsync(new PlaceOrderRequest { ClientRequestId = "my-request-1" }));
        Assert.Equal(("API_KEY_READ_ONLY", "my-request-1"), (e.Code, e.ClientRequestId));
    }

    [Theory]
    [InlineData(301)] [InlineData(302)] [InlineData(303)] [InlineData(307)] [InlineData(308)]
    public async Task RedirectsAreNeverFollowed(int code)
    {
        var hits = 0; _answer = c => { hits++; c.Response.StatusCode = code; c.Response.Headers.Location = _url + "/other"; return Task.CompletedTask; };
        foreach (var handler in new HttpMessageHandler?[] { null, new SocketsHttpHandler(), new HttpClientHandler(), new Through(new SocketsHttpHandler()) })
        {
            using var a = new TradeLockerAccount("k", _url, null, handler); hits = 0;
            await Lost(a); Assert.Equal(1, hits);
            await Assert.ThrowsAsync<ApiException>(() => a.AuthenticateAsync(new AuthenticationRequest { Password = "secret" })); Assert.Equal(2, hits);
            handler?.Dispose();
        }
    }

    [Fact]
    public async Task AHandlerThatRepeatsCallsCannotRepeatATrade()
    {
        _answer = c => { c.Response.StatusCode = 503; return Task.CompletedTask; };
        using var repeat = new Repeat(new SocketsHttpHandler()); using var a = new TradeLockerAccount("k", _url, null, repeat);
        await Lost(a); Assert.Equal(1, _posts);
        await Assert.ThrowsAsync<ApiException>(() => a.AuthenticateAsync(new AuthenticationRequest())); Assert.Equal(2, _posts);
        await Assert.ThrowsAsync<ApiException>(() => a.AccountSummaryAsync()); Assert.True(_posts > 4); // a read may be repeated
    }

    [Fact]
    public async Task AUsedHandlerThatFollowsRedirectsIsRefused()
    {
        var handler = new SocketsHttpHandler(); using (var http = new HttpClient(handler, false)) { try { await http.GetAsync(_url); } catch (HttpRequestException) { } }
        Assert.Throws<ArgumentException>(() => new TradeLockerAccount("k", _url, null, handler));
    }

    public static IEnumerable<object[]> MadeUp() => new object[] { 8, 11, 12, 401, 403, 404, 429, 1 }.Select(x => new[] { x });
    private Task MakeUp(HttpContext c, int what)
    {
        if (what < 100 && what != 1) { c.Features.Get<IHttpResetFeature>()!.Reset(what); return Task.CompletedTask; }
        if (what == 1) { c.Response.ContentType = "application/grpc"; return c.Response.Body.WriteAsync(new byte[] { 0, 0, 0, 0, 0 }).AsTask(); } // no trailers
        c.Response.StatusCode = what; c.Response.ContentType = "text/html"; return c.Response.WriteAsync("<html>");
    }

    [Theory]
    [MemberData(nameof(MadeUp))]
    public async Task AnErrorMadeUpByTheNetworkIsNoRefusalOfAConnect(int what)
    {
        _answer = c => MakeUp(c, what); using var a = new TradeLockerAccount("k", _url);
        var one = await Assert.ThrowsAsync<ApiException>(() => a.ConnectAsync("42", "g")); Assert.Equal(one.ConnectionId, Assert.Single(a.ConnectionIds));
        var two = await Assert.ThrowsAsync<ApiException>(() => a.ConnectAsync("42", "g")); Assert.Equal(one.ConnectionId, two.ConnectionId); Assert.Equal(2, _posts);
        Assert.Equal(one.ConnectionId, Assert.Single(await a.DisconnectAllAsync()));
    }

    [Theory]
    [MemberData(nameof(MadeUp))]
    public async Task AnErrorMadeUpByTheNetworkIsNoAnswerAboutALostTrade(int what)
    {
        _answer = c => { c.Response.StatusCode = 503; return Task.CompletedTask; }; using var a = new TradeLockerAccount("k", _url); var s = new TradeLockerService(a); var lost = await Lost(a);
        var asked = 0; _answer = async c => { if (++asked <= 2) { await MakeUp(c, what); return; } c.Response.ContentType = "application/grpc"; await c.Response.Body.WriteAsync(new byte[] { 0, 0, 0, 0, 2, 0x18, 4 }); c.Response.AppendTrailer("grpc-status", "0"); };
        Assert.Equal(CommandState.Completed, (await s.ResolveOutcomeAsync(lost, TimeSpan.FromSeconds(20)))!.State);
        asked = -1000000; Assert.Same(lost, await Assert.ThrowsAsync<TradeOutcomeUnknownException>(() => s.ResolveOutcomeAsync(lost, TimeSpan.FromSeconds(1))));
        var e = await Assert.ThrowsAnyAsync<ApiException>(() => s.WaitForResultAsync("OrderSend", "my-request-1", TimeSpan.FromSeconds(1))); Assert.True(e is TradeOutcomeUnknownException, e.Code);
    }

    private sealed class Odd : HttpClientHandler { public new string AllowAutoRedirect { get; set; } = "what"; }

    [Fact]
    public async Task AnUnusualHandlerIsStillMadeSafe()
    {
        var hits = 0; _answer = c => { hits++; c.Response.StatusCode = 307; c.Response.Headers.Location = _url + "/other"; return Task.CompletedTask; };
        using var odd = new Odd(); using var a = new TradeLockerAccount("k", _url, null, odd); await Lost(a); Assert.Equal(1, hits);
    }

    [Fact]
    public void TheDefaultHandlerPingsAndDoesNotRedirect()
    {
        var method = typeof(TradeLockerAccount).Assembly.GetType("MetaRPC.TradeLocker.Transport")!.GetMethod("CreateHandler", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!;
        using var h = (SocketsHttpHandler)method.Invoke(null, null)!;
        Assert.False(h.AllowAutoRedirect); Assert.True(h.EnableMultipleHttp2Connections); Assert.Equal(TimeSpan.FromSeconds(20), h.KeepAlivePingDelay);
        Assert.Equal(TimeSpan.FromSeconds(10), h.KeepAlivePingTimeout); Assert.Equal(HttpKeepAlivePingPolicy.WithActiveRequests, h.KeepAlivePingPolicy);
    }

    [Fact]
    public async Task TheGrpcLibraryItselfNeverRetriesATrade()
    {
        _answer = c => { c.Response.ContentType = "application/grpc"; c.Response.Headers["grpc-status"] = "14"; return Task.CompletedTask; };
        using var a = new TradeLockerAccount("k", _url); await Lost(a); await Task.Delay(1500); Assert.Equal(1, _posts);
    }

    private sealed class OneThread : SynchronizationContext
    {
        public override void Post(SendOrPostCallback d, object? s) { } // nobody runs it: code that needs this thread would hang
    }

    [Fact]
    public void BlockingOnAUiThreadDoesNotHang()
    {
        _answer = async c => { c.Response.ContentType = "application/grpc"; await c.Response.Body.WriteAsync(new byte[] { 0, 0, 0, 0, 0 }); c.Response.AppendTrailer("grpc-status", "0"); };
        Exception? error = null; using var a = new TradeLockerAccount("k", _url); var s = new TradeLockerService(a);
        var ui = new Thread(() =>
        {
            SynchronizationContext.SetSynchronizationContext(new OneThread());
            try
            {
                a.AccountSummaryAsync().GetAwaiter().GetResult(); s.PositionsAsync().GetAwaiter().GetResult(); new TradeLockerSugar(s).CloseAllAsync().GetAwaiter().GetResult(); a.DisconnectAsync("x").GetAwaiter().GetResult(); a.DisconnectAllAsync().GetAwaiter().GetResult();
                try { a.OrderSendAsync(new PlaceOrderRequest()).GetAwaiter().GetResult(); } catch (TradeOutcomeUnknownException) { }
                try { a.ConnectAsync("1", "g").GetAwaiter().GetResult(); } catch (ApiException) { }
                try { s.SymbolAsync("EURUSD").GetAwaiter().GetResult(); } catch (ApiException) { }
                try { s.WaitForResultAsync("OrderSend", "my-request-1", TimeSpan.FromSeconds(1)).GetAwaiter().GetResult(); } catch (ApiException) { }
                var stream = a.OnTradeAsync().GetAsyncEnumerator(); stream.MoveNextAsync().AsTask().GetAwaiter().GetResult(); stream.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
            catch (Exception e) { error = e; }
        }) { IsBackground = true };
        ui.Start(); Assert.True(ui.Join(TimeSpan.FromSeconds(30)), "hangs"); Assert.Null(error);
    }

    private sealed class Through(HttpMessageHandler inner) : DelegatingHandler(inner);
    private sealed class Repeat(HttpMessageHandler inner) : DelegatingHandler(inner)
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage r, CancellationToken ct)
        {
            var answer = await base.SendAsync(r, ct);
            for (var i = 0; i < 2 && answer.StatusCode == HttpStatusCode.ServiceUnavailable; i++) answer = await base.SendAsync(r, ct);
            return answer;
        }
    }
}
