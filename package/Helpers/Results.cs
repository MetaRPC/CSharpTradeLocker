using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.Serialization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Google.Protobuf;
using Grpc.Core;
using MetaRPC.TradeLocker.Api;

namespace MetaRPC.TradeLocker.Api
{
    public sealed partial class Command
    {
        /// <summary>
        /// The connection this command was sent on. The SDK fills it in and uses it when it asks again. It is not part of the message, so a copy
        /// made with Clone() does not have it.
        /// </summary>
        [JsonIgnore, IgnoreDataMember] public string ConnectionId => Link?.Id ?? "";
        internal Link? Link { get; set; }
        /// <summary>A limit or stop order: it can stay SUBMITTED for days.</summary>
        internal bool Resting { get; set; }
    }

    /// <summary>JSON of a message with secrets: the same short text as in a log.</summary>
    internal sealed class HiddenJson<T> : JsonConverter<T> where T : ICustomDiagnosticMessage
    {
        public override T Read(ref Utf8JsonReader reader, Type type, JsonSerializerOptions options) => throw new NotSupportedException("Use the protobuf JsonParser.");
        public override void Write(Utf8JsonWriter writer, T value, JsonSerializerOptions options) => writer.WriteRawValue(value.ToDiagnosticString());
    }

    // Printing these messages or writing them as JSON must not show secrets.
    [JsonConverter(typeof(HiddenJson<AuthenticationRequest>)), DataContract]
    public sealed partial class AuthenticationRequest : ICustomDiagnosticMessage
    {
        /// <summary>Text for logs, without the secrets.</summary>
        public string ToDiagnosticString() => "{ \"AuthenticationRequest\": \"(hidden)\" }";
    }
    [JsonConverter(typeof(HiddenJson<AuthenticationReply>)), DataContract]
    public sealed partial class AuthenticationReply : ICustomDiagnosticMessage
    {
        /// <summary>Text for logs, without the grant.</summary>
        public string ToDiagnosticString() => "{ \"accounts\": " + Accounts.Count + " }";
    }
    [JsonConverter(typeof(HiddenJson<ConnectRequest>)), DataContract]
    public sealed partial class ConnectRequest : ICustomDiagnosticMessage
    {
        /// <summary>Text for logs, without the grant.</summary>
        public string ToDiagnosticString() => "{ \"accountId\": " + JsonSerializer.Serialize(AccountId) + " }";
    }
    [JsonConverter(typeof(HiddenJson<ConnectionData>)), DataContract]
    public sealed partial class ConnectionData : ICustomDiagnosticMessage
    {
        /// <summary>Text for logs, with a short connection id.</summary>
        public string ToDiagnosticString() => "{ \"id\": " + JsonSerializer.Serialize(Link.Short(Id)) + ", \"accountId\": " + JsonSerializer.Serialize(AccountId) + ", \"environment\": " + JsonSerializer.Serialize(Environment) + " }";
    }
    [JsonConverter(typeof(HiddenJson<ReconnectData>)), DataContract]
    public sealed partial class ReconnectData : ICustomDiagnosticMessage
    {
        /// <summary>Text for logs, with a short connection id.</summary>
        public string ToDiagnosticString() => "{ \"id\": " + JsonSerializer.Serialize(Link.Short(Id)) + ", \"accountId\": " + JsonSerializer.Serialize(AccountId) + ", \"linkWasRecreated\": " + (LinkWasRecreated ? "true" : "false") + " }";
    }
}

namespace MetaRPC.TradeLocker
{
    /// <summary>One connection id and the account it belongs to. The same id can be used for another account after a disconnect.</summary>
    internal sealed class Slot
    {
        internal readonly object Gate = new object();
        internal readonly string Id;
        internal string Account = "";                                  // "" = not known yet
        internal int Epoch;                                            // goes up when the id moves to another account
        internal int Version;                                          // goes up on every Connect and Disconnect
        internal IReadOnlyList<Instrument>? Symbols;
        internal readonly List<string> Connecting = new List<string>(); // accounts a Connect is asking for right now
        internal Slot(string id) => Id = id;

        internal void Bind(string account)
        {
            lock (Gate) { if (Account.Length > 0 && Account != account) Epoch++; Account = account; Version++; Symbols = null; }
        }
        /// <summary>A Connect to this account got no clear answer: the id may belong to it now, or still to the earlier one.</summary>
        internal void Unclear(string account)
        {
            lock (Gate) { if (Account.Length > 0 && Account != account) { Epoch++; Account = "?"; } Version++; Symbols = null; }
        }
        /// <summary>The service told which account the id belongs to.</summary>
        internal void Told(string account) { lock (Gate) { if (account.Length == 0 || Account == account) return; if (Account.Length > 0 && Account != "?") Epoch++; Account = account; Version++; Symbols = null; } }
        internal void Closed()
        {
            lock (Gate) { if (Account.Length == 0) Account = "?"; Version++; Symbols = null; }
        }
    }

    /// <summary>What a call, stream or helper holds on to from its start to its end.</summary>
    internal sealed class Link
    {
        internal readonly Slot Slot;
        private readonly int _epoch;
        internal string Id => Slot.Id;
        internal Link(Slot slot) { Slot = slot; lock (slot.Gate) _epoch = slot.Epoch; }

        /// <summary>The id now belongs to another account.</summary>
        internal bool Stale { get { lock (Slot.Gate) return Slot.Epoch != _epoch; } }

        /// <summary>The error that stops a step on this connection, or null.</summary>
        internal ApiException? Problem(string operation = "", string clientRequestId = "")
        {
            lock (Slot.Gate)
            {
                if (Slot.Epoch != _epoch)
                    return new ApiException("CONNECTION_REUSED", "CONNECTION_REUSED: connection " + Short(Id) + " belongs, or may belong, to another account now. This call is for the earlier one and was not sent. Connect again.", StatusCode.FailedPrecondition, null, operation, clientRequestId, Id);
                foreach (var account in Slot.Connecting)
                    if (Slot.Account.Length > 0 && Slot.Account != account)
                        return new ApiException("CONNECTION_CHANGING", "CONNECTION_CHANGING: a Connect is moving connection " + Short(Id) + " to another account. This call was not sent.", StatusCode.Unavailable, null, operation, clientRequestId, Id);
            }
            return null;
        }
        internal static string Short(string id) => id.Length > 8 ? id.Substring(0, 8) + "..." : id;
    }

    /// <summary>The service refused the call, or it could not be reached.</summary>
    public class ApiException : Exception
    {
        /// <summary>Stable reason, for example TERMINAL_INSTANCE_NOT_FOUND, or the gRPC status name.</summary>
        public string Code { get; }
        /// <summary>The gRPC status.</summary>
        public StatusCode StatusCode { get; }
        /// <summary>The trading operation this is about, for example OrderSend. Empty for other calls.</summary>
        public string Operation { get; }
        /// <summary>The request id of the trading call. Empty for other calls.</summary>
        public string ClientRequestId { get; }
        /// <summary>The connection the call was made on. Empty when there was none. Treat it as a secret: it is not part of the message text.</summary>
        [JsonIgnore, IgnoreDataMember] public string ConnectionId { get; }
        /// <summary>The server itself wrote this status. False when the network or a proxy made it up.</summary>
        internal bool FromServer { get; set; } = true;
        /// <summary>Creates the exception.</summary>
        public ApiException(string code, string message, StatusCode status, Exception? inner = null, string operation = "", string clientRequestId = "", string connectionId = "") : base(message, inner)
        { Code = code; StatusCode = status; Operation = operation; ClientRequestId = clientRequestId; ConnectionId = connectionId; }

        internal static ApiException From(RpcException e, string operation = "", string clientRequestId = "", string connectionId = "") =>
            new ApiException(Reason(e.Status.Detail) ?? e.StatusCode.ToString(), e.Status.Detail, e.StatusCode, e, operation, clientRequestId, connectionId);

        /// <summary>The same error with the ids of the trade it stopped.</summary>
        internal ApiException With(string operation, string clientRequestId, string connectionId) => new ApiException(Code, Message, StatusCode, this, operation, clientRequestId, connectionId) { FromServer = FromServer };

        /// <summary>The code, the message and, for a trade, the request id. Never the key and never the whole connection id.</summary>
        public override string ToString() => (ClientRequestId.Length > 0 ? "[" + Code + " " + Operation + " " + ClientRequestId + "] " : "[" + Code + "] ") + base.ToString();

        /// <summary>The service gave a reason of its own. Without one the error came from the network or from a proxy.</summary>
        internal bool HasReason => Reason(Message) != null;

        /// <summary>The reason of a status text: "REASON: text", or a text that is one such word and nothing else.</summary>
        internal static string? Reason(string? detail)
        {
            if (string.IsNullOrEmpty(detail)) return null;
            var end = detail!.IndexOf(':');
            if (end < 0) end = detail.Length;
            if (end < 3) return null;
            for (var i = 0; i < end; i++) { var c = detail[i]; if (!((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_')) return null; }
            return detail.Substring(0, end);
        }

        /// <summary>The service may well answer a moment later.</summary>
        internal bool IsPassing => Resubscribes || StatusCode == StatusCode.DeadlineExceeded || !FromServer;

        /// <summary>A stream that ended with this error is subscribed again.</summary>
        internal bool Resubscribes
        {
            get
            {
                switch (StatusCode)
                {
                    case StatusCode.Unavailable: case StatusCode.ResourceExhausted: return true;
                    case StatusCode.Internal: case StatusCode.Unknown: case StatusCode.Cancelled: if (!HasReason) return true; break;
                }
                return Code == "RATE_LIMITED" || Code == "AUTHORITY_BUSY" || Code == "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE" || Code == "ACCOUNT_RESYNCHRONIZATION_REQUIRED";
            }
        }

        /// <summary>The service answered that it knows no such command on this connection.</summary>
        internal bool IsNoRecord => FromServer && StatusCode == StatusCode.NotFound && Message == "Command not found.";
    }

    /// <summary>
    /// A trading call lost its answer, or a helper was stopped after it had sent one. The trade may or may not have happened. It was NOT sent again.
    /// Call <c>ResolveOutcomeAsync</c> and check the open positions before you do anything else.
    /// </summary>
    public sealed class TradeOutcomeUnknownException : ApiException
    {
        /// <summary>The code, the same in every MetaRPC SDK.</summary>
        public const string OutcomeUnknown = "TRADE_OUTCOME_UNKNOWN";
        internal bool Resting { get; }
        internal Link? Link { get; }
        /// <summary>Why the question about this trade could not be answered, or null. The question was refused, not the trade.</summary>
        public ApiException? QuestionError { get; internal set; }
        /// <summary>What <c>BuyMarketAndWaitAsync</c> knew when it was stopped, or null.</summary>
        public TradeResult? Result { get; internal set; }
        /// <summary>What <c>CloseAllAsync</c> had done when it was stopped. Empty for other calls.</summary>
        public IReadOnlyList<CloseResult> Results { get; internal set; } = Array.Empty<CloseResult>();
        /// <summary>Creates the exception.</summary>
        public TradeOutcomeUnknownException(string operation, string clientRequestId, string connectionId, RpcException cause) : this(operation, clientRequestId, connectionId, null, cause, false) { }
        internal TradeOutcomeUnknownException(string operation, string clientRequestId, Link link, RpcException cause, bool resting) : this(operation, clientRequestId, link.Id, link, cause, resting) { }
        private TradeOutcomeUnknownException(string operation, string clientRequestId, string connectionId, Link? link, RpcException cause, bool resting)
            : base(OutcomeUnknown, $"{OutcomeUnknown}: {operation} {clientRequestId} on connection {MetaRPC.TradeLocker.Link.Short(connectionId)}: the result is not known ({cause.StatusCode}). It may or may not have been executed. It was not sent again.",
                cause.StatusCode, cause, operation, clientRequestId, connectionId) { Resting = resting; Link = link; }
    }

    /// <summary>You cancelled Connect while it was on its way. The connection may still open; Disconnect waits for it.</summary>
    public sealed class ConnectStoppedException : OperationCanceledException
    {
        /// <summary>The id that was sent. It is also in ConnectionIds. Treat it as a secret.</summary>
        [JsonIgnore, IgnoreDataMember] public string ConnectionId { get; }
        internal ConnectStoppedException(string connectionId, System.Threading.CancellationToken token) : base("You cancelled Connect. The connection may still open; Disconnect waits for it.", token) => ConnectionId = connectionId;
    }

    /// <summary>
    /// You cancelled a helper, and no outcome is unknown: everything it did is in <see cref="Results"/> or <see cref="Result"/>. A close in there can still be
    /// SUBMITTED (the broker took it and has not settled it): WaitForResultAsync settles it.
    /// </summary>
    public sealed class TradeStoppedException : OperationCanceledException
    {
        /// <summary>What <c>CloseAllAsync</c> did before it stopped. Positions with Attempted false were not touched.</summary>
        public IReadOnlyList<CloseResult> Results { get; }
        /// <summary>What <c>BuyMarketAndWaitAsync</c> did, or null.</summary>
        public TradeResult? Result { get; }
        internal TradeStoppedException(IReadOnlyList<CloseResult> results, TradeResult? result, System.Threading.CancellationToken token)
            : base(result is null ? "You stopped the helper. Look at Results for what it did." : "You stopped the helper after the order was done: " + result, token) { Results = results; Result = result; }
    }

    /// <summary>A stream lost the service and is about to subscribe again.</summary>
    [DebuggerDisplay("{ToString(),nq}")]
    public sealed class StreamReconnect
    {
        /// <summary>OnQuotes, OnTrade or OnAccount.</summary>
        public string Stream { get; }
        /// <summary>Why. Its Code is STREAM_ENDED after a normal end (a service update) and STREAM_SILENT when no event came for too long.</summary>
        public ApiException Reason { get; }
        /// <summary>The connection the stream belongs to. It never changes.</summary>
        [JsonIgnore, IgnoreDataMember] public string ConnectionId { get; }
        internal StreamReconnect(string stream, ApiException reason, string connectionId) { Stream = stream; Reason = reason; ConnectionId = connectionId; }
        /// <summary>One line for a log.</summary>
        public override string ToString() => Stream + ": " + Reason.Code;
    }

    /// <summary>What a market order did: the command, and the position that was found after it.</summary>
    public sealed class TradeResult
    {
        /// <summary>The last known state of the command. COMPLETED means "processing finished", not "fully filled".</summary>
        public Command Command { get; }
        /// <summary>
        /// The position this order belongs to, or null. Only an id the broker gave for this order counts. Without one it is null, also when exactly one
        /// new position of the right size is there: it can be another trade's. Look at <see cref="Candidates"/> and <see cref="ReadError"/> then.
        /// </summary>
        public Position? Position { get; }
        /// <summary>The whole size of <see cref="Position"/> in units. On an account that nets positions it can contain older units: see <see cref="ExistedBefore"/> and <see cref="Filled"/>.</summary>
        public decimal? Size => TradeLockerAccount.Dec(Position?.Quantity);
        /// <summary>A position of this symbol was open before this order and is different now. Do not touch its stop, and close only <see cref="Filled"/> units.</summary>
        public bool ExistedBefore { get; }
        /// <summary>The units this order added, never more than you ordered, or null when it cannot be told.</summary>
        public decimal? Filled { get; }
        /// <summary>Positions of this symbol that are new or bigger or changed sides since before the order. Any of them can be another trade's.</summary>
        public IReadOnlyList<Position> Candidates { get; }
        /// <summary>Ids of positions of this symbol that were open before the order and are gone or smaller now. If there are any, it cannot be told what this order did.</summary>
        public IReadOnlyList<string> OlderChanged { get; }
        /// <summary>Set when the positions could not be read. A position may be open: check it yourself.</summary>
        public ApiException? ReadError { get; }
        internal TradeResult(Command command, Position? position, IReadOnlyList<Position> candidates, ApiException? readError, bool existedBefore = false, decimal? filled = null, IReadOnlyList<string>? olderChanged = null)
        { Command = command; Position = position; Candidates = candidates; ReadError = readError; OlderChanged = olderChanged ?? Array.Empty<string>(); ExistedBefore = existedBefore || OlderChanged.Count > 0; Filled = filled; }
        /// <summary>One line for a log.</summary>
        public override string ToString() => Position is { } p ? $"{Command.State}: position {p.Id}, size {p.Quantity?.Value ?? "not available"}"
                + (ExistedBefore ? ", it existed before, " + (Filled is { } f ? TradeLockerAccount.Dec(f).Value + " units are from this order" : "cannot tell what this order added") : "")
            : ReadError is { } e ? $"{Command.State}: the positions could not be read ({e.Code}). A position may be open."
            : OlderChanged.Count > 0 ? $"{Command.State}: an older position changed, cannot tell what this order did. Check your positions."
            : Candidates.Count > 0 ? $"{Command.State}: the broker gave no position id. {Candidates.Count} position(s) changed, it cannot be told whether one is yours. Check them by hand."
            : $"{Command.State} {Command.ErrorCode}: no position found".Replace(" :", ":");
    }

    /// <summary>What happened to one position of <c>CloseAllAsync</c>.</summary>
    public sealed class CloseResult
    {
        /// <summary>The position.</summary>
        public string PositionId { get; }
        /// <summary>The request id of its close. Empty when nothing was sent.</summary>
        public string ClientRequestId { get; }
        /// <summary>The answer, or null.</summary>
        public Command? Command { get; }
        /// <summary>The error, or null. A <see cref="TradeOutcomeUnknownException"/> means the close may have happened.</summary>
        public ApiException? Error { get; }
        /// <summary>False when this position was not tried, because an earlier one ended with an unknown outcome or you cancelled.</summary>
        public bool Attempted { get; }
        internal CloseResult(string positionId, string clientRequestId, Command? command, ApiException? error, bool attempted)
        { PositionId = positionId; ClientRequestId = clientRequestId; Command = command; Error = error; Attempted = attempted; }
        /// <summary>Nobody knows yet whether this close happened.</summary>
        public bool IsUnknown => Error is TradeOutcomeUnknownException || Command?.State == CommandState.ExecutionUnknown;
        /// <summary>One line for a log.</summary>
        public override string ToString() => $"position {PositionId}: " + (!Attempted ? "not tried" : Error is { } e ? e.Code : Command!.State + " " + Command.ErrorCode).TrimEnd();
    }

    /// <summary>Between the reader of a stream and the caller's loop: keeps only the newest event (of each symbol, for quotes).</summary>
    internal sealed class Mailbox
    {
        private readonly object _gate = new object();
        private readonly List<KeyValuePair<string, StreamEvent>> _waiting = new List<KeyValuePair<string, StreamEvent>>();
        private System.Threading.Tasks.TaskCompletionSource<bool>? _signal;
        private bool _ended;
        private Exception? _error;

        internal void Put(StreamEvent e)
        {
            var key = e.Quote?.SymbolId ?? "";
            lock (_gate)
            {
                var item = new KeyValuePair<string, StreamEvent>(key, e); var at = _waiting.FindIndex(x => x.Key == key);
                if (at < 0) _waiting.Add(item); else _waiting[at] = item;
            }
            Wake();
        }
        internal void End(Exception? error) { lock (_gate) { if (_ended) return; _ended = true; _error = error; } Wake(); }
        private void Wake() { System.Threading.Tasks.TaskCompletionSource<bool>? s; lock (_gate) { s = _signal; _signal = null; } s?.TrySetResult(true); }

        /// <summary>The next event, or null at the end. Throws the error the stream ended with.</summary>
        internal async System.Threading.Tasks.Task<StreamEvent?> TakeAsync()
        {
            while (true)
            {
                System.Threading.Tasks.Task wait;
                lock (_gate)
                {
                    if (_waiting.Count > 0) { var e = _waiting[0].Value; _waiting.RemoveAt(0); return e; }
                    if (_ended) { if (_error != null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(_error).Throw(); return null; }
                    _signal ??= new System.Threading.Tasks.TaskCompletionSource<bool>(System.Threading.Tasks.TaskCreationOptions.RunContinuationsAsynchronously);
                    wait = _signal.Task;
                }
                await wait.ConfigureAwait(false);
            }
        }
    }
}
