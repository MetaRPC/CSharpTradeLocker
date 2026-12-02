using System;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Grpc.Core;

namespace MetaRPC.TradeLocker
{
    /// <summary>Network rules of the SDK: TLS, no redirects, keepalive pings, and nothing that must go out once goes out twice.</summary>
    internal static class Transport
    {
        internal static readonly TimeSpan PingDelay = TimeSpan.FromSeconds(20), PingTimeout = TimeSpan.FromSeconds(10), ConnectTimeout = TimeSpan.FromSeconds(20);

        /// <summary>The handler used when the caller gives none. Pings are sent only while a call or stream is open: servers close links that ping when idle.</summary>
        internal static HttpMessageHandler CreateHandler()
        {
#if NET8_0_OR_GREATER
            return new SocketsHttpHandler
            {
                AllowAutoRedirect = false, EnableMultipleHttp2Connections = true, ConnectTimeout = ConnectTimeout,
                KeepAlivePingDelay = PingDelay, KeepAlivePingTimeout = PingTimeout, KeepAlivePingPolicy = HttpKeepAlivePingPolicy.WithActiveRequests,
            };
#else
            // The same settings, by name: this build does not know the type, the runtime it runs on usually does.
            var type = Type.GetType("System.Net.Http.SocketsHttpHandler, System.Net.Http");
            if (type is null || !(Activator.CreateInstance(type) is HttpMessageHandler handler)) return new HttpClientHandler { AllowAutoRedirect = false };
            void Set(string name, object value) => type.GetProperty(name)?.SetValue(handler, value);
            Set("AllowAutoRedirect", false); Set("EnableMultipleHttp2Connections", true); Set("ConnectTimeout", ConnectTimeout);
            Set("KeepAlivePingDelay", PingDelay); Set("KeepAlivePingTimeout", PingTimeout);
            if (type.GetProperty("KeepAlivePingPolicy") is { } policy) policy.SetValue(handler, Enum.Parse(policy.PropertyType, "WithActiveRequests"));
            return handler;
#endif
        }

        /// <summary>Turns redirects off in a handler the caller gave, or refuses it when that is no longer possible.</summary>
        internal static HttpMessageHandler WithoutRedirects(HttpMessageHandler given)
        {
            for (HttpMessageHandler? h = given; h != null; h = (h as DelegatingHandler)?.InnerHandler)
            {
                if (h is HttpClientHandler client && !client.AllowAutoRedirect) continue;
                System.Reflection.PropertyInfo? redirect;
                try { redirect = h.GetType().GetProperty("AllowAutoRedirect"); }
                catch (System.Reflection.AmbiguousMatchException) { redirect = typeof(HttpClientHandler).IsInstanceOfType(h) ? typeof(HttpClientHandler).GetProperty("AllowAutoRedirect") : null; }
                if (redirect is null || redirect.PropertyType != typeof(bool) || !(bool)redirect.GetValue(h)!) continue;
                try { redirect.SetValue(h, false); }
                catch (Exception e) { throw new ArgumentException("This handler follows redirects and is already in use. Create it with AllowAutoRedirect = false.", nameof(given), e); }
            }
            return given;
        }

        /// <summary>Checks a server address. Plain http:// is only for this computer: anything else would show the key and the sign-in to the network.</summary>
        internal static string CheckServer(string server)
        {
            var text = server.Contains("://") ? server : "https://" + server;
            if (!Uri.TryCreate(text, UriKind.Absolute, out var uri) || uri.Host.Length == 0 || (uri.Scheme != "https" && uri.Scheme != "http"))
                throw new ArgumentException("The server must look like https://host:443.", nameof(server));
            if (uri.Scheme == "http" && uri.Host != "localhost" && uri.Host != "127.0.0.1" && uri.Host != "[::1]")
                throw new ArgumentException("Plain http:// is allowed only for localhost, 127.0.0.1 and [::1]. Use https://.", nameof(server));
            return text;
        }
    }

    /// <summary>What one call that must not be repeated saw on the wire.</summary>
    internal sealed class Wire
    {
        internal static readonly AsyncLocal<Wire?> Current = new AsyncLocal<Wire?>();
        internal volatile HttpResponseMessage? Response;
        /// <summary>The body may leave only once. False for reads, which may be repeated.</summary>
        internal readonly bool Once;
        internal Wire(bool once = true) => Once = once;

        /// <summary>The gRPC status the server wrote itself, or null when there was none (cut link, proxy page, missing trailers).</summary>
        internal StatusCode? Sent()
        {
            var r = Response;
            if (r is null || r.StatusCode != HttpStatusCode.OK) return null;
            if (!r.Headers.TryGetValues("grpc-status", out var values) && !r.TrailingHeaders.TryGetValues("grpc-status", out values)) return null;
            foreach (var v in values) if (int.TryParse(v, out var code)) return (StatusCode)code;
            return null;
        }

        /// <summary>
        /// True only when the server itself refused the call. A status the client library made up, and every status after which the call may
        /// still have run, is not a refusal.
        /// </summary>
        internal bool Refused(RpcException e)
        {
            if (Sent() != e.StatusCode) return false;
            switch (e.StatusCode)
            {
                // A service in the middle of an update can answer these after the trade already reached the broker, with any text.
                case StatusCode.OK: case StatusCode.Unavailable: case StatusCode.DeadlineExceeded: case StatusCode.Unknown: case StatusCode.Internal: case StatusCode.Cancelled:
                    return false;
                case StatusCode.InvalidArgument: case StatusCode.NotFound: case StatusCode.AlreadyExists: case StatusCode.PermissionDenied: case StatusCode.Unauthenticated:
                case StatusCode.FailedPrecondition: case StatusCode.Unimplemented: case StatusCode.OutOfRange:
                    return true;
                default: // ResourceExhausted, Aborted, DataLoss: a relay can make these up, so they need a reason from the service
                    return ApiException.Reason(e.Status.Detail) != null;
            }
        }
    }

    /// <summary>Lets the body of a call marked with <see cref="Wire.Current"/> leave only once, whatever the handlers below do (redirect, retry).</summary>
    internal sealed class OnceHandler : DelegatingHandler
    {
        internal OnceHandler(HttpMessageHandler inner) : base(inner) { }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var wire = Wire.Current.Value;
            if (wire is null) return await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
            if (wire.Once && request.Content != null) request.Content = new OnceContent(request.Content);
            var response = await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
            wire.Response = response;
            return response;
        }

        private sealed class OnceContent : HttpContent
        {
            private readonly HttpContent _inner;
            private int _sent;
            internal OnceContent(HttpContent inner)
            {
                _inner = inner;
                foreach (var h in inner.Headers) Headers.TryAddWithoutValidation(h.Key, h.Value);
            }
            protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
            {
                if (Interlocked.Exchange(ref _sent, 1) != 0) throw new InvalidOperationException("This call is never sent twice.");
                return _inner.CopyToAsync(stream, context);
            }
#if NET8_0_OR_GREATER
            protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context, CancellationToken cancellationToken)
            {
                if (Interlocked.Exchange(ref _sent, 1) != 0) throw new InvalidOperationException("This call is never sent twice.");
                return _inner.CopyToAsync(stream, context, cancellationToken);
            }
#endif
            protected override bool TryComputeLength(out long length) { length = 0; return false; }
            protected override void Dispose(bool disposing) { if (disposing) _inner.Dispose(); base.Dispose(disposing); }
        }
    }
}
