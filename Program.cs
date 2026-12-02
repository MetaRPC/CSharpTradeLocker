using MetaRPC.CSharpTradeLocker.Examples;

// dotnet run -- <1|2|3> [api key]
Console.OutputEncoding = System.Text.Encoding.UTF8; // account names can have any letters
var apiKey = args.Length > 1 ? args[1] : null;
using var stop = new Stopper(); // Ctrl+C and SIGTERM
switch (args.Length > 0 ? args[0] : "1")
{
    case "1": await stop.RunAsync(token => QuickStart.RunAsync(apiKey, token)); break;
    case "2": await stop.RunAsync(token => Streaming.RunAsync(apiKey, token)); break;
    case "3": await stop.RunAsync(token => Trading.RunAsync(apiKey, token)); break;
    default: Console.WriteLine("1 = quick start, 2 = streaming, 3 = trading (demo account only)"); break;
}
return Environment.ExitCode;
