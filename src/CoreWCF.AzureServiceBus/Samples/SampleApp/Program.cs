// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System.Collections.Concurrent;
using System.Diagnostics;
using Azure.Core;
using Azure.Identity;
using Azure.Messaging.ServiceBus;
using CoreWCF;
using CoreWCF.Channels;
using CoreWCF.Configuration;
using CoreWCF.Queue.Common.Configuration;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using SsmClient = CoreWCF.ServiceModel.Channels;
// CoreWCF.AzureServiceBus end-to-end sample
// ─────────────────────────────────────────
// 1. Hosts a CoreWCF service over the Azure Service Bus binding.
// 2. Demonstrates BOTH communication patterns on the same binding:
//      a) one-way send         (ITestContract.Create)
//      b) request/reply        (IEchoContract.Echo)
// 3. The request/reply client encodes its reply destination in the SDK
//    ReplyTo header as:
//        sb://{namespace}/{replyQueue}?sessionId={sessionId}
//    and awaits the response on a session-enabled response queue, with the
//    sessionId chosen fresh per call.
//
// Two authentication modes (mutually exclusive — connection string wins if both set):
//   SB_CONN_STR      Azure Service Bus connection string with Send + Listen rights.
//   SB_FQNS          Fully-qualified namespace, e.g. comq-test-ns.servicebus.windows.net.
//                    Uses DefaultAzureCredential (az login / VS / managed identity).
// Optional:
//   SB_QUEUE_NAME    request queue name. Defaults to "tasks". Must exist.
//   SB_REPLY_QUEUE   session-enabled response queue. Defaults to "responses".
//                    Must exist AND have sessions enabled.

string? connStr = Environment.GetEnvironmentVariable("SB_CONN_STR");
string? fqnsEnv = Environment.GetEnvironmentVariable("SB_FQNS");
string queueName = Environment.GetEnvironmentVariable("SB_QUEUE_NAME") ?? "tasks";
string replyQueueName = Environment.GetEnvironmentVariable("SB_REPLY_QUEUE") ?? "responses";
int rrConcurrency = int.TryParse(Environment.GetEnvironmentVariable("SB_RR_CONCURRENCY"), out int c) && c > 0 ? c : 300;
int rrDurationSec = int.TryParse(Environment.GetEnvironmentVariable("SB_RR_DURATION"), out int d) && d > 0 ? d : 30;
int rrPrefetch = int.TryParse(Environment.GetEnvironmentVariable("SB_RR_PREFETCH"), out int p) && p >= 0 ? p : 300;

// SB_ROLE selects what this process does:
//   server  - host the CoreWCF service only; wait for Ctrl+C / shutdown signal
//   client  - run the request/reply load generator only (Scenario 2)
//   both    - default; host + run both scenarios in-process (backward compat)
string role = (Environment.GetEnvironmentVariable("SB_ROLE") ?? "both").Trim().ToLowerInvariant();
if (role != "server" && role != "client" && role != "both")
{
    Console.Error.WriteLine($"ERROR: SB_ROLE='{role}' is not valid. Use 'server', 'client', or 'both'.");
    return 2;
}
bool runServer = role is "server" or "both";
bool runClient = role is "client" or "both";

string fqns;
ServiceBusClient sdkClient;
AzureServiceBusBinding binding;

if (!string.IsNullOrWhiteSpace(connStr))
{
    fqns = ParseFqnsFromConnectionString(connStr);
    sdkClient = new ServiceBusClient(connStr);
    binding = new AzureServiceBusBinding(connStr);
}
else if (!string.IsNullOrWhiteSpace(fqnsEnv))
{
    fqns = fqnsEnv.Trim();
    TokenCredential credential = new DefaultAzureCredential(includeInteractiveCredentials: true);
    sdkClient = new ServiceBusClient(fqns, credential);
    binding = new AzureServiceBusBinding();
}
else
{
    Console.Error.WriteLine("ERROR: set either SB_CONN_STR or SB_FQNS.");
    Console.Error.WriteLine("       SB_CONN_STR    = 'Endpoint=sb://myns.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...'");
    Console.Error.WriteLine("       SB_FQNS        = 'myns.servicebus.windows.net'   (uses DefaultAzureCredential)");
    Console.Error.WriteLine("       SB_QUEUE_NAME  (optional, default 'tasks')        request queue, must exist");
    Console.Error.WriteLine("       SB_REPLY_QUEUE (optional, default 'responses')    session-enabled response queue, must exist");
    return 2;
}

string baseAddress = $"sb://{fqns}/{queueName}";

binding.ErrorHandlingStrategy = AzureServiceBusErrorHandlingStrategy.DeadLetter;
// Match server-side dispatch concurrency to the client-side load generator
// so the server isn't the bottleneck of the throughput test.
binding.MaxConcurrentCalls = Math.Max(1, rrConcurrency);
// Prefetch lets the broker push messages into the SDK's local buffer eagerly,
// so the processor doesn't pay an AMQP round-trip per receive.
binding.PrefetchCount = rrPrefetch;

Console.WriteLine("=== CoreWCF.AzureServiceBus Sample ===");

// Pre-warm ThreadPool. With async contracts we no longer block one TP thread
// per in-flight call, but the per-call continuations + the SDK's internal
// callbacks still benefit from headroom.
int desiredMin = Math.Max(rrConcurrency, 64);
ThreadPool.GetMinThreads(out int curWorker, out int curIo);
ThreadPool.SetMinThreads(Math.Max(desiredMin, curWorker), Math.Max(desiredMin, curIo));
Console.WriteLine($"Role         : {role} (PID {Environment.ProcessId})");
Console.WriteLine($"Auth mode    : {(string.IsNullOrEmpty(connStr) ? "DefaultAzureCredential" : "ConnectionString")}");
Console.WriteLine($"Namespace    : {fqns}");
Console.WriteLine($"Request queue: {queueName}");
Console.WriteLine($"Reply queue  : {replyQueueName} (must be session-enabled)");
Console.WriteLine($"Address      : {baseAddress}");
Console.WriteLine($"Concurrency  : {rrConcurrency} (server MaxConcurrentCalls + client workers)");
Console.WriteLine($"Prefetch     : {rrPrefetch} (both server pump and client reply-session receiver)");
Console.WriteLine();

Sample.ReceivedNames = new ConcurrentBag<string>();
Sample.MessageReceived = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
Sample.BaseAddress = baseAddress;

WebApplication? app = null;
if (runServer)
{
    WebApplicationBuilder builder = WebApplication.CreateBuilder();
    builder.WebHost.UseUrls("http://127.0.0.1:0");
    builder.Logging.SetMinimumLevel(LogLevel.Information);
    builder.Logging.AddSimpleConsole(o => o.SingleLine = true);

    builder.Services.AddSingleton<SampleService>();
    builder.Services.AddSingleton(sdkClient);
    builder.Services.AddServiceModelServices();
    builder.Services.AddQueueTransport();

    app = builder.Build();

    ((Microsoft.AspNetCore.Builder.IApplicationBuilder)app).UseServiceModel(services =>
    {
        services.AddService<SampleService>();
        services.AddServiceEndpoint<SampleService, ITestContract>(binding, Sample.BaseAddress!);
        services.AddServiceEndpoint<SampleService, IEchoContract>(binding, Sample.BaseAddress!);
    });

    Console.WriteLine("Starting CoreWCF host...");
    await app.StartAsync();
    Console.WriteLine("Host started. Waiting briefly for the Service Bus processor to spin up...");
    await Task.Delay(TimeSpan.FromSeconds(2));
}

int exitCode = 0;

if (runClient)
{
    // Scenario 1 (one-way Create) gates on the LOCAL SampleService receiving
    // the message. In multi-server / client-only mode the recipient may be a
    // different process, so the local TCS never completes. Skip it unless
    // we're hosting in the same process.
    if (runServer)
    {
        Console.WriteLine();
        Console.WriteLine("--- Scenario 1: one-way Create ---");
        exitCode |= await RunOneWayAsync(sdkClient, replyQueueName, baseAddress);
    }
    else
    {
        Console.WriteLine("Skipping Scenario 1 (one-way Create) — server is hosted by another process.");
    }

    Console.WriteLine();
    Console.WriteLine($"--- Scenario 2: sustained request/reply Echo (concurrency={rrConcurrency}, prefetch={rrPrefetch}, duration={rrDurationSec}s) ---");
    exitCode |= await RunSustainedRequestReplyAsync(sdkClient, replyQueueName, baseAddress, rrConcurrency, rrPrefetch, TimeSpan.FromSeconds(rrDurationSec));

    Console.WriteLine();
    Console.WriteLine(exitCode == 0 ? "OVERALL: PASS" : "OVERALL: FAIL");
}

if (runServer && !runClient)
{
    // Server-only mode: stay up until shutdown is requested (Ctrl+C, SIGTERM,
    // or the OS-level kill triggered by the test harness).
    Console.WriteLine($"Server ready (PID {Environment.ProcessId}). Listening on '{queueName}'. Press Ctrl+C to stop.");
    try
    {
        await app!.WaitForShutdownAsync();
    }
    catch (OperationCanceledException)
    {
        // Normal path on shutdown signal.
    }
}

if (app is not null)
{
    Console.WriteLine("Stopping host...");
    await app.StopAsync();
    await app.DisposeAsync();
}
await sdkClient.DisposeAsync();
return exitCode;

static async Task<int> RunOneWayAsync(ServiceBusClient client, string replyQueueName, string baseAddress)
{
    string name = $"corewcf-sample-{Guid.NewGuid():N}";
    Sample.MessageReceived = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

    Console.WriteLine($"Invoking ITestContract.Create('{name}')...");
    SsmClient.AzureServiceBusBinding clientBinding = new(client, replyQueueName);
    System.ServiceModel.ChannelFactory<ITestContract> factory = new(
        clientBinding,
        new System.ServiceModel.EndpointAddress(baseAddress));
    try
    {
        ITestContract channel = factory.CreateChannel();
        try
        {
            channel.Create(name);
            ((System.ServiceModel.ICommunicationObject)channel).Close();
        }
        catch
        {
            ((System.ServiceModel.ICommunicationObject)channel).Abort();
            throw;
        }
        factory.Close();
    }
    catch
    {
        factory.Abort();
        throw;
    }

    Console.WriteLine("Waiting up to 30s for the service to receive the message...");
    using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
    timeout.Token.Register(() => Sample.MessageReceived.TrySetException(
        new TimeoutException("Timed out waiting for the service to receive the message.")));

    Stopwatch sw = Stopwatch.StartNew();
    try
    {
        string received = await Sample.MessageReceived.Task;
        sw.Stop();
        if (received == name)
        {
            Console.WriteLine($"PASS  one-way: service received '{received}' in {sw.ElapsedMilliseconds} ms.");
            return 0;
        }

        Console.WriteLine($"FAIL  one-way: expected '{name}' but service received '{received}'.");
        return 1;
    }
    catch (Exception ex)
    {
        sw.Stop();
        Console.WriteLine($"FAIL  one-way ({sw.ElapsedMilliseconds} ms): {ex.GetType().Name}: {ex.Message}");
        return 1;
    }
}

static async Task<int> RunSustainedRequestReplyAsync(
    ServiceBusClient client,
    string replyQueueName,
    string baseAddress,
    int concurrency,
    int prefetch,
    TimeSpan duration)
{
    SsmClient.AzureServiceBusBinding clientBinding = new(client, replyQueueName)
    {
        PrefetchCount = prefetch,
    };
    System.ServiceModel.ChannelFactory<IEchoContract> factory = new(
        clientBinding,
        new System.ServiceModel.EndpointAddress(baseAddress));

    // One channel per worker. Each channel has its own reply session, so
    // workers don't serialize at the broker on a single session consumer.
    // This is the right shape for high-throughput request/reply over ASB:
    // session-per-client gives correlation + isolation, channel-per-worker
    // gives concurrency.
    IEchoContract[] channels = new IEchoContract[concurrency];
    for (int i = 0; i < concurrency; i++)
    {
        IEchoContract ch = factory.CreateChannel();
        ((System.ServiceModel.IContextChannel)ch).OperationTimeout = TimeSpan.FromSeconds(30);
        channels[i] = ch;
    }

    ConcurrentBag<double> latenciesMs = new();
    int failures = 0;

    using CancellationTokenSource cts = new(duration);

    Console.WriteLine($"Running for {duration.TotalSeconds:F0}s with {concurrency} concurrent worker(s) (one channel/session each, async)...");

    Stopwatch wallClock = Stopwatch.StartNew();

    Task[] workers = new Task[concurrency];
    for (int w = 0; w < concurrency; w++)
    {
        int workerId = w;
        IEchoContract myChannel = channels[w];
        // No Task.Run wrapper — the workers are fully async and only consume a
        // ThreadPool thread while running short continuations between awaits.
        workers[w] = RunWorkerAsync(workerId, myChannel, cts.Token, latenciesMs, () => Interlocked.Increment(ref failures));
    }

    try
    {
        await Task.WhenAll(workers);
    }
    finally
    {
        wallClock.Stop();
        foreach (IEchoContract ch in channels)
        {
            try { ((System.ServiceModel.ICommunicationObject)ch).Close(TimeSpan.FromSeconds(2)); }
            catch { ((System.ServiceModel.ICommunicationObject)ch).Abort(); }
        }
        try { factory.Close(TimeSpan.FromSeconds(5)); } catch { factory.Abort(); }
    }

    PrintSustainedStats(latenciesMs, failures, wallClock.Elapsed, concurrency);

    return failures == 0 ? 0 : 1;
}

static async Task RunWorkerAsync(int workerId, IEchoContract channel, CancellationToken token,
    ConcurrentBag<double> latenciesMs, Action recordFailure)
{
    while (!token.IsCancellationRequested)
    {
        string input = $"w{workerId:D3}-{Guid.NewGuid():N}";
        string expected = input.ToUpperInvariant();

        Stopwatch sw = Stopwatch.StartNew();
        try
        {
            string reply = await channel.EchoAsync(input).ConfigureAwait(false);
            sw.Stop();
            if (reply == expected)
            {
                latenciesMs.Add(sw.Elapsed.TotalMilliseconds);
            }
            else
            {
                recordFailure();
            }
        }
        catch (Exception) when (token.IsCancellationRequested)
        {
            // Final in-flight call cut short by the test deadline — not a real failure.
            break;
        }
        catch (Exception)
        {
            recordFailure();
        }
    }
}

static void PrintSustainedStats(ConcurrentBag<double> latenciesMs, int failures, TimeSpan elapsed, int concurrency)
{
    List<double> sorted = latenciesMs.ToList();
    sorted.Sort();

    int total = sorted.Count;
    Console.WriteLine();
    Console.WriteLine($"  Wall clock      : {elapsed.TotalSeconds,8:F2} s");
    Console.WriteLine($"  Concurrency     : {concurrency,8}");
    Console.WriteLine($"  Completed       : {total,8}");
    Console.WriteLine($"  Failures        : {failures,8}");

    if (total == 0)
    {
        Console.WriteLine("  No latency samples collected.");
        return;
    }

    double throughput = total / elapsed.TotalSeconds;
    Console.WriteLine($"  Throughput      : {throughput,8:F1} req/s");

    double min = sorted[0];
    double max = sorted[^1];
    double mean = 0;
    foreach (double v in sorted) mean += v;
    mean /= sorted.Count;

    double Percentile(double p)
    {
        if (sorted.Count == 1) return sorted[0];
        double idx = (p / 100.0) * (sorted.Count - 1);
        int lo = (int)Math.Floor(idx);
        int hi = (int)Math.Ceiling(idx);
        if (lo == hi) return sorted[lo];
        double frac = idx - lo;
        return sorted[lo] * (1 - frac) + sorted[hi] * frac;
    }

    Console.WriteLine();
    Console.WriteLine($"  Per-request latency (ms):");
    Console.WriteLine($"    min    : {min,8:F1}");
    Console.WriteLine($"    p50    : {Percentile(50),8:F1}");
    Console.WriteLine($"    mean   : {mean,8:F1}");
    Console.WriteLine($"    p90    : {Percentile(90),8:F1}");
    Console.WriteLine($"    p95    : {Percentile(95),8:F1}");
    Console.WriteLine($"    p99    : {Percentile(99),8:F1}");
    Console.WriteLine($"    max    : {max,8:F1}");
}

static string ParseFqnsFromConnectionString(string cs)
{
    foreach (string part in cs.Split(';', StringSplitOptions.RemoveEmptyEntries))
    {
        int eq = part.IndexOf('=');
        if (eq <= 0) continue;
        string key = part.Substring(0, eq).Trim();
        string val = part.Substring(eq + 1).Trim();
        if (string.Equals(key, "Endpoint", StringComparison.OrdinalIgnoreCase))
        {
            if (Uri.TryCreate(val, UriKind.Absolute, out Uri? uri))
            {
                return uri.Host;
            }
        }
    }
    throw new ArgumentException("Could not extract namespace from SB_CONN_STR. Expected an 'Endpoint=sb://...' segment.");
}

internal static class Sample
{
    public static string? BaseAddress;
    public static ConcurrentBag<string> ReceivedNames = new();
    public static TaskCompletionSource<string> MessageReceived = new();
}

[System.ServiceModel.ServiceContract]
[ServiceContract]
public interface ITestContract
{
    [System.ServiceModel.OperationContract(IsOneWay = true)]
    [OperationContract(IsOneWay = true)]
    void Create(string name);
}

[System.ServiceModel.ServiceContract]
[ServiceContract]
public interface IEchoContract
{
    // Two-way async: server returns the input uppercased. The reply travels
    // back over Service Bus to the session-enabled response queue identified
    // in the request's ReplyTo header. Declaring the operation as Task<T>
    // means the WCF proxy uses BeginRequest/EndRequest under the hood and the
    // caller's thread is never blocked while the reply is in flight.
    [System.ServiceModel.OperationContract(Action = "http://tempuri.org/IEchoContract/Echo",
        ReplyAction = "http://tempuri.org/IEchoContract/EchoResponse")]
    [OperationContract(Action = "http://tempuri.org/IEchoContract/Echo",
        ReplyAction = "http://tempuri.org/IEchoContract/EchoResponse")]
    Task<string> EchoAsync(string input);
}

public sealed class SampleService : ITestContract, IEchoContract
{
    public void Create(string name)
    {
        Console.WriteLine($"  -> SampleService.Create('{name}') invoked on thread {Environment.CurrentManagedThreadId}.");
        Sample.ReceivedNames.Add(name);
        Sample.MessageReceived.TrySetResult(name);
    }

    public Task<string> EchoAsync(string input)
    {
        string output = input?.ToUpperInvariant() ?? string.Empty;
        // No console log per call — at high concurrency this would dominate.
        return Task.FromResult(output);
    }
}
