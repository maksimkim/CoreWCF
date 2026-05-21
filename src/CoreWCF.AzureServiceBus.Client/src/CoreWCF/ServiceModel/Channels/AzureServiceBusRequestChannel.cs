// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.ServiceModel.Channels;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using CoreWCF.Runtime;

namespace CoreWCF.ServiceModel.Channels
{
    /// <summary>
    /// Request/reply channel over Azure Service Bus.
    /// </summary>
    /// <remarks>
    /// <para>
    /// One session id per channel instance (constant for the channel's lifetime).
    /// All outbound requests carry <c>ReplyTo = sb://{ns}/{replyQueue}?sessionId={channelSessionId}</c>
    /// plus a fresh <c>CorrelationId</c>. The server echoes that
    /// <c>CorrelationId</c> on the reply, and a background receive loop on the
    /// channel's reply-session receiver dispatches incoming replies onto the
    /// matching <see cref="TaskCompletionSource{TResult}"/>.
    /// </para>
    /// <para>
    /// Multiple in-flight requests on the same channel are safe — they're keyed
    /// independently by <c>CorrelationId</c>. To get concurrency across the
    /// broker, use one channel per concurrent caller (sessions are
    /// single-consumer at the broker).
    /// </para>
    /// </remarks>
    internal sealed class AzureServiceBusRequestChannel : ChannelBase, IRequestChannel
    {
        private readonly AzureServiceBusRequestChannelFactory _parent;
        private readonly MessageEncoder _encoder;
        private readonly string _sessionId;
        private readonly ConcurrentDictionary<string, TaskCompletionSource<Message>> _pending =
            new(StringComparer.Ordinal);
        private readonly SemaphoreSlim _receiverInitLock = new(1, 1);
        private ServiceBusSender? _sender;
        private ServiceBusSessionReceiver? _receiver;
        private CancellationTokenSource? _receiveLoopCts;
        private Task? _receiveLoop;

        public AzureServiceBusRequestChannel(
            AzureServiceBusRequestChannelFactory parent,
            System.ServiceModel.EndpointAddress address,
            Uri via,
            MessageEncoder encoder)
            : base(parent)
        {
            _parent = parent;
            RemoteAddress = address ?? throw new ArgumentNullException(nameof(address));
            Via = via ?? throw new ArgumentNullException(nameof(via));
            _encoder = encoder ?? throw new ArgumentNullException(nameof(encoder));

            if (!string.Equals(address.Uri.Scheme, AzureServiceBusConstants.Scheme, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException($"Endpoint scheme must be '{AzureServiceBusConstants.Scheme}' but was '{address.Uri.Scheme}'.");
            }

            _sessionId = Guid.NewGuid().ToString("N");
        }

        public System.ServiceModel.EndpointAddress RemoteAddress { get; }

        public Uri Via { get; }

        internal string SessionId => _sessionId;

        private string ResolveRequestQueueName() => RemoteAddress.Uri.AbsolutePath.TrimStart('/');

        private string ResolveNamespace() => RemoteAddress.Uri.Host;

        protected override void OnOpen(TimeSpan timeout)
        {
            _sender = _parent.Client.CreateSender(ResolveRequestQueueName());
        }

        protected override IAsyncResult OnBeginOpen(TimeSpan timeout, AsyncCallback callback, object state)
        {
            OnOpen(timeout);
            return Task.CompletedTask.ToApm(callback, state);
        }

        protected override void OnEndOpen(IAsyncResult result) => result.ToApmEnd();

        protected override void OnAbort() => CloseInternalAsync(abort: true).GetAwaiter().GetResult();

        protected override void OnClose(TimeSpan timeout)
            => CloseInternalAsync(abort: false).GetAwaiter().GetResult();

        protected override IAsyncResult OnBeginClose(TimeSpan timeout, AsyncCallback callback, object state)
            => CloseInternalAsync(abort: false).ToApm(callback, state);

        protected override void OnEndClose(IAsyncResult result) => result.ToApmEnd();

        private async Task CloseInternalAsync(bool abort)
        {
            CancellationTokenSource? cts = _receiveLoopCts;
            _receiveLoopCts = null;
            if (cts != null)
            {
                try { cts.Cancel(); } catch { /* swallow */ }
            }

            Task? loop = _receiveLoop;
            _receiveLoop = null;
            if (loop != null)
            {
                try { await loop.ConfigureAwait(false); }
                catch { /* swallow shutdown errors */ }
            }

            cts?.Dispose();

            foreach (var kv in _pending)
            {
                kv.Value.TrySetException(new System.ServiceModel.CommunicationObjectAbortedException(
                    $"Channel was {(abort ? "aborted" : "closed")} before reply for correlation id '{kv.Key}' arrived."));
            }
            _pending.Clear();

            ServiceBusSessionReceiver? receiver = _receiver;
            _receiver = null;
            if (receiver != null)
            {
                try { await receiver.DisposeAsync().ConfigureAwait(false); } catch { /* swallow */ }
            }

            ServiceBusSender? sender = _sender;
            _sender = null;
            if (sender != null)
            {
                try { await sender.CloseAsync().ConfigureAwait(false); } catch { /* swallow */ }
            }
        }

        private async Task EnsureReceiverAsync(CancellationToken token)
        {
            if (_receiver != null)
            {
                return;
            }

            await _receiverInitLock.WaitAsync(token).ConfigureAwait(false);
            try
            {
                if (_receiver != null)
                {
                    return;
                }

                ServiceBusSessionReceiverOptions options = new()
                {
                    PrefetchCount = _parent.PrefetchCount,
                };

                _receiver = await _parent.Client
                    .AcceptSessionAsync(_parent.ReplyQueueName, _sessionId, options, cancellationToken: token)
                    .ConfigureAwait(false);

                _receiveLoopCts = new CancellationTokenSource();
                _receiveLoop = Task.Run(() => ReceiveLoopAsync(_receiveLoopCts.Token));
            }
            finally
            {
                _receiverInitLock.Release();
            }
        }

        private async Task ReceiveLoopAsync(CancellationToken token)
        {
            // Batch receive: pull up to N messages per round-trip and complete
            // them in parallel. Batch size matches prefetch so a single
            // ReceiveMessagesAsync can drain everything the SDK has buffered.
            int batchSize = Math.Max(32, _parent.PrefetchCount);
            TimeSpan batchWait = TimeSpan.FromMilliseconds(100);

            while (!token.IsCancellationRequested)
            {
                IReadOnlyList<ServiceBusReceivedMessage>? batch;
                try
                {
                    batch = await _receiver!
                        .ReceiveMessagesAsync(maxMessages: batchSize, maxWaitTime: batchWait, cancellationToken: token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    break;
                }
                catch (ServiceBusException ex) when (
                    ex.Reason == ServiceBusFailureReason.SessionLockLost ||
                    ex.Reason == ServiceBusFailureReason.ServiceCommunicationProblem ||
                    ex.Reason == ServiceBusFailureReason.ServiceBusy)
                {
                    if (!await TryReacquireSessionAsync(token).ConfigureAwait(false))
                    {
                        break;
                    }

                    continue;
                }
                catch (Exception)
                {
                    try { await Task.Delay(TimeSpan.FromSeconds(1), token).ConfigureAwait(false); }
                    catch (OperationCanceledException) { break; }
                    continue;
                }

                if (batch == null || batch.Count == 0)
                {
                    continue;
                }

                // Dispatch every reply onto its waiting caller as fast as
                // possible so the caller's per-call latency isn't gated on the
                // completion round-trip.
                foreach (ServiceBusReceivedMessage msg in batch)
                {
                    string? correlationId = msg.CorrelationId;
                    if (string.IsNullOrEmpty(correlationId)
                        || !_pending.TryRemove(correlationId!, out TaskCompletionSource<Message>? tcs))
                    {
                        continue;
                    }

                    try
                    {
                        byte[] body = msg.Body.ToArray();
                        ArraySegment<byte> seg = new(body);
                        BufferManager bm = BufferManager.CreateBufferManager(0, int.MaxValue);
                        Message decoded = _encoder.ReadMessage(seg, bm, _encoder.ContentType);
                        tcs.TrySetResult(decoded);
                    }
                    catch (Exception ex)
                    {
                        tcs.TrySetException(ex);
                    }
                }

                // Complete all messages in the batch in parallel — Service Bus
                // permits parallel settlement on the same receiver.
                Task[] completes = new Task[batch.Count];
                for (int i = 0; i < batch.Count; i++)
                {
                    ServiceBusReceivedMessage m = batch[i];
                    completes[i] = SafeCompleteAsync(m, token);
                }

                try { await Task.WhenAll(completes).ConfigureAwait(false); }
                catch { /* per-message errors handled inside SafeCompleteAsync */ }
            }
        }

        private async Task SafeCompleteAsync(ServiceBusReceivedMessage msg, CancellationToken token)
        {
            try
            {
                await _receiver!.CompleteMessageAsync(msg, token).ConfigureAwait(false);
            }
            catch
            {
                // Lock will expire; reply was already dispatched to the caller.
            }
        }

        private async Task<bool> TryReacquireSessionAsync(CancellationToken token)
        {
            ServiceBusSessionReceiver? old = _receiver;
            try
            {
                ServiceBusSessionReceiverOptions options = new()
                {
                    PrefetchCount = _parent.PrefetchCount,
                };

                _receiver = await _parent.Client
                    .AcceptSessionAsync(_parent.ReplyQueueName, _sessionId, options, cancellationToken: token)
                    .ConfigureAwait(false);
            }
            catch
            {
                return false;
            }

            if (old != null)
            {
                try { await old.DisposeAsync().ConfigureAwait(false); } catch { /* swallow */ }
            }

            return true;
        }

        public Message Request(Message message) => Request(message, DefaultSendTimeout);

        public Message Request(Message message, TimeSpan timeout)
            => RequestAsync(message, timeout).ConfigureAwait(false).GetAwaiter().GetResult();

        public IAsyncResult BeginRequest(Message message, AsyncCallback callback, object state)
            => RequestAsync(message, DefaultSendTimeout).ToApm(callback, state);

        public IAsyncResult BeginRequest(Message message, TimeSpan timeout, AsyncCallback callback, object state)
            => RequestAsync(message, timeout).ToApm(callback, state);

        public Message EndRequest(IAsyncResult result) => result.ToApmEnd<Message>();

        private async Task<Message> RequestAsync(Message message, TimeSpan timeout)
        {
            if (_sender == null)
            {
                throw new InvalidOperationException("Channel is not open.");
            }

            // Per-request CorrelationId — this is what disambiguates replies
            // arriving on the channel's shared reply session. The server echoes
            // it verbatim onto the reply's CorrelationId.
            string correlationId = Guid.NewGuid().ToString("N");

            // MessageId is a separate concern (SDK-level identity / dedup) and is
            // not used for request/reply matching.
            string sbMessageId = Guid.NewGuid().ToString("N");

            AzureServiceBusReplyAddress replyAddress = new(
                ResolveNamespace(), _parent.ReplyQueueName, _sessionId);

            // CoreWCF's two-way dispatch path expects a WS-Addressing MessageId on
            // the incoming SOAP envelope.
            if (message.Headers.MessageId == null)
            {
                message.Headers.MessageId = new System.Xml.UniqueId(sbMessageId);
            }

            RemoteAddress.ApplyTo(message);

            byte[] payload;
            try
            {
                using MemoryStream ms = new();
                await _encoder.WriteMessageAsync(message, ms).ConfigureAwait(false);
                payload = ms.ToArray();
            }
            finally
            {
                message.Close();
            }

            using CancellationTokenSource cts = new(timeout);

            // Register the pending callback BEFORE sending so the receive loop
            // can never deliver a reply we have no record of.
            TaskCompletionSource<Message> tcs =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            if (!_pending.TryAdd(correlationId, tcs))
            {
                throw new InvalidOperationException($"Duplicate correlation id '{correlationId}'.");
            }

            try
            {
                // Make sure the session receiver is up before we send. Otherwise
                // the first reply could arrive on an unaccepted session; the
                // broker would retain it but we want the receive loop running
                // before any reply lands.
                await EnsureReceiverAsync(cts.Token).ConfigureAwait(false);

                ServiceBusMessage sbRequest = new(BinaryData.FromBytes(payload))
                {
                    ContentType = _encoder.ContentType,
                    MessageId = sbMessageId,
                    CorrelationId = correlationId,
                    ReplyTo = replyAddress.ToString(),
                };

                try
                {
                    await _sender.SendMessageAsync(sbRequest, cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cts.IsCancellationRequested)
                {
                    throw new TimeoutException($"Service Bus request send timed out after {timeout}.");
                }

                using CancellationTokenRegistration reg = cts.Token.Register(() =>
                    tcs.TrySetException(new TimeoutException(
                        $"Timed out after {timeout} waiting for reply to correlation id '{correlationId}' on session '{_sessionId}' of queue '{_parent.ReplyQueueName}'.")));

                return await tcs.Task.ConfigureAwait(false);
            }
            catch
            {
                _pending.TryRemove(correlationId, out _);
                throw;
            }
        }

        public override T GetProperty<T>()
            where T : class
        {
            if (typeof(T) == typeof(IRequestChannel))
            {
                return (T)(object)this;
            }

            T? encoderProperty = _encoder.GetProperty<T>();
            if (encoderProperty != null)
            {
                return encoderProperty;
            }

            return base.GetProperty<T>();
        }
    }
}
