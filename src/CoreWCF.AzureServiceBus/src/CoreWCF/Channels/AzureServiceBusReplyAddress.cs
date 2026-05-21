// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;

namespace CoreWCF.Channels
{
    /// <summary>
    /// Encodes the destination of an Azure Service Bus reply: the target namespace,
    /// the session-enabled response queue, and the session id the receiver will use
    /// to await the response.
    /// </summary>
    /// <remarks>
    /// Canonical wire format used in the SOAP/SDK <c>ReplyTo</c> header:
    /// <c>sb://{namespace}/{queueName}?sessionId={sessionId}</c>.
    /// The client picks a fresh <see cref="SessionId"/> per call and opens a
    /// <c>ServiceBusSessionReceiver</c> on <see cref="QueueName"/> using that id.
    /// </remarks>
    public sealed class AzureServiceBusReplyAddress
    {
        private const string SessionIdQueryKey = "sessionId";

        public AzureServiceBusReplyAddress(string namespaceName, string queueName, string sessionId)
        {
            if (string.IsNullOrWhiteSpace(namespaceName))
            {
                throw new ArgumentException("Namespace must be non-empty.", nameof(namespaceName));
            }

            if (string.IsNullOrWhiteSpace(queueName))
            {
                throw new ArgumentException("Queue name must be non-empty.", nameof(queueName));
            }

            if (string.IsNullOrWhiteSpace(sessionId))
            {
                throw new ArgumentException("Session id must be non-empty.", nameof(sessionId));
            }

            Namespace = namespaceName.Trim();
            QueueName = queueName.Trim();
            SessionId = sessionId.Trim();
        }

        /// <summary>The fully-qualified Service Bus namespace (e.g. <c>my-ns.servicebus.windows.net</c>).</summary>
        public string Namespace { get; }

        /// <summary>The name of the session-enabled response queue.</summary>
        public string QueueName { get; }

        /// <summary>The session id the requester is listening on for the response.</summary>
        public string SessionId { get; }

        /// <summary>Returns the canonical <c>sb://{namespace}/{queue}?sessionId={sid}</c> form.</summary>
        public override string ToString()
            => $"sb://{Namespace}/{Uri.EscapeDataString(QueueName)}?{SessionIdQueryKey}={Uri.EscapeDataString(SessionId)}";

        /// <summary>
        /// Parses a reply-to string in the canonical
        /// <c>sb://{namespace}/{queue}?sessionId={sid}</c> form. Returns
        /// <c>false</c> for any malformed input rather than throwing.
        /// </summary>
        public static bool TryParse(string value, out AzureServiceBusReplyAddress address)
        {
            address = null;

            if (string.IsNullOrWhiteSpace(value))
            {
                return false;
            }

            if (!Uri.TryCreate(value, UriKind.Absolute, out Uri uri))
            {
                return false;
            }

            if (!string.Equals(uri.Scheme, AzureServiceBusTransportBindingElement.AzureServiceBusScheme, StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }

            if (string.IsNullOrEmpty(uri.Host))
            {
                return false;
            }

            string queueName = uri.AbsolutePath.TrimStart('/');
            if (string.IsNullOrEmpty(queueName))
            {
                return false;
            }

            // Unescape the queue path so callers see the natural name.
            queueName = Uri.UnescapeDataString(queueName);

            string sessionId = ExtractSessionId(uri.Query);
            if (string.IsNullOrEmpty(sessionId))
            {
                return false;
            }

            try
            {
                address = new AzureServiceBusReplyAddress(uri.Host, queueName, sessionId);
                return true;
            }
            catch (ArgumentException)
            {
                return false;
            }
        }

        private static string ExtractSessionId(string query)
        {
            if (string.IsNullOrEmpty(query))
            {
                return null;
            }

            string q = query.StartsWith("?", StringComparison.Ordinal) ? query.Substring(1) : query;
            foreach (string part in q.Split('&'))
            {
                int eq = part.IndexOf('=');
                if (eq <= 0)
                {
                    continue;
                }

                string key = part.Substring(0, eq);
                if (string.Equals(key, SessionIdQueryKey, StringComparison.OrdinalIgnoreCase))
                {
                    return Uri.UnescapeDataString(part.Substring(eq + 1));
                }
            }

            return null;
        }
    }
}
