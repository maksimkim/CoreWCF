// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

namespace CoreWCF.ServiceModel.Channels
{
    /// <summary>
    /// Wire-level encoding used by the Azure Service Bus transport. Mirrors
    /// <c>CoreWCF.Channels.AzureServiceBusMessageEncoding</c> on the server.
    /// </summary>
    public enum AzureServiceBusMessageEncoding
    {
        /// <summary>Plain text XML SOAP encoding (default).</summary>
        Text = 0,

        /// <summary>WCF binary XML SOAP encoding.</summary>
        Binary = 1,
    }

    internal static class AzureServiceBusMessageEncodingHelper
    {
        public static bool IsDefined(AzureServiceBusMessageEncoding value)
            => value == AzureServiceBusMessageEncoding.Text
            || value == AzureServiceBusMessageEncoding.Binary;
    }
}
