// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

namespace CoreWCF.Channels
{
    /// <summary>
    /// Determines how the Azure Service Bus transport handles messages whose
    /// dispatch into the CoreWCF pipeline produces a fault.
    /// </summary>
    public enum AzureServiceBusErrorHandlingStrategy
    {
        /// <summary>
        /// Complete the message regardless of outcome (the message is acknowledged
        /// and removed from the queue even when the service operation throws).
        /// Equivalent to "swallow exceptions". Useful for fire-and-forget scenarios
        /// where the application takes full responsibility for error handling.
        /// </summary>
        Ignore = 0,

        /// <summary>
        /// Abandon the message so it becomes available for redelivery according
        /// to the queue/subscription's MaxDeliveryCount. After MaxDeliveryCount
        /// attempts the broker moves it to the dead-letter queue automatically.
        /// </summary>
        Abandon = 1,

        /// <summary>
        /// Explicitly dead-letter the message on the first failure with reason
        /// "CoreWCF.DispatchFailure" (default).
        /// </summary>
        DeadLetter = 2,
    }

    internal static class AzureServiceBusErrorHandlingStrategyHelper
    {
        public static bool IsDefined(AzureServiceBusErrorHandlingStrategy value)
        {
            return value == AzureServiceBusErrorHandlingStrategy.Ignore
                || value == AzureServiceBusErrorHandlingStrategy.Abandon
                || value == AzureServiceBusErrorHandlingStrategy.DeadLetter;
        }
    }
}
