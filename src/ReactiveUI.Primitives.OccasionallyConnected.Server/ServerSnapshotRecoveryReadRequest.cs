// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.Server;

/// <summary>Requests the internal retained server view for one snapshot recovery attempt.</summary>
internal sealed record ServerSnapshotRecoveryReadRequest
{
    /// <summary>Gets the authenticated stream key.</summary>
    internal required ServerStreamKey StreamKey { get; init; }

    /// <summary>Gets the trusted subscription identity.</summary>
    internal required ServerSubscriptionIdentity Subscription { get; init; }

    /// <summary>Gets the client supplied snapshot recovery request.</summary>
    internal required RemoteSnapshotRecoveryRequest RecoveryRequest { get; init; }

    /// <summary>Gets the configured validation limits.</summary>
    internal required SnapshotRecoveryLimits Limits { get; init; }
}
