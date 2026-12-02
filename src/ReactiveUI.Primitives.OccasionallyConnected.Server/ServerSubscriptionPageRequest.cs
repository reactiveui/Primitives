// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.Server;

/// <summary>Describes a bounded receive page request for one durable subscription.</summary>
/// <param name="Identity">The trusted subscription identity.</param>
/// <param name="Cursor">The optional persisted group cursor.</param>
/// <param name="MaximumGroups">The maximum complete operation groups to return.</param>
/// <param name="MaximumEvents">The maximum events to return.</param>
/// <param name="MaximumLogicalBytes">The maximum logical bytes to return.</param>
internal sealed record ServerSubscriptionPageRequest(
    ServerSubscriptionIdentity Identity,
    string? Cursor,
    int MaximumGroups,
    int MaximumEvents,
    long MaximumLogicalBytes)
{
    /// <summary>Gets the binding generation already observed by the active enumerator.</summary>
    internal long? ExpectedGeneration { get; init; }
}
