// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.Server;

/// <summary>Identifies a write using the server clock and authenticated client identity.</summary>
/// <param name="CommittedAtUtc">The server-owned logical commit timestamp.</param>
/// <param name="ClientId">The authenticated client identifier.</param>
/// <param name="OperationId">The operation identifier.</param>
internal readonly record struct ServerWriteStamp(DateTimeOffset CommittedAtUtc, string ClientId, OperationId OperationId);
