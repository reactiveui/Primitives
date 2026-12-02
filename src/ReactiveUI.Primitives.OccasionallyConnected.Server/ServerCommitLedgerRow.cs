// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.Server;

/// <summary>Stores one retained terminal ledger row.</summary>
/// <param name="StreamKey">The containing stream key.</param>
/// <param name="Entry">The terminal ledger entry.</param>
/// <param name="LogicalBytes">The retained logical bytes.</param>
/// <param name="GroupSequence">The durable receive group sequence, or null for legacy unsequenced rows.</param>
internal sealed record ServerCommitLedgerRow(ServerStreamKey StreamKey, ServerLedgerEntry Entry, long LogicalBytes, long? GroupSequence);
