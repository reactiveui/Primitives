// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.OccasionallyConnected;

namespace ReactiveUI.Primitives.OccasionallyConnected.Storage.Sqlite;

/// <summary>One pending operation row used by snapshot recovery bookkeeping.</summary>
/// <param name="OperationId">The operation identifier.</param>
internal readonly record struct SqliteSnapshotRecoveryPendingOperation(OperationId OperationId);
