// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.Server;

/// <summary>Creates canonical server versions for accepted conflict decisions.</summary>
public interface IServerConflictVersionFactory
{
    /// <summary>Creates the next canonical server version.</summary>
    /// <param name="context">The conflict context.</param>
    /// <param name="operation">The accepted operation.</param>
    /// <returns>The next server version.</returns>
    string CreateNextVersion(ConflictContext context, SyncOperation operation);
}
