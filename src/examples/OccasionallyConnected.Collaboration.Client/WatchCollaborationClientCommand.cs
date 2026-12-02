// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.Collaboration.Client;

/// <summary>Represents a command that watches activity view changes.</summary>
internal sealed class WatchCollaborationClientCommand : CollaborationClientCommand
{
    /// <inheritdoc/>
    public override CollaborationClientOptions SessionOptions => Options;
}
