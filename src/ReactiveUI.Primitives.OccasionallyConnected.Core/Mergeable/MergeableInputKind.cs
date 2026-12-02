// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.Mergeable;

/// <summary>Identifies the shape carried by a CRDT stream input.</summary>
public enum MergeableInputKind
{
    /// <summary>No input kind is specified.</summary>
    None = 0,

    /// <summary>The input carries a local mutation.</summary>
    Change = 1,

    /// <summary>The input carries a complete authoritative CRDT state.</summary>
    AuthoritativeState = 2,
}
