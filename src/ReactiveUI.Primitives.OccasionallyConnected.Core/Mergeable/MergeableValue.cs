// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.Mergeable;

/// <summary>Represents the canonical value derived from a CRDT state.</summary>
[System.Diagnostics.DebuggerDisplay("{Kind,nq} Counter = {Counter}")]
public sealed record MergeableValue
{
    /// <summary>Gets the CRDT kind that produced the value.</summary>
    public required MergeableKind Kind { get; init; }

    /// <summary>Gets the derived counter value.</summary>
    public long Counter { get; init; }

    /// <summary>Gets owned bytes for LWW registers.</summary>
    public ReadOnlyMemory<byte> Bytes
    {
        get => field.ToArray();
        init => field = MergeableCopy.RegisterBytes(value);
    } = Array.Empty<byte>();

    /// <summary>Gets derived OR-set element values.</summary>
    public IReadOnlyList<ReadOnlyMemory<byte>> Elements
    {
        get;
        init => field = MergeableCopy.MemoryList(value);
    } = Array.Empty<ReadOnlyMemory<byte>>();
}
