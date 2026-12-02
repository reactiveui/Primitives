// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Tests;

/// <summary>Records disposal calls.</summary>
internal sealed class RecordingDisposable : IDisposable
{
    /// <summary>Gets the number of disposal calls.</summary>
    internal int DisposeCount { get; private set; }

    /// <inheritdoc/>
    public void Dispose() => DisposeCount++;
}
