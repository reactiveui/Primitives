// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Advanced;

/// <summary>No-op disposable used as the sentinel value for a released subscription slot.</summary>
public sealed class DisposedMarker : IDisposable
{
    /// <inheritdoc/>
    public void Dispose()
    {
    }
}
