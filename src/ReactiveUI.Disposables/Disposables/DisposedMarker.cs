// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Disposables;

/// <summary>The value a disposable slot holds once it has been disposed.</summary>
internal sealed class DisposedMarker : IDisposable
{
    /// <summary>Initializes a new instance of the <see cref="DisposedMarker"/> class.</summary>
    private DisposedMarker()
    {
    }

    /// <summary>Gets the shared marker; slots compare against it by reference.</summary>
    internal static IDisposable Instance { get; } = new DisposedMarker();

    /// <inheritdoc/>
    public void Dispose()
    {
        // Disposing the terminal marker has no effect.
    }
}
