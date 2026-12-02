// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Disposables;

/// <summary>A no-op <see cref="IDisposable"/> whose shared instance stands in for the absence of a resource.</summary>
[System.Diagnostics.DebuggerDisplay("{DebuggerDisplay,nq}")]
public sealed class EmptyDisposable : IDisposable
{
    /// <summary>Initializes a new instance of the <see cref="EmptyDisposable"/> class.</summary>
    private EmptyDisposable()
    {
    }

    /// <summary>Gets the shared singleton instance.</summary>
    public static EmptyDisposable Instance { get; } = new();

    /// <summary>Gets the debugger display text.</summary>
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    [System.Diagnostics.DebuggerBrowsable(System.Diagnostics.DebuggerBrowsableState.Never)]
    private string DebuggerDisplay => ToString() ?? string.Empty;

    /// <inheritdoc/>
    public void Dispose()
    {
        // Disposing an empty resource has no effect.
    }
}
