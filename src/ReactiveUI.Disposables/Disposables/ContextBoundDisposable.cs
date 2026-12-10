// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Disposables;

/// <summary>Disposes a resource on a <see cref="SynchronizationContext"/>, such as a UI thread, when it is disposed.</summary>
[System.Diagnostics.DebuggerDisplay("ContextBoundDisposable: IsDisposed = {IsDisposed}")]
public sealed class ContextBoundDisposable : IsDisposed
{
    /// <summary>The resource disposed on the context.</summary>
    private readonly IDisposable _resource;

    /// <summary>Disposed latch; 0 when alive, 1 once disposed.</summary>
    private int _isDisposed;

    /// <summary>Initializes a new instance of the <see cref="ContextBoundDisposable"/> class.</summary>
    /// <param name="context">The context whose thread disposes the resource.</param>
    /// <param name="resource">The resource to dispose.</param>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> or <paramref name="resource"/> is <see langword="null"/>.</exception>
    public ContextBoundDisposable(SynchronizationContext context, IDisposable resource)
    {
        Context = context ?? throw new ArgumentNullException(nameof(context));
        _resource = resource ?? throw new ArgumentNullException(nameof(resource));
    }

    /// <summary>Gets the context whose thread disposes the resource.</summary>
    public SynchronizationContext Context { get; }

    /// <summary>Gets a value indicating whether this instance is disposed.</summary>
    public bool IsDisposed => Volatile.Read(ref _isDisposed) != 0;

    /// <summary>Posts the resource's disposal to the context on the first call; repeated calls do nothing.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
        {
            return;
        }

        Context.Post(static state => ((IDisposable)state!).Dispose(), _resource);
    }
}
