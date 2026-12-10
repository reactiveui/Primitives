// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Concurrency;

/// <summary>Disposes a resource as work on a sequencer, such as a UI or event-loop sequencer, when it is disposed.</summary>
[System.Diagnostics.DebuggerDisplay("SequencedDisposable: IsDisposed = {IsDisposed}")]
public sealed class SequencedDisposable : IsDisposed
{
    /// <summary>The resource disposed on the sequencer.</summary>
    private readonly IDisposable _resource;

    /// <summary>Disposed latch; 0 when alive, 1 once disposed.</summary>
    private int _isDisposed;

    /// <summary>Initializes a new instance of the <see cref="SequencedDisposable"/> class.</summary>
    /// <param name="sequencer">The sequencer that runs the disposal.</param>
    /// <param name="resource">The resource to dispose.</param>
    /// <exception cref="ArgumentNullException"><paramref name="sequencer"/> or <paramref name="resource"/> is <see langword="null"/>.</exception>
    public SequencedDisposable(ISequencer sequencer, IDisposable resource)
    {
        Sequencer = sequencer ?? throw new ArgumentNullException(nameof(sequencer));
        _resource = resource ?? throw new ArgumentNullException(nameof(resource));
    }

    /// <summary>Gets the sequencer that runs the disposal.</summary>
    public ISequencer Sequencer { get; }

    /// <summary>Gets a value indicating whether this instance is disposed.</summary>
    public bool IsDisposed => Volatile.Read(ref _isDisposed) != 0;

    /// <summary>Schedules the resource's disposal on the sequencer on the first call; repeated calls do nothing.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
        {
            return;
        }

        // A separate work item: sequencers skip work that reports itself disposed, and this instance now does.
        Sequencer.Schedule(new DisposeWork(_resource));
    }

    /// <summary>Disposes the resource when the sequencer runs it.</summary>
    /// <param name="Resource">The resource to dispose.</param>
    private sealed record DisposeWork(IDisposable Resource) : IWorkItem
    {
        /// <inheritdoc/>
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        public void Execute() => Resource.Dispose();
    }
}
