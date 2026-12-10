// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Advanced;
#else
namespace ReactiveUI.Primitives.Advanced;
#endif

/// <summary>Observer that collects source values into batches.</summary>
/// <typeparam name="T">The source value type.</typeparam>
[System.Diagnostics.DebuggerDisplay("CollectWitness: Stopped = {_stopped}, Buffered = {Values.Count}")]
public sealed class CollectWitness<T> : IObserver<T>, IDisposable
{
    /// <summary>Serializes access to buffered values and terminal state.</summary>
    private readonly Lock _gate = new();

    /// <summary>Whether a flush is scheduled for the current window.</summary>
    private bool _flushScheduled;

    /// <summary>Whether the source has terminated.</summary>
    private bool _stopped;

    /// <summary>Initializes a new instance of the <see cref="CollectWitness{T}"/> class.</summary>
    /// <param name="observer">The downstream observer.</param>
    /// <exception cref="ArgumentNullException"><paramref name="observer"/> is <see langword="null"/>.</exception>
    public CollectWitness(IObserver<IList<T>> observer) =>
        Observer = observer ?? throw new ArgumentNullException(nameof(observer));

    /// <summary>Initializes a new instance of the <see cref="CollectWitness{T}"/> class.</summary>
    /// <param name="observer">The downstream observer.</param>
    /// <param name="timeSpan">The buffer window duration.</param>
    /// <param name="sequencer">The sequencer that schedules flushes.</param>
    /// <exception cref="ArgumentNullException"><paramref name="observer"/> or <paramref name="sequencer"/> is <see langword="null"/>.</exception>
    public CollectWitness(IObserver<IList<T>> observer, TimeSpan timeSpan, ISequencer sequencer)
    {
        Observer = observer ?? throw new ArgumentNullException(nameof(observer));
        TimeSpan = timeSpan;
        Sequencer = sequencer ?? throw new ArgumentNullException(nameof(sequencer));
    }

    /// <summary>Gets the downstream observer.</summary>
    private IObserver<IList<T>> Observer { get; }

    /// <summary>Gets the buffer window duration.</summary>
    private TimeSpan TimeSpan { get; }

    /// <summary>Gets the sequencer that schedules flushes.</summary>
    private ISequencer? Sequencer { get; }

    /// <summary>Gets the source subscription and scheduled flushes.</summary>
    private MultipleDisposable Disposables { get; } = [];

    /// <summary>Gets the values collected for the current window.</summary>
    private List<T> Values { get; } = [];

    /// <inheritdoc/>
    public void Dispose()
    {
        _ = TryMarkStopped();
        Disposables.Dispose();
    }

    /// <inheritdoc/>
    public void OnCompleted()
    {
        if (!TryCompleteAndTakeFinalBatch(out var batch))
        {
            return;
        }

        if (batch is { Length: > 0 })
        {
            Observer.OnNext(batch);
        }

        try
        {
            Observer.OnCompleted();
        }
        finally
        {
            Dispose();
        }
    }

    /// <inheritdoc/>
    public void OnError(Exception error)
    {
        if (!TryMarkStopped())
        {
            return;
        }

        try
        {
            Observer.OnError(error);
        }
        finally
        {
            Dispose();
        }
    }

    /// <inheritdoc/>
    public void OnNext(T value)
    {
        if (Sequencer is null)
        {
            if (IsStopped())
            {
                return;
            }

            Observer.OnNext([value]);
            return;
        }

        if (!TryRecord(value))
        {
            return;
        }

        Disposables.Add(Sequencer.Schedule(TimeSpan, Flush));
    }

    /// <summary>Assigns the upstream subscription.</summary>
    /// <param name="subscription">The upstream subscription.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void SetSubscription(IDisposable subscription) => Disposables.Add(subscription);

    /// <summary>Flushes the current window unless the observer stopped while the flush was already running.</summary>
    private void Flush()
    {
        var batch = TakeScheduledBatch();
        if (batch is null)
        {
            return;
        }

        Observer.OnNext(batch);
    }

    /// <summary>Gets a value indicating whether this observer has stopped.</summary>
    /// <returns><see langword="true"/> when the observer has stopped.</returns>
    private bool IsStopped()
    {
        lock (_gate)
        {
            return _stopped;
        }
    }

    /// <summary>Stores a value and reports whether this value opened a new scheduled window.</summary>
    /// <param name="value">The source value.</param>
    /// <returns><see langword="true"/> when a flush should be scheduled.</returns>
    private bool TryRecord(T value)
    {
        lock (_gate)
        {
            if (_stopped)
            {
                return false;
            }

            Values.Add(value);
            if (_flushScheduled)
            {
                return false;
            }

            _flushScheduled = true;
            return true;
        }
    }

    /// <summary>Transitions the observer to the stopped state.</summary>
    /// <returns><see langword="true"/> when this call stopped the observer.</returns>
    private bool TryMarkStopped()
    {
        lock (_gate)
        {
            if (_stopped)
            {
                return false;
            }

            _stopped = true;
            return true;
        }
    }

    /// <summary>Returns and clears values from a scheduled flush.</summary>
    /// <returns>The values to emit, or <see langword="null"/> when the observer has stopped.</returns>
    /// <remarks>
    /// A flush is scheduled only by the value that opens a window, and only this method or completion empties the
    /// window, so a running flush always finds values unless the observer stopped. It can stop while the flush runs:
    /// the timer may fire before the terminal call disposes it.
    /// </remarks>
    private T[]? TakeScheduledBatch()
    {
        lock (_gate)
        {
            _flushScheduled = false;
            return _stopped ? null : TakeValues();
        }
    }

    /// <summary>Stops the observer and returns the final buffered values.</summary>
    /// <param name="batch">The final buffered values, or <see langword="null"/> when no values remain.</param>
    /// <returns><see langword="true"/> when this call stopped the observer.</returns>
    private bool TryCompleteAndTakeFinalBatch(out T[]? batch)
    {
        lock (_gate)
        {
            if (_stopped)
            {
                batch = null;
                return false;
            }

            _stopped = true;
            batch = Values.Count == 0 ? null : TakeValues();
            return true;
        }
    }

    /// <summary>Copies and clears the buffered values.</summary>
    /// <returns>The copied buffered values.</returns>
    private T[] TakeValues()
    {
        var batch = Values.ToArray();
        Values.Clear();
        return batch;
    }
}
