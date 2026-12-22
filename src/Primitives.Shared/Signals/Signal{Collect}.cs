// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Extensions;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Signals;
#else
namespace ReactiveUI.Primitives.Signals;
#endif

/// <summary>Time-windowed buffering support for the signal factory surface.</summary>
public static partial class Signal
{
    /// <summary>Coordinates time-windowed buffering for a single subscription.</summary>
    /// <typeparam name="TSource">The source value type.</typeparam>
    /// <param name="observer">The downstream observer.</param>
    /// <param name="timeSpan">The buffer window duration.</param>
    /// <param name="sequencer">The sequencer used to schedule flushes.</param>
    /// <remarks>
    /// Batches and the terminal notification are queued under the gate and delivered after it is released, so they reach the
    /// observer one at a time and in the order they were taken, even when the source ends while a window is closing.
    /// </remarks>
    internal sealed class CollectCoordinator<TSource>(IObserver<IList<TSource>> observer, TimeSpan timeSpan, ISequencer sequencer) : IDisposable
    {
        /// <summary>The downstream observer.</summary>
        private readonly IObserver<IList<TSource>> _observer = observer;

        /// <summary>The duration of the buffer window.</summary>
        private readonly TimeSpan _timeSpan = timeSpan;

        /// <summary>The sequencer used to schedule flushes.</summary>
        private readonly ISequencer _sequencer = sequencer;

        /// <summary>Serializes access to buffered values and terminal state, and fixes the order of deliveries.</summary>
        private readonly Lock _gate = new();

        /// <summary>The subscription to the source.</summary>
        private readonly SwapDisposable _subscription = new();

        /// <summary>The scheduled flush of the open window.</summary>
        private readonly SwapDisposable _timer = new();

        /// <summary>The values collected for the current window.</summary>
        private readonly List<TSource> _values = [];

        /// <summary>Delivers batches and the terminal notification to the observer in order.</summary>
        private SerializedDelivery<IList<TSource>> _delivery = new();

        /// <summary>Whether a flush is scheduled for the current window.</summary>
        private bool _flushScheduled;

        /// <summary>Whether the source has terminated or the subscription was disposed.</summary>
        private bool _stopped;

        /// <inheritdoc/>
        public void Dispose()
        {
            lock (_gate)
            {
                _stopped = true;
                _values.Clear();
            }

            _timer.Dispose();
            _subscription.Dispose();
        }

        /// <summary>Subscribes to the source and returns the coordinator as the subscription.</summary>
        /// <param name="source">The source signal.</param>
        /// <returns>The subscription that tears down source and scheduled flush work.</returns>
        internal CollectCoordinator<TSource> Subscribe(IObservable<TSource> source)
        {
            _subscription.Disposable = source.Subscribe(new EmptyWitness<TSource>(OnNext, OnError, OnCompleted));
            return this;
        }

        /// <summary>Records a value and schedules a flush for the current window when needed.</summary>
        /// <param name="value">The source value.</param>
        private void OnNext(TSource value)
        {
            if (!TryRecord(value))
            {
                return;
            }

            _timer.Disposable = _sequencer.Schedule(_timeSpan, Flush);
        }

        /// <summary>Drops the open window and forwards a terminal error.</summary>
        /// <param name="error">The source error.</param>
        private void OnError(Exception error)
        {
            lock (_gate)
            {
                if (_stopped)
                {
                    return;
                }

                _stopped = true;
                _values.Clear();
                _ = _delivery.PostError(error);
            }

            _timer.Dispose();
            Deliver();
        }

        /// <summary>Flushes remaining values and forwards completion.</summary>
        private void OnCompleted()
        {
            lock (_gate)
            {
                if (_stopped)
                {
                    return;
                }

                _stopped = true;
                QueueBatchLocked();
                _ = _delivery.PostCompleted();
            }

            _timer.Dispose();
            Deliver();
        }

        /// <summary>Emits the current window when it holds buffered values.</summary>
        private void Flush()
        {
            lock (_gate)
            {
                _flushScheduled = false;
                QueueBatchLocked();
            }

            Deliver();
        }

        /// <summary>Stores a value and reports whether this value opened a new scheduled window.</summary>
        /// <param name="value">The source value.</param>
        /// <returns><see langword="true"/> when a flush should be scheduled.</returns>
        private bool TryRecord(TSource value)
        {
            lock (_gate)
            {
                if (_stopped)
                {
                    return false;
                }

                _values.Add(value);
                if (_flushScheduled)
                {
                    return false;
                }

                _flushScheduled = true;
                return true;
            }
        }

        /// <summary>Queues the buffered values as one batch and clears them. The caller holds the gate.</summary>
        private void QueueBatchLocked()
        {
            if (_values.Count == 0)
            {
                return;
            }

            _ = _delivery.Post(_values.ToArray());
            _values.Clear();
        }

        /// <summary>Delivers the queued notifications. The caller must not hold the gate.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void Deliver() => _delivery.Flush(new PendingDrain(this));

        /// <summary>Drains the queued notifications of a coordinator to its observer.</summary>
        /// <param name="Owner">The coordinator.</param>
        private readonly record struct PendingDrain(CollectCoordinator<TSource> Owner) : IDrainTarget
        {
            /// <inheritdoc/>
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public void Drain() => _ = Owner._delivery.DrainTo(Owner._observer);
        }
    }
}
