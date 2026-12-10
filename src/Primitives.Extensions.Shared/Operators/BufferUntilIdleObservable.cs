// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Disposables;

#if REACTIVE_SHIM
using ReactiveUI.Primitives.Reactive.Internal;

namespace ReactiveUI.Primitives.Extensions.Reactive.Operators;
#else
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Extensions.Operators;
#endif

/// <summary>Buffers elements until the source has been idle for the specified duration.</summary>
/// <typeparam name="T">The type of elements in the source sequence.</typeparam>
/// <remarks>A batch may hold at most 65,536 elements by default; one more ends the sequence with an error.</remarks>
[System.Diagnostics.DebuggerDisplay("BufferUntilIdleObservable<{typeof(T).Name,nq}>: IdleTime = {_idleTime}, MaxCount = {_maxCount}")]
public sealed class BufferUntilIdleObservable<T> : IObservable<IList<T>>
{
    /// <summary>The source observable.</summary>
    private readonly IObservable<T> _source;

    /// <summary>The duration of inactivity required to flush the buffer.</summary>
    private readonly TimeSpan _idleTime;

    /// <summary>The scheduler to run the idle timer on.</summary>
    private readonly ISequencer _scheduler;

    /// <summary>The most elements one batch may hold.</summary>
    private readonly int _maxCount;

    /// <summary>Initializes a new instance of the <see cref="BufferUntilIdleObservable{T}"/> class using <see cref="Sequencer.Default"/>.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="idleTime">The duration of inactivity required to flush the buffer.</param>
    public BufferUntilIdleObservable(IObservable<T> source, TimeSpan idleTime)
        : this(source, idleTime, Sequencer.Default)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="BufferUntilIdleObservable{T}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="idleTime">The duration of inactivity required to flush the buffer.</param>
    /// <param name="scheduler">The scheduler to run the idle timer on.</param>
    public BufferUntilIdleObservable(IObservable<T> source, TimeSpan idleTime, ISequencer scheduler)
        : this(source, idleTime, scheduler, PendingLimits.DefaultMaxPending)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="BufferUntilIdleObservable{T}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="idleTime">The duration of inactivity required to flush the buffer.</param>
    /// <param name="scheduler">The scheduler to run the idle timer on.</param>
    /// <param name="maxCount">
    /// The most elements one batch may hold, or <see langword="null"/> for no limit. One more element ends the
    /// sequence with an <see cref="InvalidOperationException"/>.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxCount"/> is zero or negative.</exception>
    public BufferUntilIdleObservable(IObservable<T> source, TimeSpan idleTime, ISequencer scheduler, int? maxCount)
    {
        _source = source;
        _idleTime = idleTime;
        _scheduler = scheduler;
        _maxCount = PendingLimits.Resolve(maxCount, nameof(maxCount));
    }

    /// <summary>Creates a buffer-until-idle sequence, defaulting a <see langword="null"/> <paramref name="scheduler"/> to <see cref="Sequencer.Default"/>.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="idleTime">The duration of inactivity required to flush the buffer.</param>
    /// <param name="scheduler">The optional scheduler to run the idle timer on.</param>
    /// <returns>A sequence of buffered lists.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static BufferUntilIdleObservable<T> Create(
        IObservable<T> source,
        TimeSpan idleTime,
        ISequencer? scheduler) =>
        new(source, idleTime, scheduler ?? Sequencer.Default);

    /// <summary>Creates a buffer-until-idle sequence, defaulting a <see langword="null"/> <paramref name="scheduler"/> to <see cref="Sequencer.Default"/>.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="idleTime">The duration of inactivity required to flush the buffer.</param>
    /// <param name="scheduler">The optional scheduler to run the idle timer on.</param>
    /// <param name="maxCount">The most elements one batch may hold, or <see langword="null"/> for no limit.</param>
    /// <returns>A sequence of buffered lists.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxCount"/> is zero or negative.</exception>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static BufferUntilIdleObservable<T> Create(
        IObservable<T> source,
        TimeSpan idleTime,
        ISequencer? scheduler,
        int? maxCount) =>
        new(source, idleTime, scheduler ?? Sequencer.Default, maxCount);

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<IList<T>> observer)
    {
        InvalidOperationExceptionHelper.ThrowIfNull(_source);
        InvalidOperationExceptionHelper.ThrowIfNull(_scheduler);
        ArgumentExceptionHelper.ThrowIfNull(observer);

        BufferUntilIdleSink sink = new(observer, _idleTime, _scheduler, _maxCount);
        sink.SetSubscription(_source.Subscribe(sink));
        return sink;
    }

    /// <summary>Sink that accumulates elements and emits the buffer once the idle timer elapses.</summary>
    /// <param name="downstream">The downstream observer.</param>
    /// <param name="idleTime">The idle time period.</param>
    /// <param name="scheduler">The sequencer that times the idle period.</param>
    /// <param name="maxCount">The most elements one batch may hold.</param>
    /// <remarks>Buffers and terminals are queued in order under the gate and delivered after it is released.</remarks>
    private sealed class BufferUntilIdleSink(
        IObserver<IList<T>> downstream,
        TimeSpan idleTime,
        ISequencer scheduler,
        int maxCount) : IObserver<T>, IDisposable
    {
        /// <summary>Guards the buffer, the terminal state and the order notifications are queued in; never held while the observer runs.</summary>
        private readonly Lock _gate = new();

        /// <summary>The timer slot, terminal state and serialized delivery shared with the operator's handlers.</summary>
        private readonly TimerSinkState<IList<T>> _state = new(downstream);

        /// <summary>The upstream subscription handle.</summary>
        [System.Diagnostics.CodeAnalysis.SuppressMessage(
            "Usage",
            "CA2213:Disposable fields should be disposed",
            Justification = "Disposed atomically via SinkSubscription.Dispose.")]
        private IDisposable? _subscription;

        /// <summary>The current buffer of elements.</summary>
        private List<T> _buffer = [];

        /// <summary>Assigns the upstream subscription.</summary>
        /// <param name="subscription">The upstream subscription.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void SetSubscription(IDisposable subscription) => SinkSubscription.Set(ref _subscription, subscription);

        /// <inheritdoc/>
        public void OnNext(T value)
        {
            bool overflowed;
            lock (_gate)
            {
                if (_state.Done)
                {
                    return;
                }

                overflowed = _buffer.Count >= maxCount;
                if (overflowed)
                {
                    // The source has not gone quiet within the limit, so the batch would otherwise grow without bound.
                    _buffer = [];
                    _ = _state.QueueErrorLocked(PendingLimits.BatchOverflow(maxCount));
                }
                else
                {
                    _buffer.Add(value);
                }
            }

            if (!overflowed)
            {
                ScheduleFlush();
                return;
            }

            _state.Flush();
            SinkSubscription.Dispose(ref _subscription);
        }

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            lock (_gate)
            {
                QueueBufferLocked();
                _ = _state.QueueErrorLocked(error);
            }

            _state.Flush();
            SinkSubscription.Dispose(ref _subscription);
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
            lock (_gate)
            {
                QueueBufferLocked();
                _ = _state.QueueCompletedLocked();
            }

            _state.Flush();
            SinkSubscription.Dispose(ref _subscription);
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            lock (_gate)
            {
                _state.HandleDisposeLocked();
                _buffer = [];
            }

            SinkSubscription.Dispose(ref _subscription);
        }

        /// <summary>Replaces any pending flush with one scheduled a further idle period ahead.</summary>
        private void ScheduleFlush() =>
            _state.Timer.Disposable = scheduler.Schedule(this, idleTime, static (_, self) => self.EmitBuffer());

        /// <summary>Queues the current buffer and delivers it to the downstream observer.</summary>
        /// <returns>An empty disposable.</returns>
        private EmptyDisposable EmitBuffer()
        {
            lock (_gate)
            {
                QueueBufferLocked();
            }

            _state.Flush();
            return EmptyDisposable.Instance;
        }

        /// <summary>Queues the current buffer when it holds elements and starts a new one, while the caller holds the gate.</summary>
        private void QueueBufferLocked()
        {
            if (_buffer.Count == 0)
            {
                return;
            }

            _ = _state.QueueLocked(_buffer);
            _buffer = [];
        }
    }
}
