// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Disposables;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Extensions.Reactive.Operators;
#else
namespace ReactiveUI.Primitives.Extensions.Operators;
#endif

/// <summary>Schedules source values without forwarding errors or completion.</summary>
/// <typeparam name="T">The element type of the source observable.</typeparam>
[System.Diagnostics.DebuggerDisplay("ScheduledSourceObservable: Source = {_source}")]
public sealed class ScheduledSourceObservable<T> : IObservable<T>
{
    /// <summary>The upstream observable.</summary>
    private readonly IObservable<T> _source;

    /// <summary>The bundled scheduling configuration shared across every subscription.</summary>
    private readonly ScheduleConfig<T> _config;

    /// <summary>Initializes a new instance of the <see cref="ScheduledSourceObservable{T}"/> class.</summary>
    /// <param name="source">The upstream observable.</param>
    /// <param name="config">Bundled scheduling configuration (scheduler, optional delay, optional transform/action).</param>
    public ScheduledSourceObservable(IObservable<T> source, in ScheduleConfig<T> config)
    {
        ArgumentExceptionHelper.ThrowIfNull(source);
        ArgumentExceptionHelper.ThrowIfNull(config.Scheduler);
        _source = source;
        _config = config;
    }

    /// <summary>Creates an observable that schedules each source value after <paramref name="dueTime"/> on <paramref name="scheduler"/>.</summary>
    /// <param name="source">The upstream observable.</param>
    /// <param name="dueTime">The relative delay.</param>
    /// <param name="scheduler">The sequencer the work runs on.</param>
    /// <returns>A scheduled observable sequence.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ScheduledSourceObservable<T> CreateDelayed(
        IObservable<T> source,
        TimeSpan dueTime,
        ISequencer scheduler) =>
        new(source, ScheduleConfig<T>.Delayed(scheduler, dueTime));

    /// <summary>Creates an observable that schedules <paramref name="action"/> and each source value after <paramref name="dueTime"/> on <paramref name="scheduler"/>.</summary>
    /// <param name="source">The upstream observable.</param>
    /// <param name="dueTime">The relative delay.</param>
    /// <param name="scheduler">The sequencer the work runs on.</param>
    /// <param name="action">Side-effect invoked before emission.</param>
    /// <returns>A scheduled observable sequence.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ScheduledSourceObservable<T> CreateDelayed(
        IObservable<T> source,
        TimeSpan dueTime,
        ISequencer scheduler,
        Action<T> action) =>
        new(source, ScheduleConfig<T>.Delayed(scheduler, dueTime).WithAction(action));

    /// <summary>Creates an observable that transforms and emits each source value after <paramref name="dueTime"/> on <paramref name="scheduler"/>.</summary>
    /// <param name="source">The upstream observable.</param>
    /// <param name="dueTime">The relative delay.</param>
    /// <param name="scheduler">The sequencer the work runs on.</param>
    /// <param name="function">Transform applied before emission.</param>
    /// <returns>A scheduled observable sequence.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ScheduledSourceObservable<T> CreateDelayed(
        IObservable<T> source,
        TimeSpan dueTime,
        ISequencer scheduler,
        Func<T, T> function) =>
        new(source, ScheduleConfig<T>.Delayed(scheduler, dueTime).WithTransform(function));

    /// <summary>Creates an observable that schedules each source value at <paramref name="dueTime"/> on <paramref name="scheduler"/>.</summary>
    /// <param name="source">The upstream observable.</param>
    /// <param name="dueTime">The absolute due time.</param>
    /// <param name="scheduler">The sequencer the work runs on.</param>
    /// <returns>A scheduled observable sequence.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ScheduledSourceObservable<T> CreateAbsolute(
        IObservable<T> source,
        DateTimeOffset dueTime,
        ISequencer scheduler) =>
        new(source, ScheduleConfig<T>.Absolute(scheduler, dueTime));

    /// <summary>Creates an observable that schedules <paramref name="action"/> and each source value at <paramref name="dueTime"/> on <paramref name="scheduler"/>.</summary>
    /// <param name="source">The upstream observable.</param>
    /// <param name="dueTime">The absolute due time.</param>
    /// <param name="scheduler">The sequencer the work runs on.</param>
    /// <param name="action">Side-effect invoked before emission.</param>
    /// <returns>A scheduled observable sequence.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ScheduledSourceObservable<T> CreateAbsolute(
        IObservable<T> source,
        DateTimeOffset dueTime,
        ISequencer scheduler,
        Action<T> action) =>
        new(source, ScheduleConfig<T>.Absolute(scheduler, dueTime).WithAction(action));

    /// <summary>Creates an observable that transforms and emits each source value immediately on <paramref name="scheduler"/>.</summary>
    /// <param name="source">The upstream observable.</param>
    /// <param name="scheduler">The sequencer the work runs on.</param>
    /// <param name="function">Transform applied before emission.</param>
    /// <returns>A scheduled observable sequence.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ScheduledSourceObservable<T> CreateImmediate(
        IObservable<T> source,
        ISequencer scheduler,
        Func<T, T> function) =>
        new(source, ScheduleConfig<T>.Immediate(scheduler).WithTransform(function));

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<T> observer)
    {
        ArgumentExceptionHelper.ThrowIfNull(observer);

        ScheduledSourceWitness sink = new(observer, _config);
        sink.SetUpstream(_source.Subscribe(sink));
        return sink;
    }

    /// <summary>Carries one pending emission by value into the scheduled callback so the scheduler lambda captures nothing.</summary>
    /// <param name="Sink">The witness that owns the emission.</param>
    /// <param name="Item">The slot holding the scheduled work, removed once the work runs.</param>
    /// <param name="Value">The value to emit.</param>
    private readonly record struct PendingEmit(ScheduledSourceWitness Sink, SingleDisposable Item, T Value)
    {
        /// <summary>Hands the value back to its witness for delivery.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Run() => Sink.Emit(Item, Value);
    }

    /// <summary>
    /// Per-value sink that schedules each <see cref="OnNext"/> through the configured sequencer. It owns the upstream
    /// subscription and every emission still waiting to run, so disposing it cancels them all.
    /// </summary>
    /// <param name="downstream">The downstream observer.</param>
    /// <param name="config">The captured scheduling configuration.</param>
    internal sealed class ScheduledSourceWitness(IObserver<T> downstream, ScheduleConfig<T> config) : IObserver<T>, IDisposable
    {
        /// <summary>Serializes delivery, so emissions running on different threads never overlap downstream.</summary>
        private readonly Lock _gate = new();

        /// <summary>The scheduled emissions that have not run yet.</summary>
        private readonly MultipleDisposable _pending = new();

        /// <summary>The upstream subscription.</summary>
        private readonly SingleDisposable _upstream = new();

        /// <summary>Whether the sink has been disposed or has failed; set under <see cref="_gate"/>.</summary>
        private bool _stopped;

        /// <inheritdoc/>
        public void OnNext(T value)
        {
            // The slot exists before the work is scheduled, so an inline run can remove it; a handle assigned after
            // removal is disposed at once.
            SingleDisposable item = new();
            _pending.Add(item);
            item.Create(Schedule(new(this, item, value)));
        }

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            // Terminal notifications are not forwarded.
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
            // Terminal notifications are not forwarded.
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            lock (_gate)
            {
                _stopped = true;
            }

            _upstream.Dispose();
            _pending.Dispose();
        }

        /// <summary>Stores the upstream subscription, disposing it straight away if the sink already stopped.</summary>
        /// <param name="upstream">The upstream subscription.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SetUpstream(IDisposable upstream) => _upstream.Create(upstream);

        /// <summary>Delivers one scheduled value, unless the sink stopped while the value waited.</summary>
        /// <param name="item">The slot of the work that is running.</param>
        /// <param name="value">The value to deliver.</param>
        internal void Emit(SingleDisposable item, T value)
        {
            _ = _pending.Remove(item);
            lock (_gate)
            {
                if (_stopped)
                {
                    return;
                }

                T emitted;
                try
                {
                    config.Action?.Invoke(value);
                    emitted = config.Transform is null ? value : config.Transform(value);
                }
                catch (Exception error)
                {
                    _stopped = true;
                    downstream.OnError(error);
                    emitted = default!;
                }

                if (!_stopped)
                {
                    downstream.OnNext(emitted);
                    return;
                }
            }

            _upstream.Dispose();
            _pending.Dispose();
        }

        /// <summary>Runs one scheduled emission.</summary>
        /// <param name="state">The emission to run.</param>
        /// <returns>An empty disposable, as the work has nothing left to cancel.</returns>
        private static EmptyDisposable Run(PendingEmit state)
        {
            state.Run();
            return EmptyDisposable.Instance;
        }

        /// <summary>Schedules one emission with the configured timing.</summary>
        /// <param name="state">The emission to run.</param>
        /// <returns>The handle that cancels the emission.</returns>
        private IDisposable Schedule(PendingEmit state)
        {
            var scheduler = config.Scheduler;
            if (!config.HasDelay)
            {
                return scheduler.Schedule(state, static (_, s) => Run(s));
            }

            return config.UseAbsolute
                ? scheduler.Schedule(state, config.AbsoluteDueTime, static (_, s) => Run(s))
                : scheduler.Schedule(state, config.DueTime, static (_, s) => Run(s));
        }
    }
}
