// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.ComponentModel;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using ReactiveUI.Primitives.Extensions.Operators;
#if REACTIVE_SHIM
using ReactiveUI.Primitives.Extensions.Reactive.Operators;

namespace ReactiveUI.Primitives.Extensions.Reactive;
#else
namespace ReactiveUI.Primitives.Extensions;
#endif

/// <summary>Extension methods for Reactive objects.</summary>
public static partial class ReactiveExtensions
{
    /// <summary>Deferred invocation operators for an action.</summary>
    /// <param name="action">Action to run.</param>
    extension(Action action)
    {
        /// <summary>Invokes the action asynchronously surfacing the result through a RxVoid observable.</summary>
        /// <param name="scheduler">Scheduler (optional).</param>
        /// <returns>A sequence producing RxVoid upon completion.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<RxVoid> Start(ISequencer? scheduler) =>
            new StartActionObservable(action, scheduler);
    }

    /// <summary>Loop operators for a repeat condition.</summary>
    /// <param name="condition">Condition to evaluate.</param>
    extension(Func<bool> condition)
    {
        /// <summary>Runs the action inline, emitting <see cref="RxVoid.Default"/> after each iteration for as long as the condition holds.</summary>
        /// <param name="action">Action to execute.</param>
        /// <returns>Observable representing the loop.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<RxVoid> While(Action action) =>
            new WhileObservable(condition, action);

        /// <summary>Runs the action on the scheduler, emitting <see cref="RxVoid.Default"/> after each iteration for as long as the condition holds.</summary>
        /// <param name="action">Action to execute.</param>
        /// <param name="scheduler">Scheduler each iteration runs on; <c>null</c> runs inline.</param>
        /// <returns>Observable representing the loop.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<RxVoid> While(Action action, ISequencer? scheduler) =>
            new WhileObservable(condition, action, scheduler);
    }

    /// <summary>Boolean reduction operators for a set of boolean observable sources.</summary>
    /// <param name="sources">The sources.</param>
    extension(IEnumerable<IObservable<bool>> sources)
    {
        /// <summary>Combines the latest value of every source and reports whether they are all false.</summary>
        /// <returns>A sequence that emits true when all latest booleans are false.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<bool> CombineLatestValuesAreAllFalse() =>
            new BooleanReduceObservable(sources, false);

        /// <summary>Combines the latest value of every source and reports whether they are all true.</summary>
        /// <returns>A sequence that emits true when all latest booleans are true.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<bool> CombineLatestValuesAreAllTrue() =>
            new BooleanReduceObservable(sources, true);
    }

    /// <summary>Emission operators for an enumerable source.</summary>
    /// <typeparam name="T">Element type.</typeparam>
    /// <param name="source">Source enumerable.</param>
    extension<T>(IEnumerable<T> source)
    {
        /// <summary>Emits each element of an IEnumerable.</summary>
        /// <returns>Observable of elements.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> FromArray() =>
            new FromArrayObservable<T>(source);

        /// <summary>Emits each element of an IEnumerable.</summary>
        /// <param name="scheduler">Scheduler (optional).</param>
        /// <returns>Observable of elements.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> FromArray(ISequencer? scheduler) =>
            new FromArrayObservable<T>(source, scheduler);
    }

    /// <summary>Concurrency-limiting operators for a set of tasks.</summary>
    /// <typeparam name="T">The result type.</typeparam>
    /// <param name="taskFunctions">Tasks to execute.</param>
    extension<T>(IEnumerable<Task<T>> taskFunctions)
    {
        /// <summary>Executes with limited concurrency.</summary>
        /// <param name="maxConcurrency">Maximum concurrency.</param>
        /// <returns>A sequence of task results.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> WithLimitedConcurrency(int maxConcurrency) =>
            ConcurrencyLimiter<T>.Create(taskFunctions, maxConcurrency);
    }

    /// <summary>Flattening operators for an observable source of enumerables.</summary>
    /// <typeparam name="T">Element type.</typeparam>
    /// <param name="source">Source of enumerables.</param>
    extension<T>(IObservable<IEnumerable<T>> source)
    {
        /// <summary>Flattens a sequence of enumerables into individual values.</summary>
        /// <returns>A flattened observable.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ForEach() =>
            new ForEachObservable<T>(source);

        /// <summary>Flattens a sequence of enumerables into individual values.</summary>
        /// <param name="scheduler">Scheduler (optional).</param>
        /// <returns>A flattened observable.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ForEach(ISequencer? scheduler) =>
            new ForEachObservable<T>(source, scheduler);
    }

    /// <summary>Error-recovery operators for an observable source of <see cref="RxVoid"/>.</summary>
    /// <param name="source">The source observable.</param>
    extension(IObservable<RxVoid> source)
    {
        /// <summary>Convenience overload: <c>source.CatchReturnUnit()</c> is shorthand for <c>source.CatchReturn(RxVoid.Default)</c>.</summary>
        /// <returns>An observable that never produces an error terminal - errors are replaced with a single <see cref="RxVoid.Default"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<RxVoid> CatchReturnUnit() =>
            new CatchReturnObservable<RxVoid>(source, RxVoid.Default);
    }

    /// <summary>General-purpose operators for an observable source sequence.</summary>
    /// <typeparam name="T">The type of elements in the source sequence.</typeparam>
    /// <param name="source">The source observable sequence.</param>
    extension<T>(IObservable<T> source)
    {
        /// <summary>Filters out null values, keeping the source's element type.</summary>
        /// <returns>A sequence carrying only the source's non-null values.</returns>
        /// <remarks>The element type is unchanged, so a nullable source stays nullable downstream and a handler that takes
        /// a non-nullable parameter still warns. The async operator of this name narrows a <c>T?</c> source to <c>T</c>.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> WhereIsNotNull() =>
            WhereIsNotNullObservable<T>.Create(source);

        /// <summary>Replaces each source value with RxVoid.</summary>
        /// <returns>The signal.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<RxVoid> AsSignal() =>
            AsSignalObservable<T>.Create(source);

        /// <summary>Emit a batch when the stream goes quiet.</summary>
        /// <param name="idleTime">The idle time.</param>
        /// <returns>A sequence of buffered lists.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<IList<T>> BufferUntilIdle(TimeSpan idleTime) =>
            new BufferUntilIdleObservable<T>(source, idleTime);

        /// <summary>Emit a batch when the stream goes quiet.</summary>
        /// <param name="idleTime">The idle time.</param>
        /// <param name="scheduler">The sequencer that times the quiet period.</param>
        /// <returns>A sequence of buffered lists.</returns>
        /// <remarks>A batch may hold at most 65,536 elements; one more ends the sequence with an error.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<IList<T>> BufferUntilIdle(TimeSpan idleTime, ISequencer? scheduler) =>
            BufferUntilIdleObservable<T>.Create(source, idleTime, scheduler);

        /// <summary>Emit a batch when the stream goes quiet.</summary>
        /// <param name="idleTime">The idle time.</param>
        /// <param name="scheduler">The sequencer that times the quiet period.</param>
        /// <param name="maxCount">
        /// The most elements one batch may hold, or <see langword="null"/> for no limit. One more element ends the
        /// sequence with an <see cref="InvalidOperationException"/>.
        /// </param>
        /// <returns>A sequence of buffered lists.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxCount"/> is zero or negative.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<IList<T>> BufferUntilIdle(TimeSpan idleTime, ISequencer? scheduler, int? maxCount) =>
            BufferUntilIdleObservable<T>.Create(source, idleTime, scheduler, maxCount);

        /// <summary>Catch exception and return Observable.Empty.</summary>
        /// <typeparam name="TException">The type of the exception.</typeparam>
        /// <param name="errorAction">The error action.</param>
        /// <returns>A sequence that invokes <paramref name="errorAction"/> on error and completes.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> CatchIgnore<TException>(Action<TException> errorAction)
            where TException : Exception =>
            new CatchIgnoreObservable<T, TException>(source, errorAction);

        /// <summary>Detects when a stream becomes inactive for some period of time.</summary>
        /// <param name="stalenessPeriod">If source stream does not OnNext any update during this period, it is declared stale.</param>
        /// <param name="scheduler">The sequencer that times the inactivity window.</param>
        /// <returns>Observable stale markers or updates.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<Stale<T>> DetectStale(TimeSpan stalenessPeriod, ISequencer scheduler) =>
            new DetectStaleObservable<T>(source, stalenessPeriod, scheduler);

        /// <summary>Emits updates at least <paramref name="minimumUpdatePeriod"/> apart, retaining only the latest pending update.</summary>
        /// <param name="minimumUpdatePeriod">Minimum delay between two updates.</param>
        /// <param name="scheduler">Scheduler to publish updates.</param>
        /// <returns>The conflated stream.</returns>
        /// <remarks>A value arriving less than <paramref name="minimumUpdatePeriod"/> after the last emission is held until
        /// the period ends, and a later value replaces it, so each window emits its newest value at the end of that window.
        /// The clock starts at subscription, so the first value is held too. A value arriving after a quiet gap longer than
        /// the period goes out at once.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> Conflate(TimeSpan minimumUpdatePeriod, ISequencer scheduler) =>
            new ConflateObservable<T>(source, minimumUpdatePeriod, scheduler);

        /// <summary>Injects heartbeats in a stream when the source stream becomes quiet.</summary>
        /// <param name="heartbeatPeriod">Period between heartbeats.</param>
        /// <param name="scheduler">Scheduler.</param>
        /// <returns>Observable heartbeat values.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<Heartbeat<T>> Heartbeat(TimeSpan heartbeatPeriod, ISequencer scheduler) =>
            new HeartbeatObservable<T>(source, heartbeatPeriod, scheduler);

        /// <summary>Emits <paramref name="defaultValue"/> on subscribe, then each source value that differs from the last value emitted.</summary>
        /// <param name="defaultValue">The value emitted on subscribe before the source is subscribed; source values equal to the last emitted value, including this one, are dropped.</param>
        /// <returns>A sequence that starts with the default value, then forwards changed values, errors and completion. Equality uses the default comparer.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> LatestOrDefault(T defaultValue) =>
            new LatestOrDefaultObservable<T>(source, defaultValue);

        /// <summary>Logs errors without terminating the sequence.</summary>
        /// <param name="logger">The logger.</param>
        /// <returns>A sequence that logs errors.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> LogErrors(Action<Exception> logger) =>
            LogErrorsObservable<T>.Create(source, logger);

        /// <summary>If the scheduler is not null observes on that scheduler.</summary>
        /// <param name="scheduler">Scheduler to notify observers on (optional).</param>
        /// <returns>The source sequence whose callbacks happen on the specified scheduler.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ObserveOnSafe(ISequencer? scheduler) =>
            ObserveOnObservable<T>.CreateSafe(source, scheduler);

        /// <summary>Conditionally switch schedulers.</summary>
        /// <param name="condition">if set to <c>true</c> [condition].</param>
        /// <param name="scheduler">The sequencer used while the condition holds.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ObserveOnIf(bool condition, ISequencer scheduler) =>
            ObserveOnObservable<T>.CreateIf(source, condition, scheduler);

        /// <summary>Conditionally switch schedulers.</summary>
        /// <param name="condition">if set to <c>true</c> [condition].</param>
        /// <param name="trueScheduler">The true scheduler.</param>
        /// <param name="falseScheduler">The false scheduler.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ObserveOnIf(bool condition, ISequencer trueScheduler, ISequencer falseScheduler) =>
            ObserveOnObservable<T>.CreateIf(source, condition, trueScheduler, falseScheduler);

        /// <summary>Conditionally switch schedulers based on a reactive condition.</summary>
        /// <param name="condition">The reactive condition.</param>
        /// <param name="trueScheduler">The scheduler to use when condition is true.</param>
        /// <param name="falseScheduler">The scheduler to use when condition is false.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ObserveOnIf(
            IObservable<bool> condition,
            ISequencer trueScheduler,
            ISequencer falseScheduler) =>
            new ObserveOnIfObservable<T>(source, condition, trueScheduler, falseScheduler);

        /// <summary>Conditionally switch schedulers based on a reactive condition.</summary>
        /// <param name="condition">The reactive condition.</param>
        /// <param name="scheduler">The scheduler to use when condition is true.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ObserveOnIf(IObservable<bool> condition, ISequencer scheduler) =>
            new ObserveOnIfObservable<T>(source, condition, scheduler);

        /// <summary>Sample the latest value whenever a trigger fires.</summary>
        /// <param name="trigger">The trigger.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> SampleLatest(IObservable<object> trigger) =>
            new SampleLatestObservable<T>(source, trigger);

        /// <summary>Scan that always emits the initial value first.</summary>
        /// <typeparam name="TAccumulate">The type of the accumulate.</typeparam>
        /// <param name="initial">The initial.</param>
        /// <param name="accumulator">The accumulator.</param>
        /// <returns>An IObservable of TAccumulate.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TAccumulate> ScanWithInitial<TAccumulate>(
            TAccumulate initial,
            Func<TAccumulate, T, TAccumulate> accumulator) =>
            new ScanWithInitialObservable<T, TAccumulate>(source, initial, accumulator);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="dueTime">The due time.</param>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> Schedule(TimeSpan dueTime, ISequencer scheduler) =>
            ScheduledSourceObservable<T>.CreateDelayed(source, dueTime, scheduler);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="dueTime">The due time.</param>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> Schedule(DateTimeOffset dueTime, ISequencer scheduler) =>
            ScheduledSourceObservable<T>.CreateAbsolute(source, dueTime, scheduler);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="dueTime">The due time.</param>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <param name="action">The work to run.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> Schedule(TimeSpan dueTime, ISequencer scheduler, Action<T> action) =>
            ScheduledSourceObservable<T>.CreateDelayed(source, dueTime, scheduler, action);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="dueTime">The due time.</param>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <param name="action">The work to run.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> Schedule(DateTimeOffset dueTime, ISequencer scheduler, Action<T> action) =>
            ScheduledSourceObservable<T>.CreateAbsolute(source, dueTime, scheduler, action);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <param name="function">The function.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> Schedule(ISequencer scheduler, Func<T, T> function) =>
            ScheduledSourceObservable<T>.CreateImmediate(source, scheduler, function);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="dueTime">The due time.</param>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <param name="function">The function.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> Schedule(TimeSpan dueTime, ISequencer scheduler, Func<T, T> function) =>
            ScheduledSourceObservable<T>.CreateDelayed(source, dueTime, scheduler, function);

        /// <summary>Takes elements until predicate returns true for an element (inclusive) then completes.</summary>
        /// <param name="predicate">Predicate for completion.</param>
        /// <returns>Sequence that completes when predicate satisfied.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> TakeUntil(Func<T, bool> predicate) =>
            TakeUntilInclusiveObservable<T>.Create(source, predicate);

        /// <summary>Another name for <c>SynchronizeAsync</c>, pairing each value with its own acknowledgement handle.</summary>
        /// <returns>A sequence of each value and its own acknowledgement handle.</returns>
        /// <remarks>The producer does not wait on the handle, and one value's handle does not gate the next.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<(T Value, IDisposable Sync)> SynchronizeSynchronous() =>
            new SynchronizeAsyncObservable<T>(source);

        /// <summary>Subscribes to the specified source synchronously.</summary>
        /// <param name="onNext">The on next.</param>
        /// <param name="onError">The on error.</param>
        /// <param name="onCompleted">The on completed.</param>
        /// <returns><see cref="IDisposable"/> object used to unsubscribe from the observable sequence.</returns>
        /// <remarks>At most 65,536 values may wait while a handler runs; one more ends processing with an error.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeSynchronous(
            Func<T, ValueTask> onNext,
            Action<Exception> onError,
            Action onCompleted) =>
            new SubscribeAsyncObservable<T>(source, onNext, onError, onCompleted);

        /// <summary>Subscribes to the specified source synchronously, with a limit on the values waiting for the handler.</summary>
        /// <param name="onNext">The on next.</param>
        /// <param name="onError">The on error, or <see langword="null"/> for none.</param>
        /// <param name="onCompleted">The on completed, or <see langword="null"/> for none.</param>
        /// <param name="maxPending">
        /// The most values that may wait while a handler runs, or <see langword="null"/> for no limit. One more value
        /// sends an <see cref="InvalidOperationException"/> to <paramref name="onError"/> and unsubscribes.
        /// </param>
        /// <returns><see cref="IDisposable"/> object used to unsubscribe from the observable sequence.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeSynchronous(
            Func<T, ValueTask> onNext,
            Action<Exception>? onError,
            Action? onCompleted,
            int? maxPending) =>
            new SubscribeAsyncObservable<T>(source, onNext, onError, onCompleted, maxPending);

        /// <summary>Subscribes an element handler and an exception handler to an observable sequence synchronously.</summary>
        /// <param name="onNext">Action to invoke for each element in the observable sequence.</param>
        /// <param name="onError">Action to invoke upon exceptional termination of the observable sequence.</param>
        /// <returns><see cref="IDisposable"/> object used to unsubscribe from the observable sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeSynchronous(Func<T, ValueTask> onNext, Action<Exception> onError) =>
            new SubscribeAsyncObservable<T>(source, onNext, onError);

        /// <summary>Subscribes an element handler and a completion handler to an observable sequence synchronously.</summary>
        /// <param name="onNext">Action to invoke for each element in the observable sequence.</param>
        /// <param name="onCompleted">Action to invoke upon graceful termination of the observable sequence.</param>
        /// <returns><see cref="IDisposable"/> object used to unsubscribe from the observable sequence.</returns>
        /// <exception cref="ArgumentNullException"><paramref name="source"/> or <paramref name="onNext"/> or <paramref name="onCompleted"/> is <c>null</c>.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeSynchronous(Func<T, ValueTask> onNext, Action onCompleted) =>
            new SubscribeAsyncObservable<T>(source, onNext, onCompleted);

        /// <summary>Subscribes an element handler to an observable sequence synchronously.</summary>
        /// <param name="onNext">Action to invoke for each element in the observable sequence.</param>
        /// <returns><see cref="IDisposable"/> object used to unsubscribe from the observable sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeSynchronous(Func<T, ValueTask> onNext) =>
            new SubscribeAsyncObservable<T>(source, onNext);

        /// <summary>Provide a fallback observable if the source completes without emitting.</summary>
        /// <param name="fallback">The fallback.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> SwitchIfEmpty(IObservable<T> fallback) =>
            new SwitchIfEmptyObservable<T>(source, fallback);

        /// <summary>Pairs each value with an independent acknowledgement handle the subscriber disposes when it has finished with that value.</summary>
        /// <returns>A sequence of each value and its own acknowledgement handle.</returns>
        /// <remarks>The producer does not wait on the handle, and one value's handle does not gate the next. Disposing a
        /// handle settles that emission's acknowledgement and nothing else, so a subscriber that ignores the handle still
        /// receives every value and the terminal notification.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<(T Value, IDisposable Sync)> SynchronizeAsync() =>
            new SynchronizeAsyncObservable<T>(source);

        /// <summary>Subscribes allowing asynchronous operations to be executed without blocking the source.</summary>
        /// <param name="onNext">Action to invoke for each element in the observable sequence.</param>
        /// <returns><see cref="IDisposable"/> object used to unsubscribe from the observable sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeAsync(Func<T, ValueTask> onNext) =>
            new SubscribeAsyncObservable<T>(source, onNext);

        /// <summary>Subscribes allowing asynchronous operations to be executed without blocking the source.</summary>
        /// <param name="onNext">Action to invoke for each element in the observable sequence.</param>
        /// <param name="onCompleted">The on completed.</param>
        /// <returns>
        ///   <see cref="IDisposable" /> object used to unsubscribe from the observable sequence.
        /// </returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeAsync(Func<T, ValueTask> onNext, Action onCompleted) =>
            new SubscribeAsyncObservable<T>(source, onNext, onCompleted);

        /// <summary>Subscribes allowing asynchronous operations to be executed without blocking the source.</summary>
        /// <param name="onNext">Action to invoke for each element in the observable sequence.</param>
        /// <param name="onError">The on error.</param>
        /// <returns>
        ///   <see cref="IDisposable" /> object used to unsubscribe from the observable sequence.
        /// </returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeAsync(Func<T, ValueTask> onNext, Action<Exception> onError) =>
            new SubscribeAsyncObservable<T>(source, onNext, onError);

        /// <summary>Subscribes allowing asynchronous operations to be executed without blocking the source.</summary>
        /// <param name="onNext">Action to invoke for each element in the observable sequence.</param>
        /// <param name="onError">The on error.</param>
        /// <param name="onCompleted">The on completed.</param>
        /// <returns>
        ///   <see cref="IDisposable" /> object used to unsubscribe from the observable sequence.
        /// </returns>
        /// <remarks>At most 65,536 values may wait while a handler runs; one more ends processing with an error.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeAsync(
            Func<T, ValueTask> onNext,
            Action<Exception> onError,
            Action onCompleted) =>
            new SubscribeAsyncObservable<T>(source, onNext, onError, onCompleted);

        /// <summary>Subscribes allowing asynchronous operations to be executed without blocking the source, with a limit on the values waiting for the handler.</summary>
        /// <param name="onNext">Action to invoke for each element in the observable sequence.</param>
        /// <param name="onError">The on error, or <see langword="null"/> for none.</param>
        /// <param name="onCompleted">The on completed, or <see langword="null"/> for none.</param>
        /// <param name="maxPending">
        /// The most values that may wait while a handler runs, or <see langword="null"/> for no limit. One more value
        /// sends an <see cref="InvalidOperationException"/> to <paramref name="onError"/> and unsubscribes.
        /// </param>
        /// <returns><see cref="IDisposable"/> object used to unsubscribe from the observable sequence.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable SubscribeAsync(
            Func<T, ValueTask> onNext,
            Action<Exception>? onError,
            Action? onCompleted,
            int? maxPending) =>
            new SubscribeAsyncObservable<T>(source, onNext, onError, onCompleted, maxPending);

        /// <summary>Catches any error and returns a fallback value then completes.</summary>
        /// <param name="fallback">Fallback value.</param>
        /// <returns>Sequence producing either original values or fallback on error then completing.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> CatchAndReturn(T fallback) =>
            new CatchReturnObservable<T>(source, fallback);

        /// <summary>Catches a specific exception type mapping it to a fallback value.</summary>
        /// <typeparam name="TException">Exception type.</typeparam>
        /// <param name="fallbackFactory">Factory producing fallback from the exception.</param>
        /// <returns>Recovered sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> CatchAndReturn<TException>(Func<TException, T> fallbackFactory)
            where TException : Exception =>
            CatchAndReturnWithFactoryObservable<T, TException>.Create(source, fallbackFactory);

        /// <summary>Emits <paramref name="initialValue"/> to each new subscriber, then that subscriber's own source values.</summary>
        /// <param name="initialValue">The value every new subscriber receives before any source value.</param>
        /// <returns>An IObservable of T.</returns>
        /// <remarks>Each subscriber gets its own subscription to the source, so a late subscriber receives
        /// <paramref name="initialValue"/> rather than the value the source produced most recently.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ReplayLastOnSubscribe(T initialValue) =>
            ReplayLastOnSubscribeObservable<T>.Create(source, initialValue);

        /// <summary>Emits only the first value in each time window.</summary>
        /// <param name="window">Time window.</param>
        /// <returns>Throttle-first sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ThrottleFirst(TimeSpan window) =>
            new ThrottleFirstObservable<T>(source, window);

        /// <summary>Emits only the first value in each time window.</summary>
        /// <param name="window">Time window.</param>
        /// <param name="scheduler">Scheduler (optional).</param>
        /// <returns>Throttle-first sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ThrottleFirst(TimeSpan window, ISequencer? scheduler) =>
            ThrottleFirstObservable<T>.Create(source, window, scheduler);

        /// <summary>Throttle until a predicate becomes true.</summary>
        /// <param name="throttle">The throttle.</param>
        /// <param name="predicate">The predicate.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ThrottleUntilTrue(TimeSpan throttle, Func<T, bool> predicate) =>
            new ThrottleUntilTrueObservable<T>(source, throttle, predicate);

        /// <summary>Throttles the on scheduler.</summary>
        /// <param name="timeSpan">The time span.</param>
        /// <param name="scheduler">A scheduler for the operation.</param>
        /// <returns>A observable for the throttle operation.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ThrottleOnScheduler(TimeSpan timeSpan, ISequencer scheduler) =>
            ThrottleObservable<T>.Create(source, timeSpan, scheduler);

        /// <summary>Convert an observable to a Task that starts immediately.</summary>
        /// <returns>A Task of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Task<T> ToHotTask() => FirstAsTaskHelper.FirstAsTask(source);

        /// <summary>Subscribes immediately and returns a ValueTask for the first value that must be consumed exactly once.</summary>
        /// <returns>A <see cref="ValueTask{T}"/> that completes with the first value, faults on source error, or faults on empty completion.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask<T> ToHotValueTask() =>
            FirstAsValueTaskHelper<T>.FirstAsValueTask(source);

        /// <summary>Throttle but only emit when the value actually changes.</summary>
        /// <param name="throttle">The throttle.</param>
        /// <returns>A throttled distinct sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ThrottleDistinct(TimeSpan throttle) =>
            new ThrottleDistinctObservable<T>(source, throttle);

        /// <summary>Throttle but only emit when the value actually changes.</summary>
        /// <param name="throttle">The throttle.</param>
        /// <param name="scheduler">The sequencer that times the throttle window.</param>
        /// <returns>A throttled distinct sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ThrottleDistinct(TimeSpan throttle, ISequencer scheduler) =>
            new ThrottleDistinctObservable<T>(source, throttle, scheduler);

        /// <summary>Debounces with an immediate first emission then standard debounce behavior.</summary>
        /// <param name="dueTime">Debounce time.</param>
        /// <returns>Debounced sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> DebounceImmediate(TimeSpan dueTime) =>
            new DebounceImmediateObservable<T>(source, dueTime);

        /// <summary>Debounces with an immediate first emission then standard debounce behavior.</summary>
        /// <param name="dueTime">Debounce time.</param>
        /// <param name="scheduler">Scheduler (optional).</param>
        /// <returns>Debounced sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> DebounceImmediate(TimeSpan dueTime, ISequencer? scheduler) =>
            DebounceImmediateObservable<T>.Create(source, dueTime, scheduler);

        /// <summary>Debounce until a condition becomes true.</summary>
        /// <param name="debounce">The debounce.</param>
        /// <param name="condition">The condition.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> DebounceUntil(TimeSpan debounce, Func<T, bool> condition) =>
            new DebounceUntilObservable<T>(source, debounce, condition);

        /// <summary>Debounce until a condition becomes true.</summary>
        /// <param name="debounce">The debounce.</param>
        /// <param name="condition">The condition.</param>
        /// <param name="scheduler">A scheduler for the operation.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> DebounceUntil(TimeSpan debounce, Func<T, bool> condition, ISequencer? scheduler) =>
            DebounceUntilObservable<T>.Create(source, debounce, condition, scheduler);

        /// <summary>Maps values to async operations without losing ordering or cancellation semantics.</summary>
        /// <typeparam name="TResult">The type of the result.</typeparam>
        /// <param name="asyncSelector">The asynchronous selector.</param>
        /// <returns>An IObservable of TResult.</returns>
        /// <remarks>At most 65,536 source values may wait while a projection runs; one more ends the sequence with an error.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectAsync<TResult>(
            Func<T, CancellationToken, Task<TResult>> asyncSelector) =>
            new SelectAsyncSequentialObservable<T, TResult>(source, asyncSelector);

        /// <summary>Maps values to async operations without losing ordering or cancellation semantics.</summary>
        /// <typeparam name="TResult">The type of the result.</typeparam>
        /// <param name="asyncSelector">The asynchronous selector.</param>
        /// <param name="maxPending">
        /// The most source values that may wait while a projection runs, or <see langword="null"/> for no limit. One more
        /// value ends the sequence with an <see cref="InvalidOperationException"/>.
        /// </param>
        /// <returns>An IObservable of TResult.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectAsync<TResult>(
            Func<T, CancellationToken, Task<TResult>> asyncSelector,
            int? maxPending) =>
            new SelectAsyncSequentialObservable<T, TResult>(source, asyncSelector, maxPending);

        /// <summary>Maps values to async operations without losing ordering or cancellation semantics.</summary>
        /// <typeparam name="TResult">The type of the result.</typeparam>
        /// <param name="asyncSelector">The asynchronous selector.</param>
        /// <returns>An IObservable of TResult.</returns>
        /// <remarks>At most 65,536 source values may wait while a projection runs; one more ends the sequence with an error.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectAsync<TResult>(Func<T, Task<TResult>> asyncSelector) =>
            new SelectAsyncSequentialObservable<T, TResult>(source, asyncSelector);

        /// <summary>Maps values to async operations without losing ordering.</summary>
        /// <typeparam name="TResult">The type of the result.</typeparam>
        /// <param name="asyncSelector">The asynchronous selector.</param>
        /// <param name="maxPending">
        /// The most source values that may wait while a projection runs, or <see langword="null"/> for no limit. One more
        /// value ends the sequence with an <see cref="InvalidOperationException"/>.
        /// </param>
        /// <returns>An IObservable of TResult.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectAsync<TResult>(Func<T, Task<TResult>> asyncSelector, int? maxPending) =>
            new SelectAsyncSequentialObservable<T, TResult>(source, asyncSelector, maxPending);

        /// <summary>Projects each element to a task executed sequentially.</summary>
        /// <typeparam name="TResult">Result type.</typeparam>
        /// <param name="selector">Task selector.</param>
        /// <returns>Sequence of results preserving order.</returns>
        /// <remarks>At most 65,536 source values may wait while a projection runs; one more ends the sequence with an error.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectAsyncSequential<TResult>(Func<T, Task<TResult>> selector) =>
            new SelectAsyncSequentialObservable<T, TResult>(source, selector);

        /// <summary>Projects each element to a task executed sequentially.</summary>
        /// <typeparam name="TResult">Result type.</typeparam>
        /// <param name="selector">Task selector.</param>
        /// <param name="maxPending">
        /// The most source values that may wait while a projection runs, or <see langword="null"/> for no limit. One more
        /// value ends the sequence with an <see cref="InvalidOperationException"/>.
        /// </param>
        /// <returns>Sequence of results preserving order.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectAsyncSequential<TResult>(Func<T, Task<TResult>> selector, int? maxPending) =>
            new SelectAsyncSequentialObservable<T, TResult>(source, selector, maxPending);

        /// <summary>Projects each element to a task but only latest result is emitted.</summary>
        /// <typeparam name="TResult">Result type.</typeparam>
        /// <param name="selector">Task selector.</param>
        /// <returns>Sequence of latest task results.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectLatestAsync<TResult>(Func<T, Task<TResult>> selector) =>
            new SelectLatestAsyncObservable<T, TResult>(source, selector);

        /// <summary>Projects each element to a task with limited concurrency.</summary>
        /// <typeparam name="TResult">Result type.</typeparam>
        /// <param name="selector">Task selector.</param>
        /// <param name="maxConcurrency">Max concurrency.</param>
        /// <returns>Merged sequence of task results.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxConcurrency"/> is zero or negative.</exception>
        /// <remarks>At most 65,536 source values may wait for a free slot; one more ends the sequence with an error.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectAsyncConcurrent<TResult>(
            Func<T, Task<TResult>> selector,
            int maxConcurrency) =>
            new SelectAsyncConcurrentObservable<T, TResult>(source, selector, maxConcurrency);

        /// <summary>Projects each element to a task with limited concurrency and a limit on the values waiting for a slot.</summary>
        /// <typeparam name="TResult">Result type.</typeparam>
        /// <param name="selector">Task selector.</param>
        /// <param name="maxConcurrency">Max concurrency.</param>
        /// <param name="maxPending">
        /// The most source values that may wait for a free slot, or <see langword="null"/> for no limit. One more value
        /// ends the sequence with an <see cref="InvalidOperationException"/>.
        /// </param>
        /// <returns>Merged sequence of task results.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxConcurrency"/> or <paramref name="maxPending"/> is zero or negative.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectAsyncConcurrent<TResult>(
            Func<T, Task<TResult>> selector,
            int maxConcurrency,
            int? maxPending) =>
            new SelectAsyncConcurrentObservable<T, TResult>(source, selector, maxConcurrency, maxPending);

        /// <summary>Emit (previous, current) pairs.</summary>
        /// <returns>An IObservable of (T Previous, T Current).</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<(T Previous, T Current)> Pairwise() =>
            new PairwiseObservable<T>(source);

        /// <summary>Partitions a sequence into two based on predicate.</summary>
        /// <param name="predicate">Predicate.</param>
        /// <returns>Tuple of (trueSequence, falseSequence).</returns>
        /// <remarks>Both sides share one subscription to the source, which the first side to subscribe opens and the last
        /// side to unsubscribe closes. Over a cold source that produces its values during subscribe, the first side to
        /// subscribe consumes the sequence and the other side sees nothing, so share the source first when both sides
        /// need it.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public (IObservable<T> True, IObservable<T> False) Partition(Func<T, bool> predicate) =>
            PartitionObservable<T>.Create(source, predicate);

        /// <summary>Buffers items until inactivity period elapses then emits and resets buffer.</summary>
        /// <param name="inactivityPeriod">Inactivity period.</param>
        /// <returns>Sequence of buffered lists.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<IList<T>> BufferUntilInactive(TimeSpan inactivityPeriod) =>
            new BufferUntilIdleObservable<T>(source, inactivityPeriod);

        /// <summary>Buffers items until inactivity period elapses then emits and resets buffer.</summary>
        /// <param name="inactivityPeriod">Inactivity period.</param>
        /// <param name="scheduler">Scheduler.</param>
        /// <returns>Sequence of buffered lists.</returns>
        /// <remarks>A batch may hold at most 65,536 elements; one more ends the sequence with an error.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<IList<T>> BufferUntilInactive(TimeSpan inactivityPeriod, ISequencer? scheduler) =>
            BufferUntilIdleObservable<T>.Create(source, inactivityPeriod, scheduler);

        /// <summary>Buffers items until inactivity period elapses then emits and resets buffer.</summary>
        /// <param name="inactivityPeriod">Inactivity period.</param>
        /// <param name="scheduler">Scheduler.</param>
        /// <param name="maxCount">
        /// The most elements one batch may hold, or <see langword="null"/> for no limit. One more element ends the
        /// sequence with an <see cref="InvalidOperationException"/>.
        /// </param>
        /// <returns>Sequence of buffered lists.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxCount"/> is zero or negative.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<IList<T>> BufferUntilInactive(TimeSpan inactivityPeriod, ISequencer? scheduler, int? maxCount) =>
            BufferUntilIdleObservable<T>.Create(source, inactivityPeriod, scheduler, maxCount);

        /// <summary>Emits the first element matching predicate then completes.</summary>
        /// <param name="predicate">Predicate.</param>
        /// <returns>Sequence with first matching element.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> WaitUntil(Func<T, bool> predicate) =>
            new WaitUntilObservable<T>(source, predicate);

        /// <summary>Drop values when the previous async operation is still running.</summary>
        /// <param name="asyncAction">The asynchronous action.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> DropIfBusy(Func<T, ValueTask> asyncAction) =>
            new DropIfBusyObservable<T>(source, asyncAction);

        /// <summary>Executes an action at subscription time.</summary>
        /// <param name="action">Action to run on subscribe.</param>
        /// <returns>Original sequence with subscribe side-effect.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> DoOnSubscribe(Action action) =>
            new DoOnSubscribeObservable<T>(source, action);

        /// <summary>Executes an action when subscription is disposed.</summary>
        /// <param name="disposeAction">Action to run on dispose.</param>
        /// <returns>Original sequence with dispose side-effect.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> DoOnDispose(Action disposeAction) =>
            new DoOnDisposeObservable<T>(source, disposeAction);

        /// <summary>Projects source values that satisfy the predicate.</summary>
        /// <typeparam name="TOut">The projected element type.</typeparam>
        /// <param name="predicate">Filter applied to each source element.</param>
        /// <param name="selector">Projection applied to elements that pass <paramref name="predicate"/>.</param>
        /// <returns>A fused filter-and-project observable.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TOut> WhereSelect<TOut>(Func<T, bool> predicate, Func<T, TOut> selector) =>
            new WhereSelectObservable<T, TOut>(source, predicate, selector);

        /// <summary>Swallows any source error by emitting the fallback value followed by completion.</summary>
        /// <param name="fallback">The value emitted if the source errors.</param>
        /// <returns>An observable that never produces an error terminal.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> CatchReturn(T fallback) =>
            new CatchReturnObservable<T>(source, fallback);

        /// <summary>Replaces each source value with the supplied constant.</summary>
        /// <typeparam name="TResult">The result element type.</typeparam>
        /// <param name="constant">The constant value emitted for each source element.</param>
        /// <returns>An observable that emits <paramref name="constant"/> for each source element.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectConstant<TResult>(TResult constant) =>
            new SelectConstantObservable<T, TResult>(source, constant);

        /// <summary>Projects source values and forwards only non-null results.</summary>
        /// <typeparam name="TOut">The projected element type.</typeparam>
        /// <param name="selector">Projection that may return <see langword="null"/>.</param>
        /// <returns>An observable that emits only non-null projected values.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TOut> TrySelect<TOut>(Func<T, TOut?> selector) =>
            new TrySelectObservable<T, TOut>(source, selector);

        /// <summary>Projects each source value through two successive observable selectors.</summary>
        /// <typeparam name="TMid">The intermediate element type.</typeparam>
        /// <typeparam name="TResult">The final result type.</typeparam>
        /// <param name="first">First projection: source -> intermediate observable.</param>
        /// <param name="second">Second projection: intermediate -> result observable.</param>
        /// <returns>A fused two-stage SelectMany observable.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> SelectManyThen<TMid, TResult>(
            Func<T, IObservable<TMid>> first,
            Func<TMid, IObservable<TResult>> second) =>
            new SelectManyThenObservable<T, TMid, TResult>(source, first, second);
    }

    /// <summary>Min/max combination operators for an observable source sequence of comparable values.</summary>
    /// <typeparam name="T">The Value Type.</typeparam>
    /// <param name="source">The first observable.</param>
    extension<T>(IObservable<T> source)
        where T : struct, IComparable<T>
    {
        /// <summary>Gets the maximum from all sources.</summary>
        /// <param name="sources">Other sources.</param>
        /// <returns>A sequence emitting the maximum of the latest values.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> GetMax(params IObservable<T>[] sources) =>
            MinMaxObservable<T>.CreateMax(source, sources);

        /// <summary>Gets the minimum from all sources.</summary>
        /// <param name="sources">Other sources.</param>
        /// <returns>A sequence emitting the minimum of the latest values.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> GetMin(params IObservable<T>[] sources) =>
            MinMaxObservable<T>.CreateMin(source, sources);
    }

    /// <summary>Null-skipping operators for an observable source sequence of reference types, nullable or not.</summary>
    /// <typeparam name="T">The reference type of the source elements.</typeparam>
    /// <param name="source">The source observable.</param>
    extension<T>(IObservable<T> source)
        where T : class?
    {
        /// <summary>Skip null values until the first non-null appears.</summary>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> SkipWhileNull() =>
            SkipWhileNullObservable<T>.Create(source);
    }

    /// <summary>Operators for an observable source sequence that may emit null values.</summary>
    /// <typeparam name="TSource">The type of the source.</typeparam>
    /// <param name="source">The source observable.</param>
    extension<TSource>(IObservable<TSource?> source)
    {
        /// <summary>Catch exception and return Observable.Empty.</summary>
        /// <returns>A sequence that ignores errors and completes.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TSource?> CatchIgnore() =>
            new CatchIgnoreEmptyObservable<TSource?>(source);
    }

    /// <summary>Array-oriented operators for an observable source of arrays.</summary>
    /// <typeparam name="T">Array element type.</typeparam>
    /// <param name="source">Source array sequence.</param>
    extension<T>(IObservable<T[]> source)
    {
        /// <summary>Randomly shuffles arrays emitted by the source.</summary>
        /// <returns>Sequence of shuffled arrays (in-place).</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T[]> Shuffle() => new ShuffleObservable<T>(source);
    }

    /// <summary>Boolean operators for an observable source of booleans.</summary>
    /// <param name="source">Boolean source.</param>
    extension(IObservable<bool> source)
    {
        /// <summary>Emits the boolean negation of the source sequence.</summary>
        /// <returns>Negated boolean sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<bool> Not() =>
            NotObservable.Create(source);

        /// <summary>Filters to true values only.</summary>
        /// <returns>Sequence of true values.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<bool> WhereTrue() =>
            WhereTrueObservable.Create(source);

        /// <summary>Filters to false values only.</summary>
        /// <returns>Sequence of false values.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<bool> WhereFalse() =>
            WhereFalseObservable.Create(source);
    }

    /// <summary>Character buffering operators for an observable source of characters.</summary>
    /// <param name="source">The source observable of characters.</param>
    extension(IObservable<char> source)
    {
        /// <summary>Buffers until Start char and End char are found.</summary>
        /// <param name="startsWith">The starting delimiter.</param>
        /// <param name="endsWith">The ending delimiter.</param>
        /// <returns>A sequence of buffered strings including the start and end delimiters.</returns>
        /// <remarks>A run may hold at most 1,048,576 characters; one more ends the sequence with an error.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<string> BufferUntil(char startsWith, char endsWith) =>
            new BufferUntilObservable(source, startsWith, endsWith);

        /// <summary>Buffers until Start char and End char are found.</summary>
        /// <param name="startsWith">The starting delimiter.</param>
        /// <param name="endsWith">The ending delimiter.</param>
        /// <param name="maxLength">
        /// The most characters one run may hold, delimiters included, or <see langword="null"/> for no limit. One more
        /// character ends the sequence with an <see cref="InvalidOperationException"/>.
        /// </param>
        /// <returns>A sequence of buffered strings including the start and end delimiters.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxLength"/> is zero or negative.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<string> BufferUntil(char startsWith, char endsWith, int? maxLength) =>
            new BufferUntilObservable(source, startsWith, endsWith, maxLength);
    }

    /// <summary>Regex filtering operators for an observable source of strings.</summary>
    /// <param name="source">Source sequence.</param>
    extension(IObservable<string> source)
    {
        /// <summary>Filters strings by regex.</summary>
        /// <param name="regexPattern">Regex pattern.</param>
        /// <returns>Filtered sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<string> Filter(string regexPattern) =>
            new FilterRegexObservable(source, regexPattern);

        /// <summary>Filters strings by regex.</summary>
        /// <param name="regex">Regex.</param>
        /// <returns>Filtered sequence.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<string> Filter(Regex regex) =>
            new FilterRegexObservable(source, regex);
    }

    /// <summary>Observer push operators for an observer sink.</summary>
    /// <typeparam name="T">Type of value.</typeparam>
    /// <param name="observer">Observer to push to.</param>
    extension<T>(IObserver<T> observer)
    {
        /// <summary>Pushes multiple values to an observer.</summary>
        /// <param name="events">Values to push.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnNext(params T[] events) =>
            ObserverArrayHelpers.OnNext(observer, events);
    }

    /// <summary>Sequential-run operators for an ordered list of one-shot signals.</summary>
    /// <param name="sources">The observables to run in order.</param>
    extension(IReadOnlyList<IObservable<RxVoid>> sources)
    {
        /// <summary>Runs sources sequentially and emits RxVoid after all complete.</summary>
        /// <returns>A one-shot observable that completes after all sources.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<RxVoid> RunAll() =>
            new RunAllObservable(sources);
    }

    /// <summary>Candidate-walking operators for an ordered list of candidate keys.</summary>
    /// <typeparam name="TKey">The candidate key type.</typeparam>
    /// <param name="candidates">The ordered list of candidate keys to walk.</param>
    extension<TKey>(IReadOnlyList<TKey> candidates)
    {
        /// <summary>
        /// Projects candidates sequentially, skipping projection errors, and emits the first matching transformed value or the fallback.
        /// </summary>
        /// <typeparam name="TRaw">The raw element type emitted by the projection.</typeparam>
        /// <typeparam name="TResult">The transformed result type.</typeparam>
        /// <param name="project">Projects a key into a one-shot observable of raw values.</param>
        /// <param name="transform">Transform applied to each raw value to produce the result.</param>
        /// <param name="predicate">Returns <see langword="true"/> for a matching transformed value.</param>
        /// <param name="fallback">Value emitted when no candidate matches.</param>
        /// <returns>An observable emitting the first matching transformed value, or <paramref name="fallback"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> FirstMatchFromCandidates<TRaw, TResult>(
            Func<TKey, IObservable<TRaw>> project,
            Func<TRaw, TResult> transform,
            Func<TResult, bool> predicate,
            TResult fallback) =>
            new FirstMatchFromCandidatesObservable<TKey, TRaw, TResult>(
                candidates,
                project,
                transform,
                predicate,
                fallback);
    }

    /// <summary>Safe scheduling operators for an optional scheduler.</summary>
    /// <param name="scheduler">Scheduler.</param>
    extension(ISequencer? scheduler)
    {
        /// <summary>Schedules an action immediately if scheduler null, else on scheduler.</summary>
        /// <param name="action">Action.</param>
        /// <returns>Disposable for the scheduled action.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable ScheduleSafe(Action action) =>
            SafeScheduler.ScheduleSafe(scheduler, action);

        /// <summary>Schedules an action after a due time.</summary>
        /// <param name="dueTime">Delay.</param>
        /// <param name="action">Action.</param>
        /// <returns>Disposable for the scheduled action.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable ScheduleSafe(TimeSpan dueTime, Action action) =>
            SafeScheduler.ScheduleSafe(scheduler, dueTime, action);
    }

    /// <summary>Resource-scoping operators for a disposable object.</summary>
    /// <typeparam name="T">Disposable type.</typeparam>
    /// <param name="obj">Object to use.</param>
    extension<T>(T obj)
        where T : IDisposable
    {
        /// <summary>Using helper with Action.</summary>
        /// <param name="action">Action to run.</param>
        /// <returns>Completion signal.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<RxVoid> Using(Action<T>? action) =>
            new UsingActionObservable<T>(obj, action);

        /// <summary>Using helper with Action.</summary>
        /// <param name="action">Action to run.</param>
        /// <param name="scheduler">Scheduler.</param>
        /// <returns>Completion signal.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<RxVoid> Using(Action<T>? action, ISequencer? scheduler) =>
            new UsingActionObservable<T>(obj, action, scheduler);

        /// <summary>Using helper with Func.</summary>
        /// <typeparam name="TResult">Result type.</typeparam>
        /// <param name="function">Function to invoke.</param>
        /// <returns>Observable of result.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> Using<TResult>(Func<T, TResult> function) =>
            new UsingFuncObservable<T, TResult>(obj, function);

        /// <summary>Using helper with Func.</summary>
        /// <typeparam name="TResult">Result type.</typeparam>
        /// <param name="function">Function to invoke.</param>
        /// <param name="scheduler">Scheduler.</param>
        /// <returns>Observable of result.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TResult> Using<TResult>(Func<T, TResult> function, ISequencer? scheduler) =>
            new UsingFuncObservable<T, TResult>(obj, function, scheduler);
    }

    /// <summary>Change-notification operators for a notifying object.</summary>
    /// <typeparam name="T">The type of the source.</typeparam>
    /// <param name="source">The notifying object.</param>
    extension<T>(T source)
        where T : INotifyPropertyChanged
    {
        /// <summary>Convert a property getter into an observable that emits on change.</summary>
        /// <typeparam name="TProperty">The type of the property.</typeparam>
        /// <param name="propertyExpression">The property expression.</param>
        /// <returns>An IObservable of TProperty.</returns>
        /// <exception cref="ArgumentException">Expression must be a property.</exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<TProperty> ToPropertyObservable<TProperty>(
            Expression<Func<T, TProperty>> propertyExpression) =>
            PropertyChangedObservable<T, TProperty>.Create(source, propertyExpression);
    }

    /// <summary>Scheduling operators for a single value, named apart from the source operators so a concrete signal type cannot bind them by mistake.</summary>
    /// <typeparam name="T">The value type.</typeparam>
    /// <param name="value">The value to schedule.</param>
    extension<T>(T value)
    {
        /// <summary>Schedules a single value after a delay.</summary>
        /// <param name="dueTime">Delay.</param>
        /// <param name="scheduler">Scheduler.</param>
        /// <returns>Observable that emits the value.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ScheduleValue(TimeSpan dueTime, ISequencer scheduler) =>
            ScheduledValueObservable<T>.CreateDelayed(value, dueTime, scheduler);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="dueTime">The due time.</param>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ScheduleValue(DateTimeOffset dueTime, ISequencer scheduler) =>
            ScheduledValueObservable<T>.CreateAbsolute(value, dueTime, scheduler);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="dueTime">The due time.</param>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <param name="action">The work to run.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ScheduleValue(TimeSpan dueTime, ISequencer scheduler, Action<T> action) =>
            ScheduledValueObservable<T>.CreateDelayed(value, dueTime, scheduler, action);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="dueTime">The due time.</param>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <param name="action">The work to run.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ScheduleValue(DateTimeOffset dueTime, ISequencer scheduler, Action<T> action) =>
            ScheduledValueObservable<T>.CreateAbsolute(value, dueTime, scheduler, action);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <param name="function">The function.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ScheduleValue(ISequencer scheduler, Func<T, T> function) =>
            ScheduledValueObservable<T>.CreateImmediate(value, scheduler, function);

        /// <summary>Schedules the specified due time.</summary>
        /// <param name="dueTime">The due time.</param>
        /// <param name="scheduler">The sequencer the work runs on.</param>
        /// <param name="function">The function.</param>
        /// <returns>An IObservable of T.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<T> ScheduleValue(TimeSpan dueTime, ISequencer scheduler, Func<T, T> function) =>
            ScheduledValueObservable<T>.CreateDelayed(value, dueTime, scheduler, function);
    }

    /// <summary>Shared-timer operators for a tick period.</summary>
    /// <param name="timeSpan">The time span.</param>
    extension(TimeSpan timeSpan)
    {
        /// <summary>Synchronized timer all instances of this with the same TimeSpan use the same timer.</summary>
        /// <returns>An observable sequence producing the shared DateTime ticks.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<DateTime> SyncTimer() =>
            SyncTimerObservable.Get(timeSpan);

        /// <summary>Synchronized timer all instances of this with the same TimeSpan and scheduler use the same timer.</summary>
        /// <param name="scheduler">Scheduler used to emit ticks.</param>
        /// <returns>An observable sequence producing the shared DateTime ticks.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IObservable<DateTime> SyncTimer(ISequencer scheduler) =>
            SyncTimerObservable.Get(timeSpan, scheduler);
    }

    /// <summary>Invokes the specified function asynchronously surfacing the result.</summary>
    /// <typeparam name="TResult">Result type.</typeparam>
    /// <param name="function">Function to run.</param>
    /// <param name="scheduler">Scheduler.</param>
    /// <returns>A sequence producing the function result.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<TResult> Start<TResult>(Func<TResult> function, ISequencer? scheduler) =>
        new StartFuncObservable<TResult>(function, scheduler);

    /// <summary>Builds a current-value subject pair: a read-only observable and the push-side observer.</summary>
    /// <typeparam name="T">The value type carried by the subject.</typeparam>
    /// <param name="initialValue">The initial value.</param>
    /// <returns>A tuple of IObservable and IObserver.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static (IObservable<T> Observable, IObserver<T> Observer) ToReadOnlyBehavior<T>(T initialValue) =>
        CurrentValueSubject<T>.CreateReadOnlyBehavior(initialValue);
}
