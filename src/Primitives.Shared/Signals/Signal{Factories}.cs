// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

#if REACTIVE_SHIM
using ReactiveUI.Primitives.Reactive.Advanced;
using ReactiveUI.Primitives.Reactive.Internal;

namespace ReactiveUI.Primitives.Reactive.Signals;
#else
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Signals;
#endif

/// <summary>Additional ReactiveUI.Primitives factory surface for finite, resource, conversion, and time signals.</summary>
public static partial class Signal
{
    /// <summary>Creates a finite integer signal from <paramref name="start"/> for <paramref name="count"/> values.</summary>
    /// <param name="start">The first value to emit.</param>
    /// <param name="count">The number of values to emit.</param>
    /// <returns>A signal that emits <paramref name="count"/> consecutive integers and completes.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The count is negative or the last value exceeds <see cref="int.MaxValue"/>.</exception>
    public static IObservable<int> Sequence(int start, int count)
    {
        ValidateRange(start, count);

        return count == 0 ? ImmutableEmptySignal<int>.Instance : new RangeSignal(start, count);
    }

    /// <summary>Creates a finite integer signal from <paramref name="start"/> for <paramref name="count"/> values on <paramref name="scheduler"/>.</summary>
    /// <param name="start">The first value to emit.</param>
    /// <param name="count">The number of values to emit.</param>
    /// <param name="scheduler">The scheduler the values are emitted on.</param>
    /// <returns>A signal that emits <paramref name="count"/> consecutive integers and completes.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The count is negative or the last value exceeds <see cref="int.MaxValue"/>.</exception>
    public static IObservable<int> Sequence(int start, int count, ISequencer scheduler)
    {
        ValidateRange(start, count);

        ArgumentExceptionHelper.ThrowIfNull(scheduler);

        if (count == 0)
        {
            return ImmutableEmptySignal<int>.Instance;
        }

        return scheduler.IsImmediate || scheduler == Sequencer.CurrentThread
            ? new RangeSignal(start, count)
            : new SequenceSignal(start, count, scheduler);
    }

    /// <summary>Creates a signal that repeats a value forever.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="value">The value to repeat.</param>
    /// <returns>A signal that repeats <paramref name="value"/> and never completes.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<T> Loop<T>(T value) =>
        new LoopSignal<T>(value);

    /// <summary>Creates a signal that repeats a value <paramref name="count"/> times.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="value">The value to repeat.</param>
    /// <param name="count">The number of times to repeat the value.</param>
    /// <returns>A signal that emits <paramref name="value"/> <paramref name="count"/> times and completes.</returns>
    public static IObservable<T> Loop<T>(T value, int count)
    {
        ArgumentOutOfRangeExceptionHelper.ThrowIfNegative(count);

        return count == 0 ? ImmutableEmptySignal<T>.Instance : new RepeatSignal<T>(value, count);
    }

    /// <summary>Unfolds state into a finite signal.</summary>
    /// <typeparam name="TState">The type of the state.</typeparam>
    /// <typeparam name="TResult">The type of the result.</typeparam>
    /// <param name="initialState">The initial state.</param>
    /// <param name="condition">The condition that determines whether to continue.</param>
    /// <param name="iterate">The function that advances the state.</param>
    /// <param name="resultSelector">The function that produces the result from the state.</param>
    /// <returns>A signal that emits a projection of each state until the condition fails, then completes.</returns>
    public static IObservable<TResult> Unfold<TState, TResult>(
        TState initialState,
        Func<TState, bool> condition,
        Func<TState, TState> iterate,
        Func<TState, TResult> resultSelector)
    {
        ArgumentExceptionHelper.ThrowIfNull(condition);

        ArgumentExceptionHelper.ThrowIfNull(iterate);

        ArgumentExceptionHelper.ThrowIfNull(resultSelector);

        return new UnfoldSignal<TState, TResult>(initialState, condition, iterate, resultSelector);
    }

    /// <summary>Generates a finite signal by advancing state while the condition holds.</summary>
    /// <typeparam name="TState">The type of the state.</typeparam>
    /// <typeparam name="TResult">The type of the result.</typeparam>
    /// <param name="initialState">The initial state.</param>
    /// <param name="condition">The condition that determines whether to continue.</param>
    /// <param name="iterator">The function that advances the state.</param>
    /// <param name="resultSelector">The function that produces the result from the state.</param>
    /// <returns>A signal that emits a projection of each state until the condition fails, then completes.</returns>
    public static IObservable<TResult> Iterate<TState, TResult>(
        TState initialState,
        Func<TState, bool> condition,
        Func<TState, TState> iterator,
        Func<TState, TResult> resultSelector)
    {
        ArgumentExceptionHelper.ThrowIfNull(condition);

        ArgumentExceptionHelper.ThrowIfNull(iterator);

        ArgumentExceptionHelper.ThrowIfNull(resultSelector);

        return new UnfoldSignal<TState, TResult>(initialState, condition, iterator, resultSelector);
    }

    /// <summary>Creates a signal whose subscription lifetime owns a resource.</summary>
    /// <typeparam name="TResource">The type of the resource.</typeparam>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="resourceFactory">The factory that creates the resource.</param>
    /// <param name="signalFactory">The factory that creates the signal from the resource.</param>
    /// <returns>A signal that disposes the resource when the subscription ends.</returns>
    public static IObservable<T> Use<TResource, T>(
        Func<TResource> resourceFactory,
        Func<TResource, IObservable<T>> signalFactory)
        where TResource : IDisposable
    {
        ArgumentExceptionHelper.ThrowIfNull(resourceFactory);

        ArgumentExceptionHelper.ThrowIfNull(signalFactory);

        return new UseSignal<TResource, T>(resourceFactory, signalFactory);
    }

    /// <summary>Converts an event into a signal of event pattern values.</summary>
    /// <param name="addHandler">The action that subscribes the event handler.</param>
    /// <param name="removeHandler">The action that unsubscribes the event handler.</param>
    /// <returns>A signal that emits an event pattern for each raised event.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<EventPattern<EventArgs>> FromEventPattern(
        Action<EventHandler> addHandler,
        Action<EventHandler> removeHandler) =>
        FromEventPattern(addHandler, removeHandler, null);

    /// <summary>Converts an event into a signal of event pattern values, attaching the handler on a sequencer.</summary>
    /// <param name="addHandler">The action that subscribes the event handler.</param>
    /// <param name="removeHandler">The action that unsubscribes the event handler.</param>
    /// <param name="scheduler">The sequencer that attaches and detaches the handler, or <see langword="null"/> to use the subscribing thread.</param>
    /// <returns>A signal that emits event patterns for each raised event.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="addHandler"/> or <paramref name="removeHandler"/> is <see langword="null"/>.</exception>
    public static IObservable<EventPattern<EventArgs>> FromEventPattern(
        Action<EventHandler> addHandler,
        Action<EventHandler> removeHandler,
        ISequencer? scheduler)
    {
        ArgumentExceptionHelper.ThrowIfNull(addHandler);

        ArgumentExceptionHelper.ThrowIfNull(removeHandler);

        return new FromEventPatternSignal<EventHandler, EventArgs>(addHandler, removeHandler, scheduler);
    }

    /// <summary>Converts an event into a signal of event pattern values.</summary>
    /// <typeparam name="TEventArgs">The type of the event arguments.</typeparam>
    /// <param name="addHandler">The action that subscribes the event handler.</param>
    /// <param name="removeHandler">The action that unsubscribes the event handler.</param>
    /// <returns>A signal that emits an event pattern for each raised event.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<EventPattern<TEventArgs>> FromEventPattern<TEventArgs>(
        Action<EventHandler<TEventArgs>> addHandler,
        Action<EventHandler<TEventArgs>> removeHandler)
        where TEventArgs : EventArgs =>
        FromEventPattern(addHandler, removeHandler, null);

    /// <summary>Converts an event into a signal of event pattern values, attaching the handler on a sequencer.</summary>
    /// <typeparam name="TEventArgs">The type of the event arguments.</typeparam>
    /// <param name="addHandler">The action that subscribes the event handler.</param>
    /// <param name="removeHandler">The action that unsubscribes the event handler.</param>
    /// <param name="scheduler">The sequencer that attaches and detaches the handler, or <see langword="null"/> to use the subscribing thread.</param>
    /// <returns>A signal that emits event patterns for each raised event.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="addHandler"/> or <paramref name="removeHandler"/> is <see langword="null"/>.</exception>
    public static IObservable<EventPattern<TEventArgs>> FromEventPattern<TEventArgs>(
        Action<EventHandler<TEventArgs>> addHandler,
        Action<EventHandler<TEventArgs>> removeHandler,
        ISequencer? scheduler)
        where TEventArgs : EventArgs
    {
        ArgumentExceptionHelper.ThrowIfNull(addHandler);

        ArgumentExceptionHelper.ThrowIfNull(removeHandler);

        return new FromEventPatternSignal<EventHandler<TEventArgs>, TEventArgs>(addHandler, removeHandler, scheduler);
    }

    /// <summary>Creates a signal from an event add/remove pair.</summary>
    /// <typeparam name="TEventHandler">The delegate type used by the event.</typeparam>
    /// <typeparam name="TEventArgs">The event argument type.</typeparam>
    /// <param name="addHandler">The action that attaches the generated event handler.</param>
    /// <param name="removeHandler">The action that detaches the generated event handler.</param>
    /// <returns>A signal that emits event patterns for each raised event.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="addHandler"/> or <paramref name="removeHandler"/> is <see langword="null"/>.</exception>
    /// <exception cref="NotSupportedException"><typeparamref name="TEventHandler"/> is not a supported event delegate type.</exception>
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Design",
        "SST2307:Generic method type parameters should be inferable from the parameters",
        Justification = "The event argument type appears only in the return type.")]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<EventPattern<TEventArgs>> FromEventPattern<TEventHandler, TEventArgs>(
        Action<TEventHandler> addHandler,
        Action<TEventHandler> removeHandler)
        where TEventHandler : Delegate
        where TEventArgs : EventArgs =>
        FromEventPattern<TEventHandler, TEventArgs>(addHandler, removeHandler, null);

    /// <summary>Creates a signal from an event add/remove pair, attaching the handler on a sequencer.</summary>
    /// <typeparam name="TEventHandler">The delegate type used by the event.</typeparam>
    /// <typeparam name="TEventArgs">The event argument type.</typeparam>
    /// <param name="addHandler">The action that attaches the generated event handler.</param>
    /// <param name="removeHandler">The action that detaches the generated event handler.</param>
    /// <param name="scheduler">The sequencer that attaches and detaches the handler, or <see langword="null"/> to use the subscribing thread.</param>
    /// <returns>A signal that emits event patterns for each raised event.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="addHandler"/> or <paramref name="removeHandler"/> is <see langword="null"/>.</exception>
    /// <exception cref="NotSupportedException"><typeparamref name="TEventHandler"/> is not a supported event delegate type.</exception>
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Design",
        "SST2307:Generic method type parameters should be inferable from the parameters",
        Justification = "The event argument type appears only in the return type.")]
    public static IObservable<EventPattern<TEventArgs>> FromEventPattern<TEventHandler, TEventArgs>(
        Action<TEventHandler> addHandler,
        Action<TEventHandler> removeHandler,
        ISequencer? scheduler)
        where TEventHandler : Delegate
        where TEventArgs : EventArgs
    {
        ArgumentExceptionHelper.ThrowIfNull(addHandler);

        ArgumentExceptionHelper.ThrowIfNull(removeHandler);

        return new FromEventPatternSignal<TEventHandler, TEventArgs>(addHandler, removeHandler, scheduler);
    }

    /// <summary>Converts an event using an explicit handler conversion.</summary>
    /// <typeparam name="TEventHandler">The delegate type used by the event.</typeparam>
    /// <typeparam name="TEventArgs">The event argument type.</typeparam>
    /// <param name="conversion">Converts the notification callback into the event's handler type.</param>
    /// <param name="addHandler">The action that attaches the converted event handler.</param>
    /// <param name="removeHandler">The action that detaches the same converted event handler.</param>
    /// <returns>A signal that emits event patterns when the converted handler invokes its callback.</returns>
    /// <exception cref="ArgumentNullException">A callback argument is <see langword="null"/>.</exception>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<EventPattern<TEventArgs>> FromEventPattern<TEventHandler, TEventArgs>(
        Func<EventHandler<TEventArgs>, TEventHandler> conversion,
        Action<TEventHandler> addHandler,
        Action<TEventHandler> removeHandler)
        where TEventHandler : Delegate
        where TEventArgs : EventArgs =>
        FromEventPattern(conversion, addHandler, removeHandler, null);

    /// <summary>Converts an event using an explicit handler conversion, attaching the handler on a sequencer.</summary>
    /// <typeparam name="TEventHandler">The delegate type used by the event.</typeparam>
    /// <typeparam name="TEventArgs">The event argument type.</typeparam>
    /// <param name="conversion">Converts the notification callback into the event's handler type.</param>
    /// <param name="addHandler">The action that attaches the converted event handler.</param>
    /// <param name="removeHandler">The action that detaches the same converted event handler.</param>
    /// <param name="scheduler">The sequencer that attaches and detaches the handler, or <see langword="null"/> to use the subscribing thread.</param>
    /// <returns>A signal that emits event patterns when the converted handler invokes its callback.</returns>
    /// <exception cref="ArgumentNullException">A callback argument is <see langword="null"/>.</exception>
    public static IObservable<EventPattern<TEventArgs>> FromEventPattern<TEventHandler, TEventArgs>(
        Func<EventHandler<TEventArgs>, TEventHandler> conversion,
        Action<TEventHandler> addHandler,
        Action<TEventHandler> removeHandler,
        ISequencer? scheduler)
        where TEventHandler : Delegate
        where TEventArgs : EventArgs
    {
        ArgumentExceptionHelper.ThrowIfNull(conversion);
        ArgumentExceptionHelper.ThrowIfNull(addHandler);
        ArgumentExceptionHelper.ThrowIfNull(removeHandler);

        return new FromEventConversionSignal<TEventHandler, EventHandler<TEventArgs>, EventPattern<TEventArgs>>(
            conversion,
            addHandler,
            removeHandler,
            static observer => (sender, args) => observer.OnNext(new(sender, args)),
            scheduler);
    }

    /// <summary>Converts an event using an explicit handler conversion, keeping the sender's static type.</summary>
    /// <typeparam name="TEventHandler">The delegate type used by the event.</typeparam>
    /// <typeparam name="TSender">The event sender type.</typeparam>
    /// <typeparam name="TEventArgs">The event argument type.</typeparam>
    /// <param name="conversion">Converts the notification callback into the event's handler type.</param>
    /// <param name="addHandler">The action that attaches the converted event handler.</param>
    /// <param name="removeHandler">The action that detaches the same converted event handler.</param>
    /// <returns>A signal that emits typed-sender event patterns when the converted handler invokes its callback.</returns>
    /// <exception cref="ArgumentNullException">A callback argument is <see langword="null"/>.</exception>
    /// <exception cref="InvalidCastException">A raised event supplied a sender that is not a <typeparamref name="TSender"/>.</exception>
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Design",
        "SST2307:Generic method type parameters should be inferable from the parameters",
        Justification = "The sender type appears only in the return type.")]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<EventPattern<TSender, TEventArgs>> FromEventPattern<TEventHandler, TSender, TEventArgs>(
        Func<EventHandler<TEventArgs>, TEventHandler> conversion,
        Action<TEventHandler> addHandler,
        Action<TEventHandler> removeHandler)
        where TEventHandler : Delegate
        where TEventArgs : EventArgs =>
        FromEventPattern<TEventHandler, TSender, TEventArgs>(conversion, addHandler, removeHandler, null);

    /// <summary>Converts an event using an explicit handler conversion, keeping the sender's static type.</summary>
    /// <typeparam name="TEventHandler">The delegate type used by the event.</typeparam>
    /// <typeparam name="TSender">The event sender type.</typeparam>
    /// <typeparam name="TEventArgs">The event argument type.</typeparam>
    /// <param name="conversion">Converts the notification callback into the event's handler type.</param>
    /// <param name="addHandler">The action that attaches the converted event handler.</param>
    /// <param name="removeHandler">The action that detaches the same converted event handler.</param>
    /// <param name="scheduler">The sequencer that attaches and detaches the handler, or <see langword="null"/> to use the subscribing thread.</param>
    /// <returns>A signal that emits typed-sender event patterns when the converted handler invokes its callback.</returns>
    /// <exception cref="ArgumentNullException">A callback argument is <see langword="null"/>.</exception>
    /// <exception cref="InvalidCastException">A raised event supplied a sender that is not a <typeparamref name="TSender"/>.</exception>
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Design",
        "SST2307:Generic method type parameters should be inferable from the parameters",
        Justification = "The sender type appears only in the return type.")]
    public static IObservable<EventPattern<TSender, TEventArgs>> FromEventPattern<TEventHandler, TSender, TEventArgs>(
        Func<EventHandler<TEventArgs>, TEventHandler> conversion,
        Action<TEventHandler> addHandler,
        Action<TEventHandler> removeHandler,
        ISequencer? scheduler)
        where TEventHandler : Delegate
        where TEventArgs : EventArgs
    {
        ArgumentExceptionHelper.ThrowIfNull(conversion);
        ArgumentExceptionHelper.ThrowIfNull(addHandler);
        ArgumentExceptionHelper.ThrowIfNull(removeHandler);

        return new FromEventConversionSignal<TEventHandler, EventHandler<TEventArgs>, EventPattern<TSender, TEventArgs>>(
            conversion,
            addHandler,
            removeHandler,
            static observer => (sender, args) => observer.OnNext(new((TSender)sender!, args)),
            scheduler);
    }

    /// <summary>Converts an event that carries only its argument value into a signal of those values.</summary>
    /// <typeparam name="TEventArgs">The event argument type.</typeparam>
    /// <param name="addHandler">The action that attaches the generated callback.</param>
    /// <param name="removeHandler">The action that detaches the same generated callback.</param>
    /// <returns>A signal that emits the argument of each raised event.</returns>
    /// <exception cref="ArgumentNullException">A callback argument is <see langword="null"/>.</exception>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<TEventArgs> FromEvent<TEventArgs>(
        Action<Action<TEventArgs>> addHandler,
        Action<Action<TEventArgs>> removeHandler) =>
        FromEvent<Action<TEventArgs>, TEventArgs>(static callback => callback, addHandler, removeHandler);

    /// <summary>Converts an event using an explicit handler conversion into a signal of argument values.</summary>
    /// <typeparam name="TEventHandler">The delegate type used by the event.</typeparam>
    /// <typeparam name="TEventArgs">The event argument type.</typeparam>
    /// <param name="conversion">Converts the notification callback into the event's handler type.</param>
    /// <param name="addHandler">The action that attaches the converted event handler.</param>
    /// <param name="removeHandler">The action that detaches the same converted event handler.</param>
    /// <returns>A signal that emits the argument the converted handler passes to its callback.</returns>
    /// <exception cref="ArgumentNullException">A callback argument is <see langword="null"/>.</exception>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<TEventArgs> FromEvent<TEventHandler, TEventArgs>(
        Func<Action<TEventArgs>, TEventHandler> conversion,
        Action<TEventHandler> addHandler,
        Action<TEventHandler> removeHandler)
        where TEventHandler : Delegate =>
        FromEvent(conversion, addHandler, removeHandler, null);

    /// <summary>Converts an event using an explicit handler conversion, attaching the handler on a sequencer.</summary>
    /// <typeparam name="TEventHandler">The delegate type used by the event.</typeparam>
    /// <typeparam name="TEventArgs">The event argument type.</typeparam>
    /// <param name="conversion">Converts the notification callback into the event's handler type.</param>
    /// <param name="addHandler">The action that attaches the converted event handler.</param>
    /// <param name="removeHandler">The action that detaches the same converted event handler.</param>
    /// <param name="scheduler">The sequencer that attaches and detaches the handler, or <see langword="null"/> to use the subscribing thread.</param>
    /// <returns>A signal that emits the argument the converted handler passes to its callback.</returns>
    /// <exception cref="ArgumentNullException">A callback argument is <see langword="null"/>.</exception>
    public static IObservable<TEventArgs> FromEvent<TEventHandler, TEventArgs>(
        Func<Action<TEventArgs>, TEventHandler> conversion,
        Action<TEventHandler> addHandler,
        Action<TEventHandler> removeHandler,
        ISequencer? scheduler)
        where TEventHandler : Delegate
    {
        ArgumentExceptionHelper.ThrowIfNull(conversion);
        ArgumentExceptionHelper.ThrowIfNull(addHandler);
        ArgumentExceptionHelper.ThrowIfNull(removeHandler);

        return new FromEventConversionSignal<TEventHandler, Action<TEventArgs>, TEventArgs>(
            conversion,
            addHandler,
            removeHandler,
            static observer => observer.OnNext,
            scheduler);
    }

    /// <summary>Creates a signal from an enumerable sequence.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="values">The values to emit.</param>
    /// <returns>A signal that emits each value in order and completes.</returns>
    public static IObservable<T> FromEnumerable<T>(IEnumerable<T> values)
    {
        ArgumentExceptionHelper.ThrowIfNull(values);

        return new FromEnumerableSignal<T>(values);
    }

    /// <summary>Creates a signal from an enumerable sequence and stops enumeration when the token is cancelled.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="values">The values to emit.</param>
    /// <param name="cancellationToken">The token that stops enumeration.</param>
    /// <returns>A signal that emits each value in order and completes.</returns>
    public static IObservable<T> FromEnumerable<T>(IEnumerable<T> values, CancellationToken cancellationToken)
    {
        ArgumentExceptionHelper.ThrowIfNull(values);

        return cancellationToken.CanBeCanceled
            ? new FromEnumerableSignal<T>(values, cancellationToken)
            : new FromEnumerableSignal<T>(values);
    }

    /// <summary>Creates a signal from a task instance.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="task">The task to convert.</param>
    /// <returns>A signal that emits the task result and completes, or fails with the task error.</returns>
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Concurrency",
        "PSH1315:A blocking wait on an awaitable that may not be done",
        Justification = "The result is read only once the task status is RanToCompletion.")]
    public static IObservable<T> FromTask<T>(Task<T> task)
    {
        ArgumentExceptionHelper.ThrowIfNull(task);

        if (task.Status == TaskStatus.RanToCompletion)
        {
            return new ImmediateReturnSignal<T>(task.Result);
        }

        if (task.IsCanceled)
        {
            return new ImmediateThrowSignal<T>(new TaskCanceledException(task));
        }

        return task.IsFaulted
            ? new ImmediateThrowSignal<T>(task.Exception!.InnerException!)
            : new TaskInstanceSignal<T>(task);
    }

    /// <summary>Creates a signal by invoking an asynchronous factory at subscription time.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="taskFactory">The factory that creates the task.</param>
    /// <returns>A signal that emits the task result and completes.</returns>
    public static IObservable<T> FromAsync<T>(Func<Task<T>> taskFactory)
    {
        ArgumentExceptionHelper.ThrowIfNull(taskFactory);

        return new FromAsyncSignal<T>(_ => taskFactory());
    }

    /// <summary>Creates a signal by invoking an asynchronous factory at subscription time.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="taskFactory">The factory that creates the task.</param>
    /// <returns>A signal that emits the task result and completes, cancelling the task when the subscription ends.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<T> FromAsync<T>(Func<CancellationToken, Task<T>> taskFactory) =>
        new FromAsyncSignal<T>(taskFactory);

    /// <summary>Creates a signal by invoking an asynchronous factory at subscription time.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="taskFactory">The factory that creates the task.</param>
    /// <param name="cancellationToken">The external token that cancels the task.</param>
    /// <returns>A signal that emits the task result and completes.</returns>
    public static IObservable<T> FromAsync<T>(
        Func<CancellationToken, Task<T>> taskFactory,
        CancellationToken cancellationToken)
    {
        ArgumentExceptionHelper.ThrowIfNull(taskFactory);

        return new FromAsyncExternalCancellationSignal<T>(taskFactory, cancellationToken);
    }

    /// <summary>Fails the sequence when no value arrives within the timeout; each value restarts the clock.</summary>
    /// <typeparam name="T">The source value type.</typeparam>
    /// <param name="source">The source sequence.</param>
    /// <param name="dueTime">The timeout duration.</param>
    /// <returns>A sequence that errors with <see cref="TimeoutException"/> when the timeout elapses first.</returns>
    public static IObservable<T> Expire<T>(IObservable<T> source, TimeSpan dueTime)
    {
        ArgumentExceptionHelper.ThrowIfNull(source);

        return new ExpireSignal<T>(source, dueTime, ThreadPoolSequencer.Instance);
    }

    /// <summary>Fails the sequence on the sequencer when no value arrives within the timeout; each value restarts the clock.</summary>
    /// <typeparam name="T">The source value type.</typeparam>
    /// <param name="source">The source sequence.</param>
    /// <param name="dueTime">The timeout duration.</param>
    /// <param name="scheduler">The sequencer used to schedule the timeout.</param>
    /// <returns>A sequence that errors with <see cref="TimeoutException"/> when the timeout elapses first.</returns>
    public static IObservable<T> Expire<T>(IObservable<T> source, TimeSpan dueTime, ISequencer? scheduler)
    {
        ArgumentExceptionHelper.ThrowIfNull(source);

        scheduler ??= ThreadPoolSequencer.Instance;
        return new ExpireSignal<T>(source, dueTime, scheduler);
    }

    /// <summary>Runs a function on the default sequencer and emits its result.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="function">The function to run.</param>
    /// <returns>A signal that emits the function result and completes.</returns>
    public static IObservable<T> Start<T>(Func<T> function)
    {
        ArgumentExceptionHelper.ThrowIfNull(function);

        return new StartSignal<T>(function, Sequencer.Default);
    }

    /// <summary>Runs a function on the supplied scheduler and emits its result.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="function">The function to run.</param>
    /// <param name="scheduler">The scheduler the function runs on.</param>
    /// <returns>A signal that emits the function result and completes.</returns>
    public static IObservable<T> Start<T>(Func<T> function, ISequencer scheduler)
    {
        ArgumentExceptionHelper.ThrowIfNull(function);

        ArgumentExceptionHelper.ThrowIfNull(scheduler);

        return new StartSignal<T>(function, scheduler);
    }

    /// <summary>Runs an action on the default sequencer and emits <see cref="RxVoid.Default"/> when it completes.</summary>
    /// <param name="action">The action to run.</param>
    /// <returns>A signal that emits the unit value and completes.</returns>
    public static IObservable<RxVoid> Start(Action action)
    {
        ArgumentExceptionHelper.ThrowIfNull(action);

        return new StartSignal(action, Sequencer.Default);
    }

    /// <summary>Runs an action on the supplied scheduler and emits <see cref="RxVoid.Default"/> when it completes.</summary>
    /// <param name="action">The action to run.</param>
    /// <param name="scheduler">The scheduler the action runs on.</param>
    /// <returns>A signal that emits the unit value and completes.</returns>
    public static IObservable<RxVoid> Start(Action action, ISequencer scheduler)
    {
        ArgumentExceptionHelper.ThrowIfNull(action);

        ArgumentExceptionHelper.ThrowIfNull(scheduler);

        return new StartSignal(action, scheduler);
    }

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER || NET5_0_OR_GREATER
    /// <summary>Creates a signal from an async enumerable sequence and cancels enumeration when disposed.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="values">The values to emit.</param>
    /// <returns>A signal that emits each value in order and completes.</returns>
    public static IObservable<T> FromAsyncEnumerable<T>(IAsyncEnumerable<T> values)
    {
        ArgumentExceptionHelper.ThrowIfNull(values);

        return new AsyncEnumerableSignal<T>(values, CancellationToken.None);
    }

    /// <summary>Creates a signal from an async enumerable sequence and cancels enumeration when disposed.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="values">The values to emit.</param>
    /// <param name="cancellationToken">The token that stops enumeration.</param>
    /// <returns>A signal that emits each value in order and completes.</returns>
    public static IObservable<T> FromAsyncEnumerable<T>(IAsyncEnumerable<T> values, CancellationToken cancellationToken)
    {
        ArgumentExceptionHelper.ThrowIfNull(values);

        return new AsyncEnumerableSignal<T>(values, cancellationToken);
    }

#endif

    /// <summary>Emits a single zero tick after the due time.</summary>
    /// <param name="dueTime">The relative time after which to emit the tick.</param>
    /// <returns>A signal that emits 0 after <paramref name="dueTime"/> and completes.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<long> After(TimeSpan dueTime) =>
        new AfterSignal(dueTime, ThreadPoolSequencer.Instance);

    /// <summary>Emits a single zero tick after the due time.</summary>
    /// <param name="dueTime">The relative time after which to emit the tick.</param>
    /// <param name="scheduler">The scheduler the tick is emitted on.</param>
    /// <returns>A signal that emits 0 after <paramref name="dueTime"/> and completes.</returns>
    public static IObservable<long> After(TimeSpan dueTime, ISequencer scheduler)
    {
        ArgumentExceptionHelper.ThrowIfNull(scheduler);

        return new AfterSignal(dueTime, scheduler);
    }

    /// <summary>Emits a single zero tick at the specified absolute due time.</summary>
    /// <param name="dueTime">The absolute time at which to emit the tick.</param>
    /// <returns>A signal that emits 0 at <paramref name="dueTime"/> and completes.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<long> After(DateTimeOffset dueTime) =>
        new AfterSignal(Sequencer.Normalize(dueTime - ThreadPoolSequencer.Instance.Now), ThreadPoolSequencer.Instance);

    /// <summary>Emits a single zero tick at the specified absolute due time.</summary>
    /// <param name="dueTime">The absolute time at which to emit the tick.</param>
    /// <param name="scheduler">The scheduler the tick is emitted on.</param>
    /// <returns>A signal that emits 0 at <paramref name="dueTime"/> and completes.</returns>
    public static IObservable<long> After(DateTimeOffset dueTime, ISequencer scheduler)
    {
        ArgumentExceptionHelper.ThrowIfNull(scheduler);

        return new AfterSignal(Sequencer.Normalize(dueTime - scheduler.Now), scheduler);
    }

    /// <summary>Emits first after <paramref name="dueTime"/> and then at <paramref name="period"/>.</summary>
    /// <param name="dueTime">The relative time before the first tick.</param>
    /// <param name="period">The period between subsequent ticks.</param>
    /// <returns>A signal that emits increasing ticks, the first after <paramref name="dueTime"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<long> After(TimeSpan dueTime, TimeSpan period) =>
        new AfterSignal(dueTime, period, ThreadPoolSequencer.Instance);

    /// <summary>Emits first after <paramref name="dueTime"/> and then at <paramref name="period"/>.</summary>
    /// <param name="dueTime">The relative time before the first tick.</param>
    /// <param name="period">The period between subsequent ticks.</param>
    /// <param name="scheduler">The scheduler the ticks are emitted on.</param>
    /// <returns>A signal that emits increasing ticks, the first after <paramref name="dueTime"/>.</returns>
    public static IObservable<long> After(TimeSpan dueTime, TimeSpan period, ISequencer scheduler)
    {
        ArgumentExceptionHelper.ThrowIfNull(scheduler);

        return new AfterSignal(dueTime, period, scheduler);
    }

    /// <summary>Emits monotonically increasing ticks at the specified period.</summary>
    /// <param name="period">The period between ticks.</param>
    /// <returns>A signal that emits increasing ticks every <paramref name="period"/>.</returns>
    public static IObservable<long> Every(TimeSpan period)
    {
        ArgumentOutOfRangeExceptionHelper.ThrowIfLessThan(period, TimeSpan.Zero);

        return new EverySignal(period, ThreadPoolSequencer.Instance);
    }

    /// <summary>Emits monotonically increasing ticks at the specified period.</summary>
    /// <param name="period">The period between ticks.</param>
    /// <param name="scheduler">The scheduler the ticks are emitted on.</param>
    /// <returns>A signal that emits increasing ticks every <paramref name="period"/>.</returns>
    public static IObservable<long> Every(TimeSpan period, ISequencer scheduler)
    {
        ArgumentOutOfRangeExceptionHelper.ThrowIfLessThan(period, TimeSpan.Zero);

        ArgumentExceptionHelper.ThrowIfNull(scheduler);

        return new EverySignal(period, scheduler);
    }

    /// <summary>Concatenates the supplied signals.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="sources">The signals to concatenate.</param>
    /// <returns>A signal that subscribes to each source after the previous one completes.</returns>
    public static IObservable<T> Chain<T>(params IObservable<T>[] sources)
    {
        var validated = ValidateSources(sources);
        var rangeConcat = TryCreateRangeConcat(validated);
        return rangeConcat is null ? new ChainSignal<T>(validated) : (IObservable<T>)(object)rangeConcat;
    }

    /// <summary>Merges the supplied signals.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="sources">The signals to merge.</param>
    /// <returns>A signal that forwards values from every source.</returns>
    public static IObservable<T> Blend<T>(params IObservable<T>[] sources)
    {
        var validated = ValidateSources(sources);
        var rangeConcat = TryCreateRangeConcat(validated);
        return rangeConcat is null ? new EnumerableBlendSignal<T>(validated) : (IObservable<T>)(object)rangeConcat;
    }

    /// <summary>Races the supplied signals and mirrors the first one to produce a value or terminal signal.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="sources">The signals to race.</param>
    /// <returns>A signal that mirrors the first source to respond.</returns>
    public static IObservable<T> Race<T>(params IObservable<T>[] sources)
    {
        var validated = ValidateSources(sources);
        return validated.Length > 0 && validated[0] is RangeSignal ? validated[0] : new RaceSignal<T>(validated);
    }

    /// <summary>Pairs values from two signals by position and emits the combined result.</summary>
    /// <typeparam name="TLeft">The type of the left signal values.</typeparam>
    /// <typeparam name="TRight">The type of the right signal values.</typeparam>
    /// <typeparam name="TResult">The type of the result.</typeparam>
    /// <param name="left">The left signal.</param>
    /// <param name="right">The right signal.</param>
    /// <param name="selector">The function that combines the paired values.</param>
    /// <returns>A signal that emits one combined result per pair of values.</returns>
    public static IObservable<TResult> Pair<TLeft, TRight, TResult>(
        IObservable<TLeft> left,
        IObservable<TRight> right,
        Func<TLeft, TRight, TResult> selector) =>
        BinaryCoordinatorHelper.ValidateAndTryMatchRanges(left, right, selector, out var ranges)
            ? new RangeZipSignal<TResult>(ranges.Left, ranges.Right, ranges.Selector)
            : new PairSignal<TLeft, TRight, TResult>(left, right, selector);

    /// <summary>Combines the latest values from two signals.</summary>
    /// <typeparam name="TLeft">The type of the left signal values.</typeparam>
    /// <typeparam name="TRight">The type of the right signal values.</typeparam>
    /// <typeparam name="TResult">The type of the result.</typeparam>
    /// <param name="left">The left signal.</param>
    /// <param name="right">The right signal.</param>
    /// <param name="selector">The function that combines the latest values.</param>
    /// <returns>A signal that emits a combined result whenever either side produces a value.</returns>
    public static IObservable<TResult> SyncLatest<TLeft, TRight, TResult>(
        IObservable<TLeft> left,
        IObservable<TRight> right,
        Func<TLeft, TRight, TResult> selector) =>
        BinaryCoordinatorHelper.ValidateAndTryMatchRanges(left, right, selector, out var ranges)
            ? new RangeSyncLatestSignal<TResult>(ranges.Left, ranges.Right, ranges.Selector)
            : new SyncLatestSignal<TLeft, TRight, TResult>(left, right, selector);

    /// <summary>Waits for both signals to complete and emits one result from their last values.</summary>
    /// <typeparam name="TLeft">The type of the left signal values.</typeparam>
    /// <typeparam name="TRight">The type of the right signal values.</typeparam>
    /// <typeparam name="TResult">The type of the result.</typeparam>
    /// <param name="left">The left signal.</param>
    /// <param name="right">The right signal.</param>
    /// <param name="selector">The function that combines the last values.</param>
    /// <returns>A signal that emits one combined result once both sources complete.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IObservable<TResult> ForkJoin<TLeft, TRight, TResult>(
        IObservable<TLeft> left,
        IObservable<TRight> right,
        Func<TLeft, TRight, TResult> selector) =>
        ForkJoinSignal<TLeft, TRight, TResult>.Create(left, right, selector);

    /// <summary>Validates source arrays supplied to params-based factories.</summary>
    /// <typeparam name="T">The source value type.</typeparam>
    /// <param name="sources">The source array.</param>
    /// <returns>The validated source array.</returns>
    private static IObservable<T>[] ValidateSources<T>(IObservable<T>[] sources)
    {
        ArgumentExceptionHelper.ThrowIfNull(sources);

        for (var i = 0; i < sources.Length; i++)
        {
            ArgumentExceptionHelper.ThrowIfNull(sources[i]);
        }

        return sources;
    }

    /// <summary>Creates a range concat signal when every source is a synchronous integer range.</summary>
    /// <typeparam name="T">The source value type.</typeparam>
    /// <param name="sources">The validated sources.</param>
    /// <returns>A range concat signal, or <see langword="null"/> when the fast path is not applicable.</returns>
    private static RangeConcatSignal? TryCreateRangeConcat<T>(IObservable<T>[] sources)
    {
        if (typeof(T) != typeof(int) || sources.Length == 0)
        {
            return null;
        }

        var ranges = new RangeSignal[sources.Length];
        for (var i = 0; i < sources.Length; i++)
        {
            if (sources[i] is not RangeSignal range)
            {
                return null;
            }

            ranges[i] = range;
        }

        return new(ranges);
    }

    /// <summary>Validates that the sequence can emit the requested range of integers.</summary>
    /// <param name="start">The first value.</param>
    /// <param name="count">The number of values.</param>
    /// <exception cref="ArgumentOutOfRangeException">The values would wrap past <see cref="int.MaxValue"/>.</exception>
    private static void ValidateRange(int start, int count)
    {
        ArgumentOutOfRangeExceptionHelper.ThrowIfNegative(count);

        // Widen the sum so the check sees an out-of-range last value before it can wrap.
        if ((long)start + count - 1 > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(count));
        }
    }
}
