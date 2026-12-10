// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Globalization;
using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>
/// Fuzz table entries for the public subjects and witnesses. A subject is fed from the primary source and fuzzed as a
/// signal; a witness is placed between the source and the fuzzed observer inside a raw signal that adds no guard of
/// its own, so any rule the witness breaks reaches the check.
/// </summary>
public partial class SignalOperatorMixinsTests
{
    /// <summary>For any script, the throwing witness ignores values and completion, and rethrows exactly the error it receives.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ThrowWitnessRethrowsOnlyTheErrorForAnyScript() =>
        await Assert.That(static () => Gen.Int.Array[0, FuzzDisposeLimit].Select(Gen.Bool).Sample(static (values, fail) =>
        {
            var witness = ThrowWitness<int>.Instance;
            foreach (var value in values)
            {
                witness.OnNext(value);
            }

            if (!fail)
            {
                witness.OnCompleted();
                return true;
            }

            InvalidOperationException error = new("Fuzzed");
            try
            {
                witness.OnError(error);
                return false;
            }
            catch (InvalidOperationException caught)
            {
                return ReferenceEquals(caught, error);
            }
        })).ThrowsNothing();

    /// <summary>Lists the subjects and witnesses under fuzz.</summary>
    /// <returns>The named operators.</returns>
    private static FuzzOperator[] SubjectAndWitnessFuzzOperators() =>
    [
        new("async signal", static (a, _, _) => Feed(a, new AsyncSignal<int>())),
        new("behavior signal", static (a, _, _) => Feed(a, new BehaviorSignal<int>(FuzzFill))),
        new("serialized signal", static (a, _, _) => Feed(a, new SerializedSignal<int>())),
        new("delayable notification signal", static (a, _, _) => Feed(a, new DelayableNotificationSignal<int>(static () => false, static values => values))),
        new("anonymous signal", static (a, _, _) => new AnonymousSignal<int>(a.Subscribe)),
        new("read only state", static (a, _, _) => new ReadOnlyState<int>(a, FuzzFill)),
        new("current value signal", static (a, _, _) => CurrentValueOf(a)),
        new("forwarding witness", static (a, _, _) => new AnonymousSignal<int>(o => a.Subscribe(new ForwardingWitness<int>(o)))),
        new("callback witness", static (a, _, _) => new AnonymousSignal<int>(o => a.Subscribe(new CallbackWitness<int>(o.OnNext, o.OnError, _ => o.OnCompleted())))),
        new("append delegate witness", static (a, _, _) => new AnonymousSignal<int>(o => a.Subscribe(new AppendDelegateWitness<int>(o.OnNext, o.OnError, o.OnCompleted, FuzzFill)))),
        new("stateful witness", static (a, _, _) => new AnonymousSignal<int>(o => a.Subscribe(StatefulTo(o)))),
        new("keep not null witness", static (a, _, _) => new AnonymousSignal<int>(o => a.Map(NullOnEven).Subscribe(new KeepNotNullWitness<string>(LengthsTo(o))))),
        new("command results", static (a, _, _) => CommandResultsOf(a)),
    ];

    /// <summary>
    /// Lists the building blocks reached only through a particular argument shape: a live cancellation token, a boxed
    /// source, events, task signals, and the public witnesses and signals the library itself does not create.
    /// </summary>
    /// <returns>The named operators.</returns>
    private static FuzzOperator[] BuildingBlockFuzzOperators() =>
    [
        new("take until token cancelled later", static (a, _, c) => a.TakeUntil(CancelledAfterDelay(c))),
        new("cast boxed source", static (a, _, _) => Boxed(a).Cast<int>()),
        new("priority semaphore signal", static (a, _, c) => Feed(a, new PrioritySemaphoreSignal<int>(1, c))),
        new("to read only state", static (a, _, _) => a.ToReadOnlyState(FuzzFill, static v => v + 1)),
        new("group by until", static (a, b, _) => a.GroupByUntil(static v => v % FuzzCount, _ => b).FlatMap(static group => group)),
        new("emit false", static (_, _, _) => Signal.Emit(false).Map(static f => f ? 1 : 0)),
        new("int32 signal", static (_, _, _) => new ImmutableReturnInt32Signal(FuzzFill)),
        new("cached int32 signals", static (_, _, _) => ImmutableReturnInt32Signal.GetInt32Signals(FuzzCount)),
        new("task signal", static (_, _, _) => Signal.FromTask(static _ => Task.FromResult(FuzzFill))),
        new("pending task signal", static (_, _, _) => Signal.FromTask(static _ => PendingTask())),
        new("pending from async", static (_, _, _) => Signal.FromAsync(static _ => PendingTask())),
        new("pending from async with external token", static (_, _, _) => Signal.FromAsync(static _ => PendingTask(), new CancellationTokenSource().Token)),
        new("delay subscription absolute", static (a, _, _) => a.DelaySubscription(TimeProvider.System.GetUtcNow().AddHours(1))),
        new("delay absolute", static (a, _, _) => a.Delay(TimeProvider.System.GetUtcNow().AddHours(1))),
        new("event pattern", static (a, _, _) => EventsFrom(a)),
        new("event conversion", static (a, _, _) => ActionEventsFrom(a)),
        new("typed sender event pattern", static (a, _, _) => TypedEventsFrom(a)),
        new("group by signal factory", static (a, _, _) => GroupBySignal.Create(a, static v => v % FuzzCount).FlatMap(static group => group)),
        new("silent", static (a, _, _) => a.TakeUntil(Signal.Silent<int>())),
        new("scheduled signal factory", static (a, _, c) => Feed(a, Signal.Scheduled<int>(c))),
        new("scheduled signal factory with default", static (a, _, c) => Feed(a, Signal.Scheduled(c, Witness.Create<int>(static _ => { }, static _ => { }, static () => { })))),
        new("serialized signal factory", static (a, _, _) => Feed(a, Signal.Serialized<int>())),
        new("serialized signal factory over a signal", static (a, _, _) => Feed(a, Signal.Serialized(new Signal<int>()))),
        new("delayable signal factory", static (a, _, _) => Feed(a, Signal.Delayable<int>(static () => false, static list => list.Distinct()))),
        new("recover sequence", static (a, b, _) => new[] { a, b }.Recover()),
        new("recover typed", static (a, b, _) => a.Recover<int, InvalidOperationException>(_ => b)),
        new("on cleanup", static (a, _, _) => a.OnCleanup(static () => { })),
        new("silent with witness", static (a, _, _) => a.TakeUntil(Signal.Silent(FuzzFill))),
        new("buffer each witness", static (a, _, _) => new AnonymousSignal<int>(o => SubscribeBufferEach(a, o))),
        new("delegate witness", static (a, _, _) => new AnonymousSignal<int>(o => a.Subscribe(new DelegateWitness<int>(o.OnNext, o.OnError, o.OnCompleted)))),
        new("faulted task to signal", static (_, _, _) => Task.FromException<int>(new InvalidOperationException("Fuzzed")).ToSignal()),
        new("cancelled task to signal", static (_, _, _) => Task.FromCanceled<int>(CancelledToken).ToSignal()),
        new("pending task to signal", static (_, _, _) => new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously).Task.ToSignal()),
    ];

    /// <summary>Subscribes a subject to a source and returns the subject.</summary>
    /// <param name="source">The source that feeds the subject.</param>
    /// <param name="subject">The subject under fuzz.</param>
    /// <returns>The subject, as a signal.</returns>
    private static IObservable<int> Feed(IObservable<int> source, IObserver<int> subject)
    {
        _ = source.Subscribe(subject);
        return (IObservable<int>)subject;
    }

    /// <summary>Builds a current-value signal whose value is the latest one the source sent.</summary>
    /// <param name="source">The source whose values change the current value.</param>
    /// <returns>The current-value signal.</returns>
    private static CurrentValueSignal<int> CurrentValueOf(IObservable<int> source)
    {
        StrongBox<int> latest = new(FuzzFill);

        // The source only changes the value; its own ending is not part of a current-value signal, so it is dropped.
        return new(() => latest.Value, changed => source.Subscribe(
            v =>
            {
                latest.Value = v;
                changed();
            },
            static _ => { }));
    }

    /// <summary>Builds a command that runs once per source value and returns its results.</summary>
    /// <param name="source">The source whose values run the command.</param>
    /// <returns>The command's results.</returns>
    private static IObservable<int> CommandResultsOf(IObservable<int> source)
    {
        CommandSignal<int> command = new(static () => FuzzFill);
        _ = source.Subscribe(_ => Execute(command), static _ => { });
        return command.Results;
    }

    /// <summary>Builds a task that never finishes, so disposal is the only way the signal ends.</summary>
    /// <returns>The pending task.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Task<int> PendingTask() => new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously).Task;

    /// <summary>Builds a token that the clock cancels after a short delay.</summary>
    /// <param name="clock">The clock that cancels the token.</param>
    /// <returns>A token that can be cancelled and is not yet.</returns>
    private static CancellationToken CancelledAfterDelay(VirtualClock clock)
    {
        CancellationTokenSource cancellation = new();
        _ = clock.Schedule(cancellation, FuzzDelay, static (_, source) =>
        {
            source.Cancel();
            return EmptyDisposable.Instance;
        });
        return cancellation.Token;
    }

    /// <summary>Feeds a source's values, boxed, through a subject, so operators see a source of objects that is not a fused map.</summary>
    /// <param name="source">The source.</param>
    /// <returns>The boxed values.</returns>
    private static Signal<object?> Boxed(IObservable<int> source)
    {
        Signal<object?> boxed = new();
        _ = source.Subscribe(v => boxed.OnNext(v), boxed.OnError, boxed.OnCompleted);
        return boxed;
    }

    /// <summary>Turns each source value into an event, raised through a handler the event signal attaches.</summary>
    /// <param name="source">The source whose values raise the event.</param>
    /// <returns>The event signal, mapped back to a count of raised events.</returns>
    private static IObservable<int> EventsFrom(IObservable<int> source)
    {
        StrongBox<EventHandler?> handlers = new();
        _ = source.Subscribe(_ => handlers.Value?.Invoke(null, EventArgs.Empty), static _ => { });
        return Signal.FromEventPattern(h => handlers.Value += h, h => handlers.Value -= h).Map(static _ => 1);
    }

    /// <summary>Raises an action-shaped event for each source value, through the event signal that converts the handler.</summary>
    /// <param name="source">The source whose values raise the event.</param>
    /// <returns>The event signal.</returns>
    private static IObservable<int> ActionEventsFrom(IObservable<int> source)
    {
        StrongBox<Action<int>?> handlers = new();
        _ = source.Subscribe(v => handlers.Value?.Invoke(v), static _ => { });
        return Signal.FromEvent<int>(h => handlers.Value += h, h => handlers.Value -= h);
    }

    /// <summary>Raises a typed-sender event for each source value, through the event-pattern signal that converts the handler.</summary>
    /// <param name="source">The source whose values raise the event.</param>
    /// <returns>The event signal, mapped back to a count of raised events.</returns>
    private static IObservable<int> TypedEventsFrom(IObservable<int> source)
    {
        StrongBox<EventHandler<EventArgs>?> handlers = new();
        _ = source.Subscribe(_ => handlers.Value?.Invoke(handlers, EventArgs.Empty), static _ => { });
        return Signal.FromEventPattern<EventHandler<EventArgs>, object, EventArgs>(
                static h => h,
                h => handlers.Value += h,
                h => handlers.Value -= h)
            .Map(static e => e.Sender is null ? 0 : 1);
    }

    /// <summary>Subscribes a single-item buffer witness to a source and reports each buffer's length.</summary>
    /// <param name="source">The source.</param>
    /// <param name="observer">The observer of buffer lengths.</param>
    /// <returns>The witness, which owns the source subscription.</returns>
    private static BufferEachWitness<int> SubscribeBufferEach(IObservable<int> source, IObserver<int> observer)
    {
        BufferEachWitness<int> witness = new(Witness.Create<IList<int>>(l => observer.OnNext(l.Count), observer.OnError, observer.OnCompleted));
        witness.SetSubscription(source.Subscribe(witness));
        return witness;
    }

    /// <summary>Starts one run of a command without waiting for it.</summary>
    /// <param name="command">The command to run.</param>
    private static void Execute(CommandSignal<int> command) => _ = command.ExecuteAsync();

    /// <summary>Wraps an observer in a stateful witness that carries the observer as its state.</summary>
    /// <param name="observer">The observer to forward to.</param>
    /// <returns>The stateful witness.</returns>
    private static StatefulWitness<int, IObserver<int>> StatefulTo(IObserver<int> observer) =>
        new(observer, static (v, s) => s.OnNext(v), static (e, s) => s.OnError(e), static (_, s) => s.OnCompleted());

    /// <summary>Maps even values to <see langword="null"/> and odd values to their text.</summary>
    /// <param name="value">The value.</param>
    /// <returns>The text, or <see langword="null"/>.</returns>
    private static string? NullOnEven(int value) =>
        int.IsEvenInteger(value) ? null : value.ToString(CultureInfo.InvariantCulture);

    /// <summary>Wraps an observer of values so it receives the length of each text instead.</summary>
    /// <param name="observer">The observer of lengths.</param>
    /// <returns>The observer of text.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static IObserver<string> LengthsTo(IObserver<int> observer) =>
        Witness.Create<string>(s => observer.OnNext(s.Length), observer.OnError, observer.OnCompleted);
}
