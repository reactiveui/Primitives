// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;
using ReactiveUI.Primitives.Tests.Shared;

namespace ReactiveUI.Primitives.Tests;

/// <summary>
/// Properties for the public building blocks no operator reaches on its own: awaiting a signal on a context, the
/// current-value witness, cancellation handling, scheduled items, and the throw and disposal helpers.
/// </summary>
public partial class SignalOperatorMixinsTests
{
    /// <summary>The most steps or values in a generated building-block case.</summary>
    private const int BuildingBlockLength = 8;

    /// <summary>How many calls in the cancellation property take a callback.</summary>
    private const int RepeatedCalls = 2;

    /// <summary>The current-value step that faults the witness; lower steps change the value.</summary>
    private const int FaultStep = BuildingBlockLength - 2;

    /// <summary>The current-value step that completes the witness.</summary>
    private const int CompleteStep = BuildingBlockLength - 1;

    /// <summary>
    /// For any values, optionally ending in an error, a continuation registered on an incomplete signal runs once, on
    /// the captured context, after the signal ends, and the result is the last value or the error.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AwaitingASignalResumesOnTheContextForAnyEnding() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[1, BuildingBlockLength], Gen.Bool, Gen.Bool).Sample(AwaitResumesOnTheContext)).ThrowsNothing();

    /// <summary>
    /// For any script of changes, faults, completions and disposal, a current-value witness keeps the observer rules
    /// and only sends values the reader held when it drained.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CurrentValueWitnessKeepsTheRulesForAnyScript() =>
        await Assert.That(static () => Gen.Int[0, BuildingBlockLength].Array[0, BuildingBlockLength].Sample(static steps =>
        {
            ProtocolWitness<int> observer = new();
            CurrentValueReaderStandIn reader = new();
            CurrentValueWitness<int> witness = new(observer, reader);
            witness.Start();
            var stopped = false;
            foreach (var step in steps)
            {
                stopped |= ApplyCurrentValueStep(witness, reader, step);
            }

            return observer.Terminals <= 1 && (!stopped || witness.IsTerminated || observer.Terminals == 0)
                && observer.Values <= steps.Length + 1;
        })).ThrowsNothing();

    /// <summary>
    /// For any outcome, cancellation handling returns the value of a finished source, and returns the default and runs
    /// the callback once when the source or token is cancelled.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task HandleCancellationReportsTheOutcomeForAnyValues() =>
        await Assert.That(static () => Gen.Select(Gen.Int, Gen.Bool).SampleAsync(static async (value, cancel) =>
        {
            var callbacks = 0;
            using CancellationTokenSource cancellation = new();
            if (cancel)
            {
                await cancellation.CancelAsync();
            }

            var fromSignal = await Signal.Return(value).HandleCancellation(() => callbacks++, cancellation.Token);
            var task = cancel ? Task.FromCanceled<int>(cancellation.Token) : Task.FromResult(value);
            var fromTask = await TaskFaultObservation.HandleCancellationAsync(task, () => callbacks++);
            await (cancel ? Task.FromCanceled(cancellation.Token) : Task.CompletedTask).HandleCancellation();
            var (raced, isCanceled) = await TaskFaultObservation.WhenCancelledAsync(Task.FromResult(value), cancellation.Token);
            var expected = cancel ? 0 : value;
            return fromSignal == expected && fromTask == expected && callbacks == (cancel ? RepeatedCalls : 0)
                && (cancel ? isCanceled : !isCanceled && raced == value);
        })).ThrowsNothing();

    /// <summary>For any due times, scheduled items order by due time, and invoking each one runs only the live items.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ScheduledItemsOrderAndRunOnceForAnyDueTimes() =>
        await Assert.That(static () => Gen.Select(Gen.Int[0, BuildingBlockLength], Gen.Bool).Array[1, BuildingBlockLength].Sample(static plan =>
        {
            VirtualClock clock = new();
            var runs = new int[plan.Length];
            var items = new ScheduledItem<int>[plan.Length];
            for (var index = 0; index < plan.Length; index++)
            {
                items[index] = ScheduledItem.Create(clock, index, (_, i) => RecordRun(runs, i), plan[index].Item1);
                if (plan[index].Item2)
                {
                    items[index].Cancel();
                }
            }

            Array.Sort(items);
            foreach (var item in items)
            {
                item.Invoke();
            }

            var ordered = items.Zip(items.Skip(1)).All(static pair => pair.First.DueTime <= pair.Second.DueTime && pair.First <= pair.Second);
            var ranOnce = plan.Select(static (step, index) => (step, index)).All(p => runs[p.index] == (p.step.Item2 ? 0 : 1));
            return ordered && ranOnce;
        })).ThrowsNothing();

    /// <summary>
    /// For any message, the throw helpers rethrow the very same exception, the ignore helper does nothing, the
    /// disposed witness refuses every notification, and the disposed marker can be disposed any number of times.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ThrowAndDisposedHelpersKeepTheirContractForAnyMessage() =>
        await Assert.That(static () => Gen.Select(Gen.String, Gen.Int[1, BuildingBlockLength]).Sample(static (message, disposals) =>
        {
            InvalidOperationException error = new(message);
            Handle<int, int, int>.Ignore(1, FuzzCount, FuzzFill);
            Handle<int, int>.Ignore(1, FuzzCount);
            Handle<int>.Ignore(FuzzFill);
            DisposedMarker marker = new();
            for (var index = 0; index < disposals; index++)
            {
                marker.Dispose();
            }

            return Rethrows(error, () => error.Throw())
                && Rethrows(error, () => Handle<int, int, int>.Throw(error, 1, FuzzCount, FuzzFill))
                && Rethrows(error, () => Handle<int, int>.Throw(error, 1, FuzzCount))
                && Rethrows(error, () => Handle<int>.Throw(error, FuzzFill))
                && Handle<string>.Identity(message) == message
                && Refuses(static () => DisposedWitness<int>.Instance.OnNext(FuzzFill), null)
                && Refuses(DisposedWitness<int>.Instance.OnCompleted, null)
                && Refuses(() => DisposedWitness<int>.Instance.OnError(error), error);
        })).ThrowsNothing();

    /// <summary>Runs one awaiting case: registers a continuation, ends the signal, and checks where and when it resumed.</summary>
    /// <param name="values">The values sent before the ending.</param>
    /// <param name="fail">Whether the signal ends in an error.</param>
    /// <param name="onContext">Whether a synchronization context is captured.</param>
    /// <returns>Whether the continuation and the result behaved as expected.</returns>
    private static bool AwaitResumesOnTheContext(int[] values, bool fail, bool onContext)
    {
        QueuedSynchronizationContext context = new();
        var previous = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(onContext ? context : null);
        using AsyncSignal<int> signal = new();
        var resumed = 0;
        try
        {
            signal.OnCompleted(() => resumed++);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }

        InvalidOperationException error = new("Fuzzed await failure");
        foreach (var value in values)
        {
            signal.OnNext(value);
        }

        if (fail)
        {
            signal.OnError(error);
        }
        else
        {
            signal.OnCompleted();
        }

        var beforeContext = resumed;
        context.RunAll();
        return beforeContext == (onContext ? 0 : 1) && resumed == 1 && ResultMatches(signal, fail ? error : null, values[^1]);
    }

    /// <summary>Counts one run of a scheduled item.</summary>
    /// <param name="runs">The run counts, one per item.</param>
    /// <param name="index">The item that ran.</param>
    /// <returns>A disposable that does nothing.</returns>
    private static Disposables.EmptyDisposable RecordRun(int[] runs, int index)
    {
        runs[index]++;
        return Disposables.EmptyDisposable.Instance;
    }

    /// <summary>Checks an ended signal's result against the error it ended with, or its last value.</summary>
    /// <param name="signal">The ended signal.</param>
    /// <param name="error">The error it ended with, or <see langword="null"/>.</param>
    /// <param name="last">The last value sent.</param>
    /// <returns>Whether the result matched.</returns>
    private static bool ResultMatches(AsyncSignal<int> signal, Exception? error, int last)
    {
        try
        {
            var result = signal.GetResult();
            return error is null && result == last;
        }
        catch (InvalidOperationException thrown)
        {
            return ReferenceEquals(thrown, error);
        }
    }

    /// <summary>Applies one generated step to a current-value witness.</summary>
    /// <param name="witness">The witness.</param>
    /// <param name="reader">The reader whose value the step may change.</param>
    /// <param name="step">The step: low values change the value, then fault, complete and dispose.</param>
    /// <returns>Whether the step ended or stopped the witness.</returns>
    private static bool ApplyCurrentValueStep(CurrentValueWitness<int> witness, CurrentValueReaderStandIn reader, int step)
    {
        if (step < FaultStep)
        {
            reader.Value = step;
            witness.Changed();
            return false;
        }

        if (step == FaultStep)
        {
            witness.Fault(new InvalidOperationException("Fuzzed current-value failure"));
        }
        else if (step == CompleteStep)
        {
            witness.Complete();
        }
        else
        {
            witness.Dispose();
        }

        return true;
    }

    /// <summary>Runs an action and checks it throws exactly the given exception.</summary>
    /// <param name="expected">The exception that must be thrown.</param>
    /// <param name="action">The action.</param>
    /// <returns>Whether it threw that exception.</returns>
    private static bool Rethrows(Exception expected, Action action)
    {
        try
        {
            action();
            return false;
        }
        catch (InvalidOperationException thrown)
        {
            return ReferenceEquals(thrown, expected);
        }
    }

    /// <summary>Runs an action and checks it throws an object-disposed exception wrapping the given inner error.</summary>
    /// <param name="action">The action.</param>
    /// <param name="inner">The inner error expected, or <see langword="null"/>.</param>
    /// <returns>Whether it refused as expected.</returns>
    private static bool Refuses(Action action, Exception? inner)
    {
        try
        {
            action();
            return false;
        }
        catch (ObjectDisposedException thrown)
        {
            return ReferenceEquals(thrown.InnerException, inner);
        }
    }

    /// <summary>A reader whose current value the test sets directly.</summary>
    private sealed class CurrentValueReaderStandIn : ICurrentValueReader<int>
    {
        /// <summary>Gets or sets the value the reader returns.</summary>
        public int Value { get; set; }

        /// <inheritdoc/>
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        public int Read() => Value;
    }
}
