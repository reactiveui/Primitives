// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Verifies <see cref="Signal"/> collect windowing contracts.</summary>
public sealed class SignalCollectTests
{
    /// <summary>The buffer window used by the manually driven flush tests.</summary>
    private static readonly TimeSpan CollectWindow = TimeSpan.FromMilliseconds(50);

    /// <summary>A stale flush emits no batch, and a source that completes twice completes the batched sequence once.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CollectIgnoresAStaleFlushAndASecondCompletion()
    {
        const int First = 1;
        ManualSequencer sequencer = new();
        IObserver<int>? source = null;
        List<IList<int>> batches = [];
        var completions = 0;
        using var subscription = new ScriptedObservable<int>(observer => source = observer)
            .Collect(CollectWindow, sequencer)
            .Subscribe(batches.Add, static _ => { }, () => completions++);
        source!.OnNext(First);
        sequencer.RunPending();
        sequencer.RunStaleTick();
        await Assert.That(batches.Count).IsEqualTo(1);
        await Assert.That(batches[0].SequenceEqual([First])).IsTrue();
        source.OnCompleted();
        source.OnCompleted();
        await Assert.That(completions).IsEqualTo(1);
        await Assert.That(batches.Count).IsEqualTo(1);
    }

    /// <summary>Completion flushes the values buffered in the open time window.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task BufferFlushesTheOpenWindowOnCompletion()
    {
        const int First = 1;
        const int ExpectedBatches = 2;
        ManualSequencer sequencer = new();
        IObserver<int>? source = null;
        List<IList<int>> batches = [];
        using var subscription = new ScriptedObservable<int>(observer => source = observer)
            .Buffer(CollectWindow, sequencer)
            .Subscribe(batches.Add);

        source!.OnNext(First);
        sequencer.RunPending();
        sequencer.RunStaleTick();
        source.OnNext(First);
        source.OnCompleted();

        await Assert.That(batches.Count).IsEqualTo(ExpectedBatches);
        await Assert.That(batches[0].SequenceEqual([First])).IsTrue();
        await Assert.That(batches[1].SequenceEqual([First])).IsTrue();
    }

    /// <summary>A source that ends while a window's batch is being delivered cannot overtake that batch or lose values.</summary>
    /// <param name="fails">Whether the source ends with an error, which abandons the open window.</param>
    /// <param name="cancellationToken">Stops the test.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task BufferDeliversInOrderWhenTheSourceEndsDuringADelivery(bool fails, CancellationToken cancellationToken)
    {
        const int First = 1;
        const int Second = 2;
        ManualSequencer sequencer = new();
        IObserver<int>? source = null;
        List<string> events = [];
        TaskCompletionSource<bool> delivering = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using ManualResetEventSlim release = new();
        using var subscription = new ScriptedObservable<int>(observer => source = observer)
            .Buffer(CollectWindow, sequencer)
            .Subscribe(
                batch =>
                {
                    if (delivering.TrySetResult(true))
                    {
                        release.Wait(cancellationToken);
                    }

                    events.Add(string.Join(",", batch));
                },
                _ => events.Add("error"),
                () => events.Add("completed"));
        source!.OnNext(First);

        var window = Task.Run(sequencer.RunPending, cancellationToken);
        _ = await delivering.Task;
        source.OnNext(Second);
        if (fails)
        {
            source.OnError(new InvalidOperationException());
        }
        else
        {
            source.OnCompleted();
        }

        var eventsDuringDelivery = events.Count;
        release.Set();
        await window;

        await Assert.That(eventsDuringDelivery).IsEqualTo(0);
        await Assert.That(string.Join(" ", events)).IsEqualTo(fails ? "1 error" : "1 2 completed");
    }

    /// <summary>Disposing the subscription drops the open window and ignores everything the source sends afterwards.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task BufferDropsTheOpenWindowWhenDisposed()
    {
        const int First = 1;
        ManualSequencer sequencer = new();
        IObserver<int>? source = null;
        RecordingWitness<IList<int>> observer = new();
        var subscription = new ScriptedObservable<int>(target => source = target)
            .Buffer(CollectWindow, sequencer)
            .Subscribe(observer);
        source!.OnNext(First);

        subscription.Dispose();
        sequencer.RunPending();
        source.OnNext(First);
        source.OnCompleted();
        source.OnError(new InvalidOperationException());

        await Assert.That(observer.Values.Count).IsEqualTo(0);
        await Assert.That(observer.Completed).IsEqualTo(0);
    }

    /// <summary>Completion with an empty time window completes without emitting a batch.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task BufferCompletesWithoutABatchWhenTheWindowIsEmpty()
    {
        ManualSequencer sequencer = new();
        List<IList<int>> batches = [];
        var completions = 0;
        using var subscription = new ScriptedObservable<int>(static observer => observer.OnCompleted())
            .Buffer(CollectWindow, sequencer)
            .Subscribe(batches.Add, static _ => { }, () => completions++);

        await Assert.That(batches.Count).IsEqualTo(0);
        await Assert.That(completions).IsEqualTo(1);
    }

    /// <summary>Collect emits immediately with a zero window, batches on a clock, and forwards completion and errors.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CollectCoversImmediateScheduledCompletionErrorAndDisposePaths()
    {
        const int First = 1;
        const int Second = 2;
        const int Third = 3;
        const int ExpectedBatchCount = 2;
        List<int[]> immediateBatches = [];
        _ = Signal.FromEnumerable([First, Second]).Collect(TimeSpan.Zero)
            .Subscribe(batch => immediateBatches.Add([.. batch]));
        await Assert.That(immediateBatches.Count).IsEqualTo(ExpectedBatchCount);
        await Assert.That(immediateBatches[0].SequenceEqual([First])).IsTrue();
        await Assert.That(immediateBatches[1].SequenceEqual([Second])).IsTrue();
        VirtualClock clock = new();
        Signal<int> source = new();
        List<int[]> scheduledBatches = [];
        var completed = 0;
        var subscription = source.Collect(TimeSpan.FromTicks(Second), clock)
            .Subscribe(batch => scheduledBatches.Add([.. batch]), static ex => throw ex, () => completed++);
        source.OnNext(First);
        source.OnNext(Second);
        clock.AdvanceBy(TimeSpan.FromTicks(Second));
        source.OnNext(Third);
        source.OnCompleted();
        clock.AdvanceBy(TimeSpan.FromTicks(Second));
        subscription.Dispose();
        await Assert.That(scheduledBatches.Count).IsEqualTo(ExpectedBatchCount);
        await Assert.That(scheduledBatches[0].SequenceEqual([First, Second])).IsTrue();
        await Assert.That(scheduledBatches[1].SequenceEqual([Third])).IsTrue();
        await Assert.That(completed).IsEqualTo(1);
        VirtualClock errorClock = new();
        Signal<int> errorSource = new();
        InvalidOperationException expected = new("collect");
        Exception? observed = null;
        _ = errorSource.Collect(TimeSpan.FromTicks(First), errorClock).Subscribe(static _ => { }, ex => observed = ex);
        errorSource.OnNext(First);
        errorSource.OnError(expected);
        errorClock.AdvanceBy(TimeSpan.FromTicks(First));
        await Assert.That(observed!).IsSameReferenceAs(expected);
        _ = Assert.Throws<ArgumentNullException>(static () => ((IObservable<int>)null!).Collect(TimeSpan.FromTicks(First)));
        _ = Assert.Throws<ArgumentNullException>(static () => Signal.Emit(First).Collect(TimeSpan.FromTicks(First), null!));
        var stoppedGuardCompleted = 0;
        _ = new ScriptedObservable<int>(static observer =>
            {
                observer.OnCompleted();
                observer.OnNext(First);
            }).Collect(TimeSpan.FromTicks(First), new VirtualClock())
            .Subscribe(static _ => { }, static ex => throw ex, () => stoppedGuardCompleted++);
        await Assert.That(stoppedGuardCompleted).IsEqualTo(1);
    }

    /// <summary>The time-windowed buffer emits the values gathered in a window once that window elapses.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task BufferEmitsTheWindowBatchOnceTheWindowElapses()
    {
        const int First = 1;
        const int Second = 2;
        const int Third = 3;
        VirtualClock clock = new();
        Signal<int> source = new();
        List<int[]> batches = [];

        using var subscription = source.Buffer(TimeSpan.FromTicks(Second), clock)
            .Subscribe(batch => batches.Add([.. batch]));

        source.OnNext(First);
        source.OnNext(Second);

        await Assert.That(batches.Count).IsEqualTo(0);

        clock.AdvanceBy(TimeSpan.FromTicks(Second));

        await Assert.That(batches.Count).IsEqualTo(1);
        await Assert.That(batches[0].SequenceEqual([First, Second])).IsTrue();

        source.OnNext(Third);
        clock.AdvanceBy(TimeSpan.FromTicks(Second));

        await Assert.That(batches.Count).IsEqualTo(Second);
        await Assert.That(batches[1].SequenceEqual([Third])).IsTrue();
    }

    /// <summary>A source error tears the buffer down: it is forwarded, and no pending window is ever flushed.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task BufferForwardsASourceErrorAndAbandonsThePendingWindow()
    {
        const int First = 1;
        const int Second = 2;
        VirtualClock clock = new();
        IObserver<int>? upstream = null;
        List<int[]> batches = [];
        List<Exception> observed = [];
        InvalidOperationException expected = new("buffer");

        using var subscription = new ScriptedObservable<int>(observer => upstream = observer)
            .Buffer(TimeSpan.FromTicks(Second), clock)
            .Subscribe(Witness.Create<IList<int>>(batch => batches.Add([.. batch]), observed.Add, static () => { }));

        upstream!.OnNext(First);
        upstream.OnError(expected);

        await Assert.That(observed.Count).IsEqualTo(1);
        await Assert.That(observed[0]).IsSameReferenceAs(expected);

        // The source keeps pushing after its error, which the stopped buffer must drop.
        upstream.OnNext(Second);
        clock.AdvanceBy(TimeSpan.FromTicks(Second));

        await Assert.That(batches.Count).IsEqualTo(0);
        await Assert.That(observed.Count).IsEqualTo(1);
    }
}
