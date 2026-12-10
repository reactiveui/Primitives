// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Tests for <see cref="PrioritySemaphoreSignal{T}"/>.</summary>
public sealed partial class PrioritySemaphoreSignalTests
{
    /// <summary>The first emitted value.</summary>
    private const int FirstValue = 1;

    /// <summary>The second emitted value.</summary>
    private const int SecondValue = 2;

    /// <summary>The third emitted value.</summary>
    private const int ThirdValue = 3;

    /// <summary>The fourth emitted value.</summary>
    private const int FourthValue = 4;

    /// <summary>The initial maximum count.</summary>
    private const int InitialMaximumCount = 1;

    /// <summary>The number of values expected after the first drain.</summary>
    private const int FirstDrainCount = 2;

    /// <summary>The number of reentrant operation groups.</summary>
    private const int OperationGroups = 4;

    /// <summary>The number of release and production pairs per group.</summary>
    private const int OperationsPerGroup = 4;

    /// <summary>The number of values queued before draining.</summary>
    private const int SeededValueCount = 12;

    /// <summary>The initial capacity that governs how many queued values drain.</summary>
    private const int InitialDrainCapacity = 3;

    /// <summary>The amount added during alternating capacity updates.</summary>
    private const int CapacityJitter = 2;

    /// <summary>Constructor and observer validation follow the inner signal contract.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ConstructorAndSubscribeValidationFollowSignalContract()
    {
        using var signal = new PrioritySemaphoreSignal<int>(InitialMaximumCount);

        await Assert.That(signal.MaximumCount).IsEqualTo(InitialMaximumCount);
        await Assert.That(signal.HasObservers).IsFalse();
        await Assert.That(signal.IsDisposed).IsFalse();
        await Assert.That(() => signal.Subscribe(null!)).ThrowsExactly<ArgumentNullException>();
        await Assert.That(() => signal.OnError(null!)).ThrowsExactly<ArgumentNullException>();
    }

    /// <summary>A negative capacity is rejected by the constructor and the property setter.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task NegativeMaximumCountIsRejected()
    {
        using var signal = new PrioritySemaphoreSignal<int>(InitialMaximumCount);

        await Assert.That(static () => new PrioritySemaphoreSignal<int>(-1)).ThrowsExactly<ArgumentOutOfRangeException>();
        await Assert.That(() => signal.MaximumCount = -1).ThrowsExactly<ArgumentOutOfRangeException>();
        await Assert.That(signal.MaximumCount).IsEqualTo(InitialMaximumCount);
    }

    /// <summary>Queued values drain in priority order as semaphore slots are released.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task QueuedValuesDrainByPriorityWhenCapacityIsAvailable()
    {
        using var signal = new PrioritySemaphoreSignal<int>(0);
        var observer = new RecordingObserver<int>();
        var subscription = signal.Subscribe(observer);
        await Assert.That(signal.HasObservers).IsTrue();

        signal.OnNext(ThirdValue);
        signal.OnNext(FirstValue);
        signal.OnNext(SecondValue);

        await Assert.That(observer.Values.Length).IsEqualTo(0);

        signal.MaximumCount = FirstDrainCount;

        await Assert.That(signal.MaximumCount).IsEqualTo(FirstDrainCount);
        await Assert.That(observer.Values.SequenceEqual([FirstValue, SecondValue])).IsTrue();

        signal.Release();
        signal.Release();

        await Assert.That(observer.Values.SequenceEqual([FirstValue, SecondValue, ThirdValue])).IsTrue();

        subscription.Dispose();

        await Assert.That(signal.HasObservers).IsFalse();
    }

    /// <summary>Completion drains queued values and ignores later attempts to enqueue or complete again.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CompletedSignalDrainsRemainingValuesAndStopsQueue()
    {
        using var signal = new PrioritySemaphoreSignal<int>(0);
        var observer = new RecordingObserver<int>();
        using var subscription = signal.Subscribe(observer);

        signal.OnNext(SecondValue);
        signal.OnNext(FirstValue);
        signal.OnCompleted();
        signal.OnCompleted();
        signal.OnNext(ThirdValue);
        signal.MaximumCount = 1;

        await Assert.That(observer.Values.SequenceEqual([FirstValue, SecondValue])).IsTrue();
        await Assert.That(observer.Completed).IsEqualTo(1);
        await Assert.That(observer.Errors.Length).IsEqualTo(0);
    }

    /// <summary>Releasing more times than capacity usage does not allow negative count or extra capacity.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ReleaseDoesNotAllowNegativeCount()
    {
        using var signal = new PrioritySemaphoreSignal<int>(1);
        var observer = new RecordingObserver<int>();
        var subscription = signal.Subscribe(observer);

        signal.OnNext(FirstValue);

        signal.Release();
        signal.Release();
        signal.Release();

        signal.OnNext(SecondValue);
        signal.OnNext(ThirdValue);

        await Assert.That(observer.Values.SequenceEqual([FirstValue, SecondValue])).IsTrue();

        signal.Release();

        await Assert.That(observer.Values.SequenceEqual([FirstValue, SecondValue, ThirdValue])).IsTrue();

        subscription.Dispose();
    }

    /// <summary>A release retries against a count changed by an intervening release.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ReleaseWithStaleCountRetriesAgainstCurrentCapacity()
    {
        using PrioritySemaphoreSignal<int> signal = new(SecondValue);
        RecordingObserver<int> observer = new();
        using var subscription = signal.Subscribe(observer);
        signal.OnNext(FirstValue);
        signal.OnNext(SecondValue);
        signal.Release();
        signal.ReleaseObserved(SecondValue);
        signal.OnNext(ThirdValue);
        signal.OnNext(FourthValue);
        await Assert.That(observer.Values.SequenceEqual([FirstValue, SecondValue, ThirdValue, FourthValue])).IsTrue();
    }

    /// <summary>A stale occupied count cannot release capacity after the last slot was released.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ReleaseWithStaleCountStopsWhenCapacityIsAlreadyFree()
    {
        using PrioritySemaphoreSignal<int> signal = new(1);
        RecordingObserver<int> observer = new();
        using var subscription = signal.Subscribe(observer);
        signal.OnNext(FirstValue);
        signal.Release();
        signal.ReleaseObserved(1);
        signal.OnNext(SecondValue);
        signal.OnNext(ThirdValue);
        await Assert.That(observer.Values.SequenceEqual([FirstValue, SecondValue])).IsTrue();
    }

    /// <summary>Error stops the queue and forwards the exact exception.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ErrorStopsQueueAndForwardsException()
    {
        using var signal = new PrioritySemaphoreSignal<int>(0);
        var observer = new RecordingObserver<int>();
        using var subscription = signal.Subscribe(observer);
        var expected = new InvalidOperationException("expected");

        signal.OnNext(FirstValue);
        signal.OnError(expected);
        signal.OnNext(SecondValue);
        signal.MaximumCount = 1;

        await Assert.That(observer.Values.Length).IsEqualTo(0);
        await Assert.That(observer.Errors[0]).IsSameReferenceAs(expected);
        await Assert.That(observer.Completed).IsEqualTo(0);
    }

    /// <summary>One value past the pending limit ends the signal with an error and drops the waiting values.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task MoreValuesWaitingThanTheLimitSendsAnError()
    {
        using var signal = new PrioritySemaphoreSignal<int>(0, null, 1);
        var observer = new RecordingObserver<int>();
        using var subscription = signal.Subscribe(observer);

        signal.OnNext(FirstValue);
        signal.OnNext(SecondValue);
        signal.MaximumCount = 1;

        await Assert.That(observer.Values.Length).IsEqualTo(0);
        await Assert.That(observer.Errors.Length).IsEqualTo(1);
        await Assert.That(observer.Errors[0]).IsTypeOf<InvalidOperationException>();
    }

    /// <summary>A <see langword="null"/> limit keeps every waiting value until capacity is available.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task NullLimitKeepsEveryWaitingValue()
    {
        using var signal = new PrioritySemaphoreSignal<int>(0, null, null);
        var observer = new RecordingObserver<int>();
        using var subscription = signal.Subscribe(observer);

        signal.OnNext(FirstValue);
        signal.OnNext(SecondValue);
        signal.OnNext(ThirdValue);
        signal.MaximumCount = InitialDrainCapacity;

        await Assert.That(observer.Values.SequenceEqual([FirstValue, SecondValue, ThirdValue])).IsTrue();
        await Assert.That(observer.Errors.Length).IsEqualTo(0);
    }

    /// <summary>A zero pending limit is rejected.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ZeroPendingLimitIsRejected() =>
        await Assert.That(static () => new PrioritySemaphoreSignal<int>(1, null, 0)).ThrowsExactly<ArgumentOutOfRangeException>();

    /// <summary>A scheduled priority semaphore emits through the configured sequencer.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ScheduledInnerSignalDeliversThroughSequencerAndDisposes()
    {
        var sequencer = new QueuedSequencer();
        var observer = new RecordingObserver<int>();
        var signal = new PrioritySemaphoreSignal<int>(InitialMaximumCount, sequencer);
        using var subscription = signal.Subscribe(observer);

        signal.OnNext(FourthValue);

        await Assert.That(observer.Values.Length).IsEqualTo(0);
        await Assert.That(sequencer.ScheduleCount).IsEqualTo(1);

        sequencer.DrainAll();

        await Assert.That(observer.Values.SequenceEqual([FourthValue])).IsTrue();

        signal.Dispose();
        signal.Dispose();
        signal.OnNext(FirstValue);

        sequencer.DrainAll();

        await Assert.That(signal.IsDisposed).IsTrue();
        await Assert.That(signal.HasObservers).IsFalse();
        await Assert.That(observer.Values.SequenceEqual([FourthValue])).IsTrue();
    }

    /// <summary>Reentrant release and production preserve serialized value delivery.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ReentrantOperationsDoNotOverlapValueDelivery()
{
        using var signal = new PrioritySemaphoreSignal<int>(0);
        var inside = false;
        var overlap = false;
        var count = 0;
        var next = 0;
        using var subscription = signal.Subscribe(_ =>
        {
            overlap |= inside;
            inside = true;
            count++;
            if (count == 1)
            {
                for (var group = 0; group < OperationGroups; group++)
                {
                    for (var iteration = 0; iteration < OperationsPerGroup; iteration++)
                    {
                        signal.Release();
                        next++;
                        signal.OnNext(next);
                        signal.MaximumCount = InitialDrainCapacity + (iteration % CapacityJitter);
                        next++;
                        signal.OnNext(InitialDrainCapacity + next);
                    }
                }
            }

            inside = false;
        });
        for (var value = 0; value < SeededValueCount; value++)
        {
            signal.OnNext(value);
        }

        signal.MaximumCount = InitialDrainCapacity;
        signal.MaximumCount = int.MaxValue;
        const int ExpectedValues = SeededValueCount + (OperationGroups * OperationsPerGroup * 2);
        await Assert.That(overlap).IsFalse();
        await Assert.That(count).IsEqualTo(ExpectedValues);
    }

    /// <summary>Reentrant completion waits until value delivery returns.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ReentrantCompletionWaitsForValueDelivery()
{
        using var signal = new PrioritySemaphoreSignal<int>(0);
        List<int> values = [];
        var inside = false;
        var overlap = false;
        var completed = 0;
        using var subscription = signal.Subscribe(
            value =>
        {
            inside = true;
            values.Add(value);
            signal.OnCompleted();
            inside = false;
        },
            static _ => { },
            () =>
        {
            overlap |= inside;
            completed++;
        });
        signal.OnNext(ThirdValue);
        signal.OnNext(FirstValue);
        signal.OnNext(SecondValue);
        signal.MaximumCount = 1;
        await Assert.That(completed).IsEqualTo(1);
        await Assert.That(values.SequenceEqual([FirstValue, SecondValue, ThirdValue])).IsTrue();
        await Assert.That(overlap).IsFalse();
    }

    /// <summary>Reentrant errors wait until value delivery returns.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ReentrantErrorWaitsForValueDelivery()
{
        using var signal = new PrioritySemaphoreSignal<int>(0);
        List<int> values = [];
        var inside = false;
        var overlap = false;
        InvalidOperationException expected = new("expected");
        Exception? observed = null;
        using var subscription = signal.Subscribe(
            value =>
        {
            inside = true;
            values.Add(value);
            signal.OnError(expected);
            inside = false;
        },
            error =>
        {
            overlap |= inside;
            observed = error;
        });
        signal.OnNext(ThirdValue);
        signal.OnNext(FirstValue);
        signal.OnNext(SecondValue);
        signal.MaximumCount = 1;
        await Assert.That(observed).IsSameReferenceAs(expected);
        await Assert.That(values.SequenceEqual([FirstValue])).IsTrue();
        await Assert.That(overlap).IsFalse();
    }

    /// <summary>A second error notification after the signal has terminated is ignored.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task OnErrorAfterTerminalIsIgnored()
    {
        using var signal = new PrioritySemaphoreSignal<int>(InitialMaximumCount);
        var observer = new RecordingObserver<int>();
        using var subscription = signal.Subscribe(observer);
        var first = new InvalidOperationException("first");

        signal.OnError(first);
        signal.OnError(new InvalidOperationException("second"));

        await Assert.That(observer.Errors.Length).IsEqualTo(1);
        await Assert.That(observer.Errors[0]).IsSameReferenceAs(first);
    }

    /// <summary>A throwing delivery releases drain ownership so a later release drains again.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task DrainReleasesOwnershipWhenDeliveryThrows()
    {
        using var signal = new PrioritySemaphoreSignal<int>(InitialMaximumCount);
        var failure = new InvalidOperationException("boom");
        var deliveries = 0;
        using var subscription = signal.Subscribe(
            _ =>
            {
                deliveries++;
                throw failure;
            },
            static _ => { },
            static () => { });

        // Delivery throws out of the drain loop; the finally path releases ownership.
        var first = Assert.Throws<InvalidOperationException>(() => signal.OnNext(FirstValue));
        await Assert.That(first).IsSameReferenceAs(failure);

        // Capacity is exhausted, so this value only enqueues.
        signal.OnNext(SecondValue);

        // Releasing frees capacity and begins a fresh drain, so the delivery throws again.
        var second = Assert.Throws<InvalidOperationException>(signal.Release);
        await Assert.That(second).IsSameReferenceAs(failure);
        await Assert.That(deliveries).IsEqualTo(FirstDrainCount);
    }
}
