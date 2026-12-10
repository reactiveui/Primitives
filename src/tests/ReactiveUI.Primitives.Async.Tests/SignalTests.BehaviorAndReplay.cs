// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>BehaviorSignal and ReplayLatest tests for <see cref="SignalTests"/>.</summary>
[System.Diagnostics.DebuggerDisplay("SignalTests")]
public partial class SignalTests
{
    /// <summary>Tests behavior Signal with start value emits latest first to new subscriber.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBehaviorSignalWithStartValue_ThenNewSubscriberReceivesLatestFirst()
    {
        const int StartValue = 42;
        var signal = Signal.CreateBehavior(StartValue);
        List<int> items = [];
        TaskCompletionSource firstReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var sub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                items.Add(x);
                IgnoredResult.Of(firstReceived.TrySetResult());
                return default;
            },
            null);

        await firstReceived.Task;

        await Assert.That(items).Count().IsGreaterThanOrEqualTo(1);
        await Assert.That(items[0]).IsEqualTo(StartValue);
    }

    /// <summary>Tests concurrent behavior Signal emits latest to new subscriber.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBehaviorSignalConcurrent_ThenNewSubscriberReceivesLatest()
    {
        BehaviorSignalCreationOptions options = new() { PublishingOption = PublishingOption.Concurrent, IsStateless = false };
        const int StartValue = 100;
        var signal = Signal.CreateBehavior(StartValue, options);
        List<int> items = [];
        TaskCompletionSource firstReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var sub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                lock (_gate)
                {
                    items.Add(x);
                }

                IgnoredResult.Of(firstReceived.TrySetResult());
                return default;
            },
            null);

        await firstReceived.Task;

        await Assert.That(items).Count().IsGreaterThanOrEqualTo(1);
        await Assert.That(items[0]).IsEqualTo(StartValue);
    }

    /// <summary>Tests replay latest Signal replays last value to late subscriber.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenReplayLatestSignal_ThenLateSubscriberGetsLatestValue()
    {
        const int FirstValue = 10;
        const int LatestValue = 20;
        var signal = Signal.CreateReplayLatest<int>();

        await signal.OnNextAsync(FirstValue, CancellationToken.None);
        await signal.OnNextAsync(LatestValue, CancellationToken.None);

        List<int> items = [];
        TaskCompletionSource firstReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var sub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                items.Add(x);
                IgnoredResult.Of(firstReceived.TrySetResult());
                return default;
            },
            null);

        await firstReceived.Task;

        await Assert.That(items).Count().IsGreaterThanOrEqualTo(1);
        await Assert.That(items[0]).IsEqualTo(LatestValue);
    }

    /// <summary>Tests concurrent replay latest Signal replays latest to new subscriber.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenReplayLatestSignalConcurrent_ThenLateSubscriberGetsLatest()
    {
        ReplayLatestSignalCreationOptions options = new() { PublishingOption = PublishingOption.Concurrent, IsStateless = false };
        var signal = Signal.CreateReplayLatest<int>(options);

        const int PushedValue = 5;
        await signal.OnNextAsync(PushedValue, CancellationToken.None);

        List<int> items = [];
        TaskCompletionSource firstReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var sub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                lock (_gate)
                {
                    items.Add(x);
                }

                IgnoredResult.Of(firstReceived.TrySetResult());
                return default;
            },
            null);

        await firstReceived.Task;

        await Assert.That(items).Count().IsGreaterThanOrEqualTo(1);
        await Assert.That(items[0]).IsEqualTo(PushedValue);
    }

    /// <summary>Tests behavior Signal stateless emits start value.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBehaviorSignalStateless_ThenEmitsStartValueToNewSubscriber()
    {
        BehaviorSignalCreationOptions options = new() { PublishingOption = PublishingOption.Serial, IsStateless = true };
        var signal = Signal.CreateBehavior("initial", options);
        List<string> items = [];
        TaskCompletionSource firstReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var sub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                items.Add(x);
                IgnoredResult.Of(firstReceived.TrySetResult());
                return default;
            },
            null);

        await firstReceived.Task;

        await Assert.That(items).Count().IsGreaterThanOrEqualTo(1);
        await Assert.That(items[0]).IsEqualTo("initial");
    }

    /// <summary>Tests replay latest stateless emits latest to new subscriber.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenReplayLatestStateless_ThenEmitsLatestToNewSubscriber()
    {
        ReplayLatestSignalCreationOptions options = new() { PublishingOption = PublishingOption.Serial, IsStateless = true };
        var signal = Signal.CreateReplayLatest<int>(options);

        const int PushedValue = 7;
        await signal.OnNextAsync(PushedValue, CancellationToken.None);

        List<int> items = [];
        TaskCompletionSource firstReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var sub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                items.Add(x);
                IgnoredResult.Of(firstReceived.TrySetResult());
                return default;
            },
            null);

        await firstReceived.Task;

        await Assert.That(items).Count().IsGreaterThanOrEqualTo(1);
        await Assert.That(items[0]).IsEqualTo(PushedValue);
    }

    /// <summary>Tests concurrent stateless replay latest emits latest.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenConcurrentStatelessReplayLatest_ThenEmitsLatest()
    {
        ReplayLatestSignalCreationOptions options = new() { PublishingOption = PublishingOption.Concurrent, IsStateless = true };
        var signal = Signal.CreateReplayLatest<int>(options);

        const int PushedValue = 77;
        await signal.OnNextAsync(PushedValue, CancellationToken.None);

        List<int> items = [];
        TaskCompletionSource firstReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var sub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                lock (_gate)
                {
                    items.Add(x);
                }

                IgnoredResult.Of(firstReceived.TrySetResult());
                return default;
            },
            null);

        await firstReceived.Task;

        await Assert.That(items).Count().IsGreaterThanOrEqualTo(1);
        await Assert.That(items[0]).IsEqualTo(PushedValue);
    }

    /// <summary>Tests that OnNextAsync on a serial stateless replay-last Signal replays the value to a late subscriber.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenStatelessReplayLastOnNext_ThenLateSubscriberReceivesReplayedValue()
    {
        ReplayLatestSignalCreationOptions options = new() { PublishingOption = PublishingOption.Serial, IsStateless = true };
        var signal = Signal.CreateReplayLatest<int>(options);

        const int FirstValue = 42;
        const int SecondValue = 99;

        await signal.OnNextAsync(FirstValue, CancellationToken.None);

        List<int> items = [];
        await using var sub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                items.Add(x);
                return default;
            },
            null);

        await signal.OnNextAsync(SecondValue, CancellationToken.None);

        await Assert.That(items).IsCollectionEqualTo([FirstValue, SecondValue]);
    }

    /// <summary>Tests that OnCompletedAsync on a serial stateless replay-last Signal delivers completion and resets state.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenStatelessReplayLastOnCompleted_ThenObserverReceivesCompletionAndStateResets()
    {
        ReplayLatestSignalCreationOptions options = new() { PublishingOption = PublishingOption.Serial, IsStateless = true };
        var signal = Signal.CreateReplayLatest<int>(options);
        TaskCompletionSource<Result> resultTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var sub = await signal.Values.SubscribeAsync(
            static (_, _) => default,
            null,
            result =>
            {
                _ = resultTcs.TrySetResult(result);
                return default;
            });

        const int PushedValue = 10;
        await signal.OnNextAsync(PushedValue, CancellationToken.None);
        await signal.OnCompletedAsync(Result.Success);

        var received = await resultTcs.Task;
        await Assert.That(received.IsSuccess).IsTrue();

        // After completion, a new subscriber should NOT receive a replayed value since state was reset.
        List<int> lateItems = [];
        await using var lateSub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                lateItems.Add(x);
                return default;
            },
            null);

        await Assert.That(lateItems).Count().IsEqualTo(0);
    }

    /// <summary>Tests concurrent stateless behavior emits start value.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenConcurrentStatelessBehavior_ThenEmitsStartValue()
    {
        BehaviorSignalCreationOptions options = new() { PublishingOption = PublishingOption.Concurrent, IsStateless = true };
        const int StartValue = 55;
        var signal = Signal.CreateBehavior(StartValue, options);
        List<int> items = [];
        TaskCompletionSource firstReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var sub = await signal.Values.SubscribeAsync(
            (x, _) =>
            {
                lock (_gate)
                {
                    items.Add(x);
                }

                IgnoredResult.Of(firstReceived.TrySetResult());
                return default;
            },
            null);

        await firstReceived.Task;

        await Assert.That(items).Count().IsGreaterThanOrEqualTo(1);
        await Assert.That(items[0]).IsEqualTo(StartValue);
    }

    /// <summary>Tests that subscribing to an already-completed replay-latest Signal immediately delivers completion.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeToCompletedReplayLatest_ThenObserverReceivesImmediateCompletion()
    {
        var signal = Signal.CreateReplayLatest<int>();
        TaskCompletionSource firstCompletionTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var firstSub = await signal.Values.SubscribeAsync(
            static (_, _) => default,
            null,
            _ =>
            {
                IgnoredResult.Of(firstCompletionTcs.TrySetResult());
                return default;
            });

        const int PushedValue = 99;
        await signal.OnNextAsync(PushedValue, CancellationToken.None);
        await signal.OnCompletedAsync(Result.Success);
        await firstCompletionTcs.Task;

        Result? lateResult = null;
        TaskCompletionSource lateTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var lateSub = await signal.Values.SubscribeAsync(
            static (_, _) => default,
            null,
            result =>
            {
                lateResult = result;
                _ = lateTcs.TrySetResult();
                return default;
            });

        await lateTcs.Task;

        await Assert.That(lateResult).IsNotNull();
        await Assert.That(lateResult!.Value.IsSuccess).IsTrue();
    }
}
