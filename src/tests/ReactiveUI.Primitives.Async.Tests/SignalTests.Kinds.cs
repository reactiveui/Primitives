// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Runs every kind of async signal through the same delivery, completion and disposal checks.</summary>
public partial class SignalTests
{
    /// <summary>The value a behaviour signal starts with.</summary>
    private const int KindStartValue = -1;

    /// <summary>The value sent with the default cancellation token.</summary>
    private const int KindFirstValue = 1;

    /// <summary>The value sent with a caller-supplied cancellation token.</summary>
    private const int KindSecondValue = 2;

    /// <summary>The number of resumable errors the error check sends.</summary>
    private const int KindErrorCount = 2;

    /// <summary>The value sent after the signal is disposed.</summary>
    private const int KindLateValue = 3;

    /// <summary>Gets every kind of async signal: plain, replay-latest and behaviour, serial or concurrent, stateful or stateless.</summary>
    /// <returns>One factory per signal kind.</returns>
    public static IEnumerable<Func<AsyncSignalKind>> SignalKinds()
    {
        foreach (var option in (PublishingOption[])[PublishingOption.Serial, PublishingOption.Concurrent])
        {
            foreach (var stateless in (bool[])[false, true])
            {
                var label = $"{option}{(stateless ? " stateless" : string.Empty)}";
                AsyncSignalKind plain = new(
                    $"{label} signal",
                    () => Signal.Create<int>(new() { PublishingOption = option, IsStateless = stateless }));
                AsyncSignalKind replay = new(
                    $"{label} replay-latest signal",
                    () => Signal.CreateReplayLatest<int>(new() { PublishingOption = option, IsStateless = stateless }));
                AsyncSignalKind behavior = new(
                    $"{label} behaviour signal",
                    () => Signal.CreateBehavior(KindStartValue, new() { PublishingOption = option, IsStateless = stateless }));
                yield return () => plain;
                yield return () => replay;
                yield return () => behavior;
            }
        }
    }

    /// <summary>Verifies that values sent with the default token and with a caller's token both reach the observer.</summary>
    /// <param name="kind">The kind of signal.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(SignalKinds))]
    public async Task WhenAnySignalSendsValues_ThenTheObserverReceivesThem(AsyncSignalKind kind)
    {
        await using var signal = kind.Create();
        AsyncSignalRecorder recorder = new();
        await using var subscription = await signal.Values.SubscribeAsync(recorder.OnNextAsync, null);
        using CancellationTokenSource cts = new();

        await signal.OnNextAsync(KindFirstValue, CancellationToken.None);
        await signal.OnNextAsync(KindSecondValue, cts.Token);

        await Assert.That(recorder.Values).Contains(KindFirstValue);
        await Assert.That(recorder.Values).Contains(KindSecondValue);
    }

    /// <summary>Verifies that resumable errors sent with the default token and with a caller's token both reach the observer.</summary>
    /// <param name="kind">The kind of signal.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(SignalKinds))]
    public async Task WhenAnySignalSendsResumableErrors_ThenTheObserverReceivesThem(AsyncSignalKind kind)
    {
        await using var signal = kind.Create();
        AsyncSignalRecorder recorder = new();
        await using var subscription = await signal.Values.SubscribeAsync(recorder.OnNextAsync, recorder.OnErrorResumeAsync);
        InvalidOperationException first = new("first");
        InvalidOperationException second = new("second");
        using CancellationTokenSource cts = new();

        await signal.OnErrorResumeAsync(first, CancellationToken.None);
        await signal.OnErrorResumeAsync(second, cts.Token);

        await Assert.That(recorder.Errors).Count().IsEqualTo(KindErrorCount);
        await Assert.That(recorder.Errors[0]).IsSameReferenceAs(first);
        await Assert.That(recorder.Errors[1]).IsSameReferenceAs(second);
    }

    /// <summary>Verifies that completing a signal hands its result to the observer.</summary>
    /// <param name="kind">The kind of signal.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(SignalKinds))]
    public async Task WhenAnySignalCompletes_ThenTheObserverReceivesTheResult(AsyncSignalKind kind)
    {
        await using var signal = kind.Create();
        AsyncSignalRecorder recorder = new();
        await using var subscription = await signal.Values.SubscribeAsync(recorder.OnNextAsync, null, recorder.OnCompletedAsync);

        await signal.OnCompletedAsync(Result.Success);

        var result = await recorder.Completed;
        await Assert.That(result.IsSuccess).IsTrue();
    }

    /// <summary>Verifies that after a signal completes, later values, resumable errors and a second completion are ignored.</summary>
    /// <param name="kind">The kind of signal.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(SignalKinds))]
    public async Task WhenAnySignalHasCompleted_ThenLaterNotificationsAreIgnored(AsyncSignalKind kind)
    {
        await using var signal = kind.Create();
        AsyncSignalRecorder recorder = new();
        await using var subscription = await recorder.SubscribeAsync(signal.Values);
        await signal.OnNextAsync(KindFirstValue, CancellationToken.None);
        await signal.OnCompletedAsync(Result.Success);
        await recorder.Completed;

        await signal.OnNextAsync(KindLateValue, CancellationToken.None);
        await signal.OnErrorResumeAsync(new InvalidOperationException("late"), CancellationToken.None);
        await signal.OnCompletedAsync(Result.Failure(new InvalidOperationException("second")));

        await Assert.That(recorder.Values).Contains(KindFirstValue);
        await Assert.That(recorder.Values).DoesNotContain(KindLateValue);
        await Assert.That(recorder.Errors).IsEmpty();
        await Assert.That(recorder.CompletionCount).IsEqualTo(1);
        await Assert.That((await recorder.Completed).IsSuccess).IsTrue();
    }

    /// <summary>Verifies that disposing a signal, and then its subscription, can each be repeated safely.</summary>
    /// <param name="kind">The kind of signal.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(SignalKinds))]
    public async Task WhenAnySignalIsDisposed_ThenDisposingAgainIsSafe(AsyncSignalKind kind)
    {
        var signal = kind.Create();
        AsyncSignalRecorder recorder = new();
        using CancellationTokenSource cts = new();
        var subscription = await signal.Values.SubscribeAsync(recorder.OnNextAsync, cts.Token);
        await signal.OnNextAsync(KindFirstValue, CancellationToken.None);

        await signal.DisposeAsync();
        await signal.DisposeAsync();
        await subscription.DisposeAsync();
        await subscription.DisposeAsync();

        await Assert.That(recorder.Values).Contains(KindFirstValue);
    }

    /// <summary>
    /// Verifies that a disposed signal of any kind delivers no later values or resumable errors to the observers it
    /// had. A replay-latest signal refuses them by throwing <see cref="OperationCanceledException"/>; the others drop
    /// their observers.
    /// </summary>
    /// <param name="kind">The kind of signal.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(SignalKinds))]
    public async Task WhenAnySignalIsDisposed_ThenLaterNotificationsAreNotDelivered(AsyncSignalKind kind)
    {
        var signal = kind.Create();
        AsyncSignalRecorder recorder = new();
        await using var subscription = await recorder.SubscribeAsync(signal.Values);
        await signal.OnNextAsync(KindFirstValue, CancellationToken.None);

        await signal.DisposeAsync();
        await SendIgnoringRefusalAsync(() => signal.OnNextAsync(KindLateValue, CancellationToken.None));
        await SendIgnoringRefusalAsync(() => signal.OnErrorResumeAsync(new InvalidOperationException("late"), CancellationToken.None));

        await Assert.That(recorder.Values).Contains(KindFirstValue);
        await Assert.That(recorder.Values).DoesNotContain(KindLateValue);
        await Assert.That(recorder.Errors).IsEmpty();
    }

    /// <summary>Sends a notification to a disposed signal, treating a refusal as the expected outcome.</summary>
    /// <param name="send">Sends the notification.</param>
    /// <returns>A task that finishes once the signal has accepted or refused the notification.</returns>
    private static async Task SendIgnoringRefusalAsync(Func<ValueTask> send)
    {
        try
        {
            await send();
        }
        catch (OperationCanceledException)
        {
            // A disposed replay-latest signal refuses new notifications this way, which is the outcome under test.
        }
    }
}
