// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using ReactiveUI.Primitives.Extensions.Operators;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Tests sequential handlers, deferred completion, error forwarding, and disposal.</summary>
public class SubscribeAsyncObservableTests
{
    /// <summary>Synthetic error message attached to handler failures.</summary>
    private const string HandlerFailedMessage = "handler failed";

    /// <summary>Synthetic error message attached to source errors.</summary>
    private const string SourceErrorMessage = "source error";

    /// <summary>Verifies that values are handled in order and completion fires.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeAsyncProcessesValues_ThenInOrder()
    {
        const int First = 1;
        const int Second = 2;
        Subject<int> subject = new();
        List<int> results = [];
        TaskCompletionSource<bool> completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using var sub = subject.SubscribeSynchronous(
            x =>
            {
                results.Add(x);
                return default;
            },
            static _ => { },
            () => completed.TrySetResult(true));
        subject.OnNext(First);
        subject.OnNext(Second);
        subject.OnCompleted();
        var done = await completed.Task;
        await Assert.That(done).IsTrue();
        await Assert.That(results).IsCollectionEqualTo([First, Second]);
    }

    /// <summary>Verifies that a handler exception is forwarded to the error callback.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeAsyncHandlerThrows_ThenForwardsToOnError()
    {
        const int TriggerValue = 1;
        Subject<int> subject = new();
        TaskCompletionSource<Exception> faulted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        InvalidOperationException expected = new(HandlerFailedMessage);
        using var sub =
            subject.SubscribeSynchronous(_ => ValueTask.FromException(expected), ex => faulted.TrySetResult(ex));
        subject.OnNext(TriggerValue);
        var caught = await faulted.Task;
        await Assert.That(caught).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies a handler exception is swallowed when no error callback is supplied.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeAsyncHandlerThrowsWithoutOnError_ThenNoExceptionEscapes()
    {
        const int TriggerValue = 1;
        Subject<int> subject = new();
        var handlerRan = 0;
        using var sub = subject.SubscribeSynchronous(_ =>
        {
            handlerRan++;
            return ValueTask.FromException(new InvalidOperationException(HandlerFailedMessage));
        });
        subject.OnNext(TriggerValue);
        await Assert.That(handlerRan).IsEqualTo(1);
    }

    /// <summary>Verifies that source errors are forwarded to the error callback.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeAsyncSourceErrors_ThenForwardsToOnError()
    {
        Subject<int> subject = new();
        Exception? caught = null;
        InvalidOperationException expected = new(SourceErrorMessage);
        using var sub = subject.SubscribeSynchronous(static _ => default, ex => caught = ex);
        subject.OnError(expected);
        await Assert.That(caught).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies that completion arriving while a handler is in flight defers completion until the handler finishes.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeAsyncCompletesWhileProcessing_ThenDeferredCompletion()
    {
        const int Value = 7;
        Subject<int> subject = new();

        // The gate completes its continuations inline, so releasing it drains the pump before control returns.
        TaskCompletionSource<bool> gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using var sub = subject.SubscribeSynchronous(
            async _ => await gate.Task.ConfigureAwait(false),
            () => completed.TrySetResult(true));
        subject.OnNext(Value);
        subject.OnCompleted();

        // The handler is parked on the gate, so completion cannot have been signalled yet.
        await Assert.That(completed.Task.IsCompleted).IsFalse();
        gate.SetResult(true);
        var done = await completed.Task;
        await Assert.That(done).IsTrue();
    }

    /// <summary>Verifies deferred completion with no completion callback takes the null-callback path.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeAsyncCompletesWhileProcessingWithoutCallback_ThenNoExceptionEscapes()
    {
        const int Value = 7;
        Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using SubscribeAsyncObservable<int> subscription = new(subject, _ => new ValueTask(gate.Task), null, null);
        var processing = subscription.OnNextAsync(Value);
        subject.OnCompleted();
        gate.SetResult();
        await processing;
        await Assert.That(processing.IsCompletedSuccessfully).IsTrue();
    }

    /// <summary>Verifies disposal during an in-flight handler suppresses deferred terminal callbacks.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeAsyncDisposedDuringInFlight_ThenSuppressesCompletionAndError()
    {
        const int Value = 7;
        Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Exception? caught = null;
        var completedCount = 0;
        SubscribeAsyncObservable<int> subscription = new(
            subject,
            async _ =>
            {
                await gate.Task.ConfigureAwait(false);
                throw new InvalidOperationException(HandlerFailedMessage);
            },
            ex => caught = ex,
            () => completedCount++);
        var processing = subscription.OnNextAsync(Value);
        subject.OnCompleted();
        subscription.Dispose();
        gate.SetResult();
        await processing;
        await Assert.That(caught).IsNull();
        await Assert.That(completedCount).IsEqualTo(0);
    }

    /// <summary>Verifies disposal between queued values stops the pump before the next handler runs.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeAsyncDisposedBetweenQueuedValues_ThenStopsBeforeTheNextHandler()
    {
        const int First = 1;
        const int Second = 2;
        Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> handled = [];
        SubscribeAsyncObservable<int> subscription = new(
            subject,
            value =>
            {
                handled.Add(value);
                return new ValueTask(gate.Task);
            },
            null,
            null);
        var processing = subscription.OnNextAsync(First);
        _ = subscription.OnNextAsync(Second);

        subscription.Dispose();
        gate.SetResult();
        await processing;

        await Assert.That(handled).IsCollectionEqualTo([First]);
    }

    /// <summary>Verifies that disposing the subscription stops further handler invocations.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeAsyncDisposed_ThenStopsProcessing()
    {
        const int IgnoredValue = 1;
        Subject<int> subject = new();
        var handlerRan = 0;
        var sub = subject.SubscribeSynchronous(value =>
        {
            _ = Interlocked.Increment(ref handlerRan);
            return default;
        });
        sub.Dispose();
        subject.OnNext(IgnoredValue);
        await Assert.That(Volatile.Read(ref handlerRan)).IsEqualTo(0);
    }

    /// <summary>Verifies that <c>OnNext</c>, <c>OnError</c> and a duplicate <c>OnCompleted</c>
    /// arriving after the source has already completed are silently dropped.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenEventsAfterCompleted_ThenDropped()
    {
        SyncDirectSource<int> source = new();
        List<int> values = [];
        Exception? caught = null;
        var completedCount = 0;
        using var sub = source.SubscribeSynchronous(
            x =>
            {
                values.Add(x);
                return default;
            },
            ex => caught = ex,
            () => completedCount++);
        source.Observer.OnCompleted();
        source.Observer.OnNext(1);
        source.Observer.OnError(new InvalidOperationException("late"));
        source.Observer.OnCompleted();
        await Assert.That(completedCount).IsEqualTo(1);
        await Assert.That(values).IsEmpty();
        await Assert.That(caught).IsNull();
    }

    /// <summary>Verifies that an <c>OnCompleted</c> arriving after a prior <c>OnError</c> is silently dropped.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenOnCompletedAfterError_ThenDropped()
    {
        SyncDirectSource<int> source = new();
        Exception? caught = null;
        var completedCount = 0;
        InvalidOperationException expected = new("first");
        using var sub = source.SubscribeSynchronous(static _ => default, ex => caught = ex, () => completedCount++);
        source.Observer.OnError(expected);
        source.Observer.OnCompleted();
        await Assert.That(caught).IsSameReferenceAs(expected);
        await Assert.That(completedCount).IsEqualTo(0);
    }

    /// <summary>Verifies a source error during an in-flight handler drops queued values and never runs completion.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSourceErrorsWhileProcessing_ThenQueuedValuesAndCompletionAreDropped()
    {
        const int First = 1;
        const int Queued = 2;
        Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> handled = [];
        List<Exception> errors = [];
        var completedCount = 0;
        using SubscribeAsyncObservable<int> subscription = new(
            subject,
            value =>
            {
                handled.Add(value);
                return new ValueTask(gate.Task);
            },
            errors.Add,
            () => completedCount++);
        var processing = subscription.OnNextAsync(First);
        _ = subscription.OnNextAsync(Queued);
        InvalidOperationException expected = new(SourceErrorMessage);
        subject.OnError(expected);
        gate.SetResult();
        await processing;

        await Assert.That(handled).IsCollectionEqualTo([First]);
        await Assert.That(errors.Count).IsEqualTo(1);
        await Assert.That(errors[0]).IsSameReferenceAs(expected);
        await Assert.That(completedCount).IsEqualTo(0);
    }

    /// <summary>Verifies an in-flight handler that fails after a source error does not raise a second error.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenHandlerFailsAfterSourceError_ThenErrorCallbackRunsOnce()
    {
        const int Value = 1;
        Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<Exception> errors = [];
        using SubscribeAsyncObservable<int> subscription = new(
            subject,
            async _ =>
            {
                await gate.Task.ConfigureAwait(false);
                throw new InvalidOperationException(HandlerFailedMessage);
            },
            errors.Add,
            null);
        var processing = subscription.OnNextAsync(Value);
        InvalidOperationException expected = new(SourceErrorMessage);
        subject.OnError(expected);
        gate.SetResult();
        await processing;

        await Assert.That(errors.Count).IsEqualTo(1);
        await Assert.That(errors[0]).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies one value past the pending limit sends an error, drops the queue and unsubscribes.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenMoreValuesWaitThanTheLimit_ThenErrorsAndUnsubscribes()
    {
        const int First = 1;
        const int Queued = 2;
        const int Overflow = 3;
        Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> handled = [];
        List<Exception> errors = [];
        using var sub = subject.SubscribeAsync(
            value =>
            {
                handled.Add(value);
                return new ValueTask(gate.Task);
            },
            errors.Add,
            null,
            1);

        subject.OnNext(First);
        subject.OnNext(Queued);
        subject.OnNext(Overflow);
        gate.SetResult();

        await Assert.That(errors.Count).IsEqualTo(1);
        await Assert.That(errors[0]).IsTypeOf<InvalidOperationException>();
        await Assert.That(subject.HasObservers).IsFalse();
        await Assert.That(handled).IsCollectionEqualTo([First]);
    }

    /// <summary>Verifies a <see langword="null"/> limit queues every value while a handler runs.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenLimitIsNull_ThenEveryWaitingValueIsHandled()
    {
        const int ValueCount = 5;
        Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> handled = [];
        using var sub = subject.SubscribeAsync(
            async value =>
            {
                await gate.Task.ConfigureAwait(false);
                handled.Add(value);
            },
            null,
            () => completed.TrySetResult(),
            null);

        for (var i = 0; i < ValueCount; i++)
        {
            subject.OnNext(i);
        }

        subject.OnCompleted();
        gate.SetResult();
        await completed.Task;

        await Assert.That(handled.Count).IsEqualTo(ValueCount);
    }

    /// <summary>Verifies a zero limit is rejected when subscribing.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenLimitIsZero_ThenThrows()
    {
        Subject<int> subject = new();

        await Assert.That(() => subject.SubscribeAsync(static _ => default, null, null, 0))
            .ThrowsExactly<ArgumentOutOfRangeException>();
    }
}
