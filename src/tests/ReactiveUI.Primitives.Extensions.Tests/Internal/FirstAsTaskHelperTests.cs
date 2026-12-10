// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Linq;
using System.Reactive.Subjects;
using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Extensions.Tests.Internal;

/// <summary>Tests for <see cref = "FirstAsTaskHelper"/>, the first-value task bridge.</summary>
public class FirstAsTaskHelperTests
{
    /// <summary>Message of an error the helper is expected to drop.</summary>
    private const string IgnoredErrorMessage = "ignored";

    /// <summary>Value used by the latch-on-first-emission test.</summary>
    private const int FirstValue = 7;

    /// <summary>Value used by the latch-on-first-emission test to verify subsequent values are ignored.</summary>
    private const int SecondValue = 11;

    /// <summary>Verifies the helper faults the task when the source emits an error before any value.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSourceErrors_ThenTaskFaults()
    {
        InvalidOperationException expected = new("boom");
        var task = FirstAsTaskHelper.FirstAsTask(Observable.Throw<int>(expected));
        var ex = await Assert.That(() => task).ThrowsExactly<InvalidOperationException>();
        await Assert.That(ex).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies the helper faults the task when the source completes empty.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSourceCompletesEmpty_ThenTaskFaultsWithInvalidOperation()
    {
        var task = FirstAsTaskHelper.FirstAsTask(Observable.Empty<int>());
        await Assert.That(() => task).ThrowsExactly<InvalidOperationException>();
    }

    /// <summary>Verifies the task latches on the first emission and ignores subsequent values.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSourceEmitsMultiple_ThenTaskCompletesWithFirst()
    {
        Subject<int> subject = new();
        var task = FirstAsTaskHelper.FirstAsTask(subject);
        subject.OnNext(FirstValue);
        subject.OnNext(SecondValue);
        subject.OnCompleted();
        await Assert.That(await task).IsEqualTo(FirstValue);
    }

    /// <summary>Verifies the helper throws when the source argument is null.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    [Test]
    public void WhenSourceNull_ThenThrowsArgumentNullException() =>
        Assert.Throws<ArgumentNullException>(static () => FirstAsTaskHelper.FirstAsTask<int>(null!));

    /// <summary>Verifies a source that emits during <c>Subscribe</c>, before the subscription handle exists, completes the task
    /// and still has its subscription disposed once <c>Subscribe</c> returns it.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSyncSourceEmits_ThenLateSubscriptionIsDisposed()
    {
        const int Sentinel = 17;
        FlagDisposable subscription = new();
        EmitOnSubscribeObservable<int> source = new(Sentinel, subscription);

        var task = FirstAsTaskHelper.FirstAsTask(source);

        await Assert.That(await task).IsEqualTo(Sentinel);
        await Assert.That(subscription.IsDisposed).IsTrue();
    }

    /// <summary>Verifies emissions arriving after the task settles are silently ignored.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubjectErrorsThenLaterEvents_ThenLaterEventsIgnored()
    {
        Subject<int> subject = new();
        var task = FirstAsTaskHelper.FirstAsTask(subject);
        InvalidOperationException expected = new("first");
        subject.OnError(expected);
        subject.OnCompleted();
        subject.OnNext(FirstValue);
        var ex = await Assert.That(() => task).ThrowsExactly<InvalidOperationException>();
        await Assert.That(ex).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies a second <c>OnNext</c> from a source that keeps emitting is dropped by the latch.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSecondOnNextAfterFirstSettled_ThenIgnored()
    {
        InvasiveObservable<int> source = new();
        var task = FirstAsTaskHelper.FirstAsTask(source);
        source.Observer.OnNext(FirstValue);
        source.Observer.OnNext(SecondValue);
        source.Observer.OnError(new InvalidOperationException(IgnoredErrorMessage));
        source.Observer.OnCompleted();
        await Assert.That(await task).IsEqualTo(FirstValue);
    }

    /// <summary>Verifies that a second <c>OnError</c> arriving after the first is dropped.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSecondOnErrorAfterFirstSettled_ThenIgnored()
    {
        InvasiveObservable<int> source = new();
        var task = FirstAsTaskHelper.FirstAsTask(source);
        InvalidOperationException expected = new("first");
        source.Observer.OnError(expected);
        source.Observer.OnError(new InvalidOperationException(IgnoredErrorMessage));
        source.Observer.OnCompleted();
        var caught = await Assert.That(() => task).ThrowsExactly<InvalidOperationException>();
        await Assert.That(caught).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies that a second <c>OnCompleted</c> arriving after the first is dropped.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSecondOnCompletedAfterFirstSettled_ThenIgnored()
    {
        InvasiveObservable<int> source = new();
        var task = FirstAsTaskHelper.FirstAsTask(source);
        source.Observer.OnCompleted();
        source.Observer.OnCompleted();
        source.Observer.OnError(new InvalidOperationException(IgnoredErrorMessage));
        await Assert.That(() => task).ThrowsExactly<InvalidOperationException>();
    }

    /// <summary>Observable that captures its subscriber so a test can notify it directly.</summary>
    /// <typeparam name = "T">The element type.</typeparam>
    private sealed class InvasiveObservable<T> : IObservable<T>
    {
        /// <summary>The captured observer from the most recent subscription.</summary>
        private IObserver<T>? _observer;

        /// <summary>Gets the captured observer.</summary>
        public IObserver<T> Observer => _observer ?? throw new InvalidOperationException("No subscriber yet.");

        /// <inheritdoc/>
        public IDisposable Subscribe(IObserver<T> observer)
        {
            _observer = observer;
            return EmptyDisposable.Instance;
        }
    }

    /// <summary>Observable that emits one value inside <c>Subscribe</c>, before it returns its subscription.</summary>
    /// <typeparam name = "T">The element type.</typeparam>
    /// <param name="value">The value sent during subscribe.</param>
    /// <param name="subscription">The subscription returned afterwards.</param>
    private sealed class EmitOnSubscribeObservable<T>(T value, IDisposable subscription) : IObservable<T>
    {
        /// <inheritdoc/>
        public IDisposable Subscribe(IObserver<T> observer)
        {
            observer.OnNext(value);
            return subscription;
        }
    }
}
