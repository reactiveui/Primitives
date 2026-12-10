// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Tests for <see cref="WitnessAsync"/> disposal, completion and error routing.</summary>
public sealed class WitnessAsyncTests
{
    /// <summary>Verifies renamed <see cref = "IWitnessAsync{T}"/> disposal members track and dispose an assigned source subscription.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ObserverAsyncRenamedDisposalMembersTrackAssignedSubscription()
    {
        var disposed = 0;
        RenameCoverageWitness observer = new();
        await Assert.That(observer.HasDisposed).IsFalse();
        await observer.AssignSourceSubscriptionAsync(new CallbackAsyncDisposable(() => disposed++))
            .ConfigureAwait(false);
        await observer.DisposeAsync().ConfigureAwait(false);
        await Assert.That(observer.HasDisposed).IsTrue();
        await Assert.That(disposed).IsEqualTo(1);
    }

    /// <summary>Verifies observer disposal reports failures thrown by the assigned source subscription.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ObserverAsyncDisposeReportsAssignedSubscriptionFailure()
    {
        using UnhandledExceptionCapture unhandled = new();
        InvalidOperationException expected = new("assigned-dispose");
        RenameCoverageWitness observer = new();
        await observer.AssignSourceSubscriptionAsync(new ThrowingAsyncDisposable(expected)).ConfigureAwait(false);
        await observer.DisposeAsync().ConfigureAwait(false);
        var reported = await unhandled.WaitForAsync(expected.Message).ConfigureAwait(false);
        await Assert.That(reported).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies renamed <see cref = "WitnessAsync.RouteObserverErrorCoreAsync{T}"/> routes canceled and thrown handlers through the unhandled exception hook.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task RouteObserverErrorAsyncReportsCanceledAndThrownHandlerPaths()
    {
        using UnhandledExceptionCapture unhandled = new();
        RenameCoverageWitness canceledObserver = new();
        InvalidOperationException canceledError = new("route-canceled");
        using CancellationTokenSource cancellation = new();
        await cancellation.CancelAsync().ConfigureAwait(false);
        await canceledObserver.RouteObserverErrorAsync(canceledError, cancellation.Token).ConfigureAwait(false);
        var canceledReported = await unhandled.WaitForAsync(canceledError.Message)
            .ConfigureAwait(false);
        await Assert.That(canceledReported).IsSameReferenceAs(canceledError);
        InvalidOperationException operationCanceledError = new("route-operation-canceled");
        RenameCoverageWitness operationCanceledObserver = new(static (_, _) => throw new OperationCanceledException());
        await operationCanceledObserver.RouteObserverErrorAsync(operationCanceledError, CancellationToken.None)
            .ConfigureAwait(false);
        var operationCanceledReported = await unhandled
            .WaitForAsync(operationCanceledError.Message).ConfigureAwait(false);
        await Assert.That(operationCanceledReported).IsSameReferenceAs(operationCanceledError);
        InvalidOperationException handlerError = new("route-handler");
        RenameCoverageWitness throwingObserver = new((_, _) => throw handlerError);
        await throwingObserver.RouteObserverErrorAsync(new InvalidOperationException("source"), CancellationToken.None)
            .ConfigureAwait(false);
        var handlerReported = await unhandled.WaitForAsync(handlerError.Message)
            .ConfigureAwait(false);
        await Assert.That(handlerReported).IsSameReferenceAs(handlerError);
    }

    /// <summary>Verifies completion slow-path failures are routed through the renamed unhandled exception hook.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ObserverAsyncCompletionSlowPathReportsThrownCompletion()
    {
        using UnhandledExceptionCapture unhandled = new();
        InvalidOperationException expected = new("completion-slow");
        RenameCoverageWitness observer = new(onCompleted: _ => new(Task.FromException(expected)));
        await observer.OnCompletedAsync(Result.Success).ConfigureAwait(false);
        var reported = await unhandled.WaitForAsync(expected.Message).ConfigureAwait(false);
        await Assert.That(reported).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies a synchronously cancelled observer callback exits the observer call.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenObserverOnNextThrowsOperationCanceledSynchronously_ThenCallCompletes()
    {
        CancelOnNextObserver observer = new();
        await observer.OnNextAsync(1, CancellationToken.None);
        await Assert.That(observer.Cancelled).IsTrue();
    }

    /// <summary>Verifies that an overlapping call from a different thread identifier is rejected and reported.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenObserverCalledConcurrentlyFromDifferentThread_ThenUnhandledExceptionReported()
    {
        const int FirstThreadId = 1;
        const int SecondThreadId = 2;
        using UnhandledExceptionCapture capture = new();
        await using CallbackWitnessAsync<int> observer = new(static (_, _) => default);
        var entered = observer.TryEnterOnSomethingCall(FirstThreadId, CancellationToken.None, out var scope);
        var concurrentEntered = observer.TryEnterOnSomethingCall(SecondThreadId, CancellationToken.None, out var rejectedScope);
        scope.Dispose();
        rejectedScope.Dispose();
        _ = observer.ExitOnSomethingCall();
        await Assert.That(entered).IsTrue();
        await Assert.That(concurrentEntered).IsFalse();
        var reported = await capture.WaitForAsync(
            static exception => exception is ConcurrentWitnessCallsException);
        await Assert.That(reported).IsNotNull();
    }

    /// <summary>Test observer exposing the renamed internal observer members.</summary>
    /// <param name = "onError">Optional error handler used by <see cref = "IWitnessAsync{T}.OnErrorResumeAsyncCore"/>.</param>
    /// <param name = "onCompleted">Optional completion handler used by <see cref = "IWitnessAsync{T}.OnCompletedAsyncCore"/>.</param>
    [DebuggerDisplay("RenameCoverageWitness: {_witness}")]
    private sealed class RenameCoverageWitness(
        Func<Exception, CancellationToken, ValueTask>? onError = null,
        Func<Result, ValueTask>? onCompleted = null) : IWitnessAsync<int>
    {
        /// <summary>The notification gate, cancellation link and disposal state.</summary>
        private WitnessAsyncState _witness;

        /// <inheritdoc/>
        ref WitnessAsyncState IWitnessState.Witness => ref _witness;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnNextAsync(int value, CancellationToken cancellationToken) =>
            WitnessAsync.OnNextAsync(this, value, cancellationToken);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnErrorResumeAsync(Exception error, CancellationToken cancellationToken) =>
            WitnessAsync.OnErrorResumeAsync(this, error, cancellationToken);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnCompletedAsync(Result result) => WitnessAsync.OnCompletedAsync(this, result);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask DisposeAsync() => WitnessAsync.DisposeStateAsync(this);

        /// <inheritdoc/>
        ValueTask IWitnessAsync<int>.OnCompletedAsyncCore(Result result) => onCompleted?.Invoke(result) ?? default;

        /// <inheritdoc/>
        ValueTask IWitnessAsync<int>.OnErrorResumeAsyncCore(Exception error, CancellationToken cancellationToken) =>
            onError?.Invoke(error, cancellationToken) ?? default;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        ValueTask IWitnessAsync<int>.OnNextAsyncCore(int value, CancellationToken cancellationToken) => default;
    }

    /// <summary>Async disposable that invokes a callback when disposed.</summary>
    /// <param name = "onDispose">The callback invoked during disposal.</param>
    private sealed class CallbackAsyncDisposable(Action onDispose) : IAsyncDisposable
    {
        /// <inheritdoc/>
        /// <returns>A task representing the asynchronous operation.</returns>
        public ValueTask DisposeAsync()
        {
            onDispose();
            return default;
        }
    }

    /// <summary>Async disposable that throws the supplied exception when disposed.</summary>
    /// <param name = "error">The exception thrown during disposal.</param>
    private sealed class ThrowingAsyncDisposable(Exception error) : IAsyncDisposable
    {
        /// <inheritdoc/>
        /// <returns>A task representing the asynchronous operation.</returns>
        [SuppressMessage("Maintainability", "SST1485:Members that must not throw should not throw", Justification = "The throwing disposal is the behaviour under test.")]
        public ValueTask DisposeAsync() => throw error;
    }

    /// <summary>Observer that throws cancellation synchronously from OnNext.</summary>
    [DebuggerDisplay("CancelOnNextObserver: {_witness}")]
    private sealed class CancelOnNextObserver : IWitnessAsync<int>
    {
        /// <summary>The notification gate, cancellation link and disposal state.</summary>
        private WitnessAsyncState _witness;

        /// <summary>Gets a value indicating whether the cancellation path ran.</summary>
        public bool Cancelled { get; private set; }

        /// <inheritdoc/>
        ref WitnessAsyncState IWitnessState.Witness => ref _witness;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnNextAsync(int value, CancellationToken cancellationToken) =>
            WitnessAsync.OnNextAsync(this, value, cancellationToken);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnErrorResumeAsync(Exception error, CancellationToken cancellationToken) =>
            WitnessAsync.OnErrorResumeAsync(this, error, cancellationToken);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnCompletedAsync(Result result) => WitnessAsync.OnCompletedAsync(this, result);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask DisposeAsync() => WitnessAsync.DisposeStateAsync(this);

        /// <inheritdoc/>
        ValueTask IWitnessAsync<int>.OnNextAsyncCore(int value, CancellationToken cancellationToken)
        {
            Cancelled = true;
            throw new OperationCanceledException(cancellationToken);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        ValueTask IWitnessAsync<int>.OnErrorResumeAsyncCore(Exception error, CancellationToken cancellationToken) =>
            default;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        ValueTask IWitnessAsync<int>.OnCompletedAsyncCore(Result result) => default;
    }
}
