// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Async.Disposables;
using ReactiveUI.Primitives.Async.Internal;

namespace ReactiveUI.Primitives.Async.Advanced;

/// <summary>Observer that forwards items from the source until a synchronous or asynchronous predicate returns true.</summary>
/// <typeparam name="T">The type of the elements in the source sequence.</typeparam>
[System.Diagnostics.DebuggerDisplay("PredicateStopCoordinator<T>: {_witness}")]
public sealed class PredicateStopCoordinator<T> : IWitnessAsync<T>
{
    /// <summary>The source sequence.</summary>
    private readonly IObservableAsync<T> _source;

    /// <summary>The synchronous stop predicate, or <see langword="null"/> when <see cref="_asyncPredicate"/> decides.</summary>
    private readonly Func<T, bool>? _predicate;

    /// <summary>The asynchronous stop predicate, used when <see cref="_predicate"/> is <see langword="null"/>.</summary>
    private readonly Func<T, CancellationToken, ValueTask<bool>>? _asyncPredicate;

    /// <summary>The token that completes the sequence when it fires.</summary>
    private readonly CancellationToken _stopToken;

    /// <summary>The downstream observer.</summary>
    private readonly IObserverAsync<T> _observer;

    /// <summary>The inner subscription handle.</summary>
    private IAsyncDisposable? _subscription;

    /// <summary>The registration that completes this sequence when the stop token fires.</summary>
    private CancellationTokenRegistration _stopRegistration;

    /// <summary>The notification gate, cancellation link and disposal state.</summary>
    private WitnessAsyncState _witness;

    /// <summary>Initializes a new instance of the <see cref="PredicateStopCoordinator{T}"/> class for a synchronous predicate.</summary>
    /// <param name="parent">The signal that owns this subscription.</param>
    /// <param name="observer">The downstream observer.</param>
    public PredicateStopCoordinator(PredicateStopSignal<T> parent, IObserverAsync<T> observer)
    {
        ArgumentExceptionHelper.ThrowIfNull(parent);
        ArgumentExceptionHelper.ThrowIfNull(observer);
        _source = parent.Source;
        _predicate = parent.Predicate;
        _stopToken = parent.StopToken;
        _observer = observer;
    }

    /// <summary>Initializes a new instance of the <see cref="PredicateStopCoordinator{T}"/> class for an asynchronous predicate.</summary>
    /// <param name="parent">The signal that owns this subscription.</param>
    /// <param name="observer">The downstream observer.</param>
    public PredicateStopCoordinator(AsyncPredicateStopSignal<T> parent, IObserverAsync<T> observer)
    {
        ArgumentExceptionHelper.ThrowIfNull(parent);
        ArgumentExceptionHelper.ThrowIfNull(observer);
        _source = parent.Source;
        _asyncPredicate = parent.AsyncPredicate;
        _stopToken = parent.StopToken;
        _observer = observer;
    }

    /// <inheritdoc/>
    ref WitnessAsyncState IWitnessState.Witness => ref _witness;

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueTask OnNextAsync(T value, CancellationToken cancellationToken) =>
        WitnessAsync.OnNextAsync(this, value, cancellationToken);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueTask OnErrorResumeAsync(Exception error, CancellationToken cancellationToken) =>
        WitnessAsync.OnErrorResumeAsync(this, error, cancellationToken);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueTask OnCompletedAsync(Result result) => WitnessAsync.OnCompletedAsync(this, result);

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await AsyncStopTokenHelper.DisposeStopRegistrationAsync(_stopRegistration).ConfigureAwait(false);
        await DisposableAsyncSlot.DisposeCoreAsync(ref _subscription, _witness.IsDisposingFromNotification).ConfigureAwait(false);
        await WitnessAsync.DisposeStateAsync(this).ConfigureAwait(false);
    }

    /// <summary>Subscribes to the source observable.</summary>
    /// <param name="cancellationToken">A token to cancel the subscription.</param>
    /// <returns>A task representing the asynchronous subscribe operation.</returns>
    internal async ValueTask SubscribeSourcesAsync(CancellationToken cancellationToken)
    {
        _stopRegistration = AsyncStopTokenHelper.WatchStopToken(
            this,
            static state => FireAndForgetHelper.Run(((PredicateStopCoordinator<T>)state!).CompleteAfterYieldAsync),
            _stopToken);
        var sub = await _source.SubscribeAsync(this, cancellationToken).ConfigureAwait(false);
        await DisposableAsyncSlot.AssignAsync(ref _subscription, sub).ConfigureAwait(false);
        if (AsyncStopTokenHelper.ShouldReleaseAfterSubscribe(this, _stopToken))
        {
            await DisposableAsyncSlot.DisposeAsync(ref _subscription).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    ValueTask IWitnessAsync<T>.OnNextAsyncCore(T value, CancellationToken cancellationToken)
    {
        // The synchronous predicate stays off the async state machine, so a non-matching value costs one delegate call.
        if (_predicate is null)
        {
            return OnNextWithAsyncPredicateAsync(value, cancellationToken);
        }

        return _predicate(value)
            ? SendThenCompleteAsync(value, cancellationToken)
            : _observer.OnNextAsync(value, cancellationToken);
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    ValueTask IWitnessAsync<T>.OnErrorResumeAsyncCore(Exception error, CancellationToken cancellationToken) =>
        _observer.OnErrorResumeAsync(error, cancellationToken);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    ValueTask IWitnessAsync<T>.OnCompletedAsyncCore(Result result) => _observer.OnCompletedAsync(result);

    /// <summary>Evaluates the asynchronous predicate, then forwards the value and stops when it matched.</summary>
    /// <param name="value">The source value.</param>
    /// <param name="cancellationToken">A token to cancel the predicate and forwarding.</param>
    /// <returns>A task representing the asynchronous delivery.</returns>
    private async ValueTask OnNextWithAsyncPredicateAsync(T value, CancellationToken cancellationToken)
    {
        if (await _asyncPredicate!(value, cancellationToken).ConfigureAwait(false))
        {
            await SendThenCompleteAsync(value, cancellationToken).ConfigureAwait(false);
            return;
        }

        await _observer.OnNextAsync(value, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Completes downstream and disposes the source subscription after yielding from the stop-token callback.</summary>
    /// <returns>A task representing the asynchronous completion.</returns>
    private async ValueTask CompleteAfterYieldAsync()
    {
        await Task.Yield();
        await OnCompletedAsync(Result.Success).ConfigureAwait(false);
        await DisposableAsyncSlot.DisposeAsync(ref _subscription).ConfigureAwait(false);
    }

    /// <summary>Forwards the inclusive stop element, completes downstream, and disposes upstream.</summary>
    /// <param name="value">The element that matched the stop predicate.</param>
    /// <param name="cancellationToken">A token to cancel forwarding.</param>
    /// <returns>A task representing the asynchronous delivery and teardown.</returns>
    private async ValueTask SendThenCompleteAsync(T value, CancellationToken cancellationToken)
    {
        await _observer.OnNextAsync(value, cancellationToken).ConfigureAwait(false);
        await _observer.OnCompletedAsync(Result.Success).ConfigureAwait(false);
        await DisposableAsyncSlot.DisposeFromNotificationAsync(ref _subscription).ConfigureAwait(false);
        await WitnessAsync.DisposeFromNotificationAsync(this).ConfigureAwait(false);
    }
}
