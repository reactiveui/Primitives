// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Async.Advanced;

/// <summary>Subscribes operators that emit a seed value before subscribing their source.</summary>
internal static class SeededSubscription
{
    /// <summary>Links the witness to the downstream chain, emits the seed, then subscribes the source into the witness.</summary>
    /// <typeparam name="TSource">The source element type.</typeparam>
    /// <typeparam name="TResult">The emitted element type.</typeparam>
    /// <param name="source">The source to subscribe.</param>
    /// <param name="sink">The witness that receives the source.</param>
    /// <param name="observer">The downstream observer.</param>
    /// <param name="seed">The value emitted before the source is subscribed.</param>
    /// <param name="cancellationToken">The subscription token.</param>
    /// <returns>The witness, which owns the source subscription.</returns>
    internal static async ValueTask<IAsyncDisposable> SubscribeAsync<TSource, TResult>(
        IObservableAsync<TSource> source,
        IWitnessAsync<TSource> sink,
        IObserverAsync<TResult> observer,
        TResult seed,
        CancellationToken cancellationToken)
    {
        if (observer is IWitnessAsync<TResult> downstreamBase)
        {
            downstreamBase.LinkUpstreamCancellation(sink.InternalDisposedToken);
        }

        await observer.OnNextAsync(seed, cancellationToken).ConfigureAwait(false);

        var subscription = await source.SubscribeAsync(sink, cancellationToken).ConfigureAwait(false);
        await sink.AssignSourceSubscriptionAsync(subscription).ConfigureAwait(false);
        return sink;
    }
}
