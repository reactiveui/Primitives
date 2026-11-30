// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Linq;
using CsCheck;
using ReactiveUI.Primitives.Advanced;

namespace ReactiveUI.Primitives.Extensions.Tests;

/// <summary>Property-based checks that the retry operators behave like System.Reactive's Retry for sources that fail during Subscribe or later.</summary>
public partial class ReactiveExtensionsTests
{
    /// <summary>The attempt mode where the source fails before Subscribe returns.</summary>
    private const int SyncFailureMode = 0;

    /// <summary>The attempt mode where the source fails after Subscribe returns.</summary>
    private const int AsyncFailureMode = 1;

    /// <summary>The attempt mode where the source completes before Subscribe returns.</summary>
    private const int SyncCompletionMode = 2;

    /// <summary>The number of attempt modes.</summary>
    private const int ModeCount = 4;

    /// <summary>The most scripted attempts.</summary>
    private const int ScriptLengthMaximum = 8;

    /// <summary>The largest retry budget generated.</summary>
    private const int RetryBudgetMaximum = 6;

    /// <summary>Generates a mode for each attempt; attempts past the script complete at once.</summary>
    private static readonly Gen<List<int>> AttemptModes = Gen.Int[0, ModeCount - 1].List[0, ScriptLengthMaximum];

    /// <summary>OnErrorRetry and the delayed retries with no delay match Retry whatever mix of immediate and later failures the source produces.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task OnErrorRetry_WhenTheSourceFailsDuringSubscribeOrLater_ThenMatchesSystemReactiveRetry() =>
        await Assert.That(static () => Gen.Select(AttemptModes, Gen.Int[0, RetryBudgetMaximum]).Sample(static (modes, budget) =>
        {
            var unbounded = Observe(Observable.Retry, modes);
            var total = Observe(static source => Observable.Retry(source, RetryBudgetMaximum + 1), modes);
            var extra = Observe(source => Observable.Retry(source, budget + 1), modes);

            return unbounded.Equals(Observe(static source => source.OnErrorRetry(), modes))
                && unbounded.Equals(Observe(static source => source.RetryForeverWithDelay(TimeSpan.Zero), modes))
                && total.Equals(Observe(static source => source.OnErrorRetry(static (Exception _) => { }, RetryBudgetMaximum), modes))
                && extra.Equals(Observe(source => source.OnErrorRetry(static (Exception _) => { }, budget), modes))
                && extra.Equals(Observe(source => source.RetryWithBackoff(budget, TimeSpan.Zero), modes))
                && extra.Equals(Observe(source => source.RetryWithFixedDelay(budget, TimeSpan.Zero), modes))
                && extra.Equals(Observe(source => ReattemptSignal<int>.Create(source, budget), modes))
                && extra.Equals(Observe(source => ReattemptSignal<int>.CreateTotalRuns(source, budget + 1), modes));
        })).ThrowsNothing();

    /// <summary>Runs one scripted source through an operator and records what the subscriber saw.</summary>
    /// <param name="build">Applies the operator under test.</param>
    /// <param name="modes">How each attempt behaves.</param>
    /// <returns>The notifications received and the number of attempts started.</returns>
    private static RetryOutcome Observe(Func<IObservable<int>, IObservable<int>> build, List<int> modes)
    {
        ScriptedSource source = new(modes);
        List<string> events = [];
        using var subscription = build(source).Subscribe(
            value => events.Add($"N{value}"),
            static _ => { },
            () => events.Add("C"));
        source.Drain();
        return new(string.Join(",", events), source.Attempts);
    }

    /// <summary>What a subscriber saw from a scripted source.</summary>
    /// <param name="Events">The notifications in order.</param>
    /// <param name="Attempts">The number of attempts the source started.</param>
    private readonly record struct RetryOutcome(string Events, int Attempts);

    /// <summary>A source whose attempts fail or complete immediately or later, as scripted.</summary>
    /// <param name="modes">How each attempt behaves; attempts past the script complete at once.</param>
    private sealed class ScriptedSource(List<int> modes) : IObservable<int>
    {
        /// <summary>The attempts waiting to finish later.</summary>
        private readonly List<AttemptHandle> _pending = [];

        /// <summary>Gets the number of attempts started.</summary>
        public int Attempts { get; private set; }

        /// <inheritdoc/>
        public IDisposable Subscribe(IObserver<int> observer)
        {
            var attempt = Attempts;
            Attempts++;
            var mode = attempt < modes.Count ? modes[attempt] : SyncCompletionMode;
            AttemptHandle handle = new();
            observer.OnNext(attempt);
            if (mode == SyncFailureMode)
            {
                observer.OnError(new InvalidOperationException());
            }
            else if (mode == SyncCompletionMode)
            {
                observer.OnCompleted();
            }
            else
            {
                handle.Pending = () =>
                {
                    if (mode == AsyncFailureMode)
                    {
                        observer.OnError(new InvalidOperationException());
                    }
                    else
                    {
                        observer.OnCompleted();
                    }
                };
                _pending.Add(handle);
            }

            return handle;
        }

        /// <summary>Finishes every later attempt that is still subscribed, oldest first, including attempts started along the way.</summary>
        public void Drain()
        {
            while (_pending.Count > 0)
            {
                var next = _pending[0];
                _pending.RemoveAt(0);
                if (!next.Disposed)
                {
                    next.Pending?.Invoke();
                }
            }
        }
    }

    /// <summary>The subscription to one attempt.</summary>
    private sealed class AttemptHandle : IDisposable
    {
        /// <summary>Gets or sets the action that finishes the attempt later.</summary>
        public Action? Pending { get; set; }

        /// <summary>Gets a value indicating whether the subscriber unsubscribed from the attempt.</summary>
        public bool Disposed { get; private set; }

        /// <inheritdoc/>
        public void Dispose() => Disposed = true;
    }
}
