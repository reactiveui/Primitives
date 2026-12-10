// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Async.Signals;
using ReactiveUI.Primitives.Tests.Shared;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Fuzzes the async operators with generated notification scripts and checks the async observer rules hold.</summary>
public sealed partial class SignalAsyncExtensionsTests
{
    /// <summary>The count used by counting operators.</summary>
    private const int FuzzCount = 2;

    /// <summary>The value that threshold operators look for.</summary>
    private const int FuzzProbe = 3;

    /// <summary>The value prepended or used as a seed.</summary>
    private const int FuzzFill = 9;

    /// <summary>Script values divisible by this are sent as resumable errors instead of values.</summary>
    private const int FuzzResumeEvery = 7;

    /// <summary>The largest disposal point, in notifications sent across both sources.</summary>
    private const int FuzzDisposeLimit = 40;

    /// <summary>Gets the async operators under fuzz as test data.</summary>
    /// <returns>One factory per operator.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IEnumerable<Func<AsyncFuzzOperator>> AsyncFuzzOperators() =>
        AsyncFuzzOperatorTable()
            .Concat(ArityAsyncFuzzOperators())
            .Concat(SharingAsyncFuzzOperators())
            .Concat(TimedAsyncFuzzOperators())
            .Concat(SourceAsyncFuzzOperators())
            .Select(static entry => (Func<AsyncFuzzOperator>)(() => entry));

    /// <summary>
    /// For random scripts on both sources, with resumable errors mixed in and a disposal at a random point, the
    /// operator never delivers after its completion or after disposal, completes at most once, and never throws back
    /// into the sources.
    /// </summary>
    /// <param name="entry">The operator under fuzz.</param>
    /// <param name="cancellationToken">Cancelled by the timeout, so an operator that hangs fails under its own name.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Timeout(60_000)]
    [MethodDataSource(nameof(AsyncFuzzOperators))]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task AsyncOperatorFollowsTheObserverRulesForAnyScript(AsyncFuzzOperator entry, CancellationToken cancellationToken) =>
        Gen.Select(NotificationScript.Gen, NotificationScript.Gen, Gen.Int[0, FuzzDisposeLimit])
            .SampleAsync((first, second, disposeAt) =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                return FollowsTheRulesAsync(entry, first, second, disposeAt);
            });

    /// <summary>Runs one operator over two scripts, disposing after <paramref name="disposeAt"/> sent notifications.</summary>
    /// <param name="entry">The operator under fuzz.</param>
    /// <param name="first">The script for the primary source.</param>
    /// <param name="second">The script for the second source.</param>
    /// <param name="disposeAt">How many notifications to send before disposing; past the end means never.</param>
    /// <returns>A task that completes once the scripts have run.</returns>
    /// <exception cref="InvalidOperationException">The operator broke the async observer rules.</exception>
    private static async Task FollowsTheRulesAsync(AsyncFuzzOperator entry, NotificationScript first, NotificationScript second, int disposeAt)
    {
        SerialSignalAsync<int> primary = new();
        SerialSignalAsync<int> other = new();
        AsyncProtocolWitness witness = new();
        var subscription = await entry.Build(primary, other).SubscribeAsync(witness, CancellationToken.None);
        AsyncFuzzFeed feed = new(subscription, witness, disposeAt);
        await feed.SendAsync(primary, first);
        await feed.SendAsync(other, second);
        await subscription.DisposeAsync();
        witness.MarkDisposed();

        // Disposal must be safe to repeat, whatever already disposed the subscription.
        await subscription.DisposeAsync();
        if (!witness.FollowedTheRules)
        {
            throw new InvalidOperationException($"{entry.Name} broke the async observer rules.");
        }
    }

    /// <summary>Lists the async operators under fuzz.</summary>
    /// <returns>The named operators.</returns>
    private static AsyncFuzzOperator[] AsyncFuzzOperatorTable() =>
    [
        new("map", static (a, _) => a.Map(static v => v * FuzzCount)),
        new("map async", static (a, _) => a.Map(static (v, _) => new ValueTask<int>(v + 1))),
        new("select", static (a, _) => a.Select(static v => v - 1)),
        new("keep", static (a, _) => a.Keep(static v => v % FuzzCount == 0)),
        new("keep async", static (a, _) => a.Keep(static (v, _) => new ValueTask<bool>(v > 0))),
        new("map then keep", static (a, _) => a.Map(static v => v + 1).Keep(static v => v > 0)),
        new("keep then map", static (a, _) => a.Keep(static v => v > 0).Map(static v => v + 1)),
        new("map then map", static (a, _) => a.Map(static v => v + 1).Map(static v => v * FuzzCount)),
        new("keep then keep", static (a, _) => a.Keep(static v => v > -FuzzFill).Keep(static v => v < FuzzFill)),
        new("skip", static (a, _) => a.Skip(FuzzCount)),
        new("take", static (a, _) => a.Take(FuzzProbe)),
        new("skip while", static (a, _) => a.SkipWhile(static v => v < 0)),
        new("skip while async", static (a, _) => a.SkipWhile(static (v, _) => new ValueTask<bool>(v < 0))),
        new("take while", static (a, _) => a.TakeWhile(static v => v < FuzzFill)),
        new("take while async", static (a, _) => a.TakeWhile(static (v, _) => new ValueTask<bool>(v < FuzzFill))),
        new("distinct", static (a, _) => a.Distinct()),
        new("distinct by", static (a, _) => a.DistinctBy(static v => v % FuzzProbe)),
        new("unique", static (a, _) => a.Unique()),
        new("unique by", static (a, _) => a.UniqueBy(static v => v % FuzzProbe)),
        new("distinct until changed", static (a, _) => a.DistinctUntilChanged()),
        new("scan", static (a, _) => a.Scan(0, static (acc, v) => acc + v)),
        new("fold", static (a, _) => a.Fold(0, static (acc, v) => acc + v)),
        new("fold async", static (a, _) => a.Fold(0, static (acc, v, _) => new ValueTask<int>(acc + v))),
        new("start with", static (a, _) => a.StartWith(1)),
        new("prepend", static (a, _) => a.Prepend(FuzzFill)),
        new("tap", static (a, _) => a.Tap(static _ => { })),
        new("do", static (a, _) => a.Do()),
        new("on dispose", static (a, _) => a.OnDispose(static () => { })),
        new("on error resume as failure", static (a, _) => a.OnErrorResumeAsFailure()),
        new("catch", static (a, b) => a.Catch(_ => b)),
        new("recover", static (a, b) => a.Recover(_ => b)),
        new("resume", static (a, b) => a.Resume(b)),
        new("rescue", static (a, b) => a.Rescue(_ => b)),
        new("retry", static (a, _) => a.Retry(FuzzCount)),
        new("reattempt", static (a, _) => a.Reattempt(FuzzCount)),
        new("blend", static (a, b) => a.Blend(b)),
        new("merge sources", static (a, b) => new[] { a, b }.Merge()),
        new("chain", static (a, b) => a.Chain(b)),
        new("concat sources", static (a, b) => new[] { a, b }.Concat()),
        new("zip", static (a, b) => a.Zip(b, static (x, y) => x + y)),
        new("flat map", static (a, b) => a.FlatMap(_ => b)),
        new("switch", static (a, b) => a.Map(_ => b).Switch()),
        new("take until other", static (a, b) => a.TakeUntil(b)),
        new("take until predicate", static (a, _) => a.TakeUntil(static v => v > FuzzFill)),
        new("take until async predicate", static (a, _) => a.TakeUntil(static (v, _) => new ValueTask<bool>(v < -FuzzFill))),
        new("cast", static (a, _) => a.Map(static v => (object)Text(v)).Cast<object, string>().Map(static s => s.Length)),
        new("of type", static (a, _) => a.Map(static v => v % FuzzCount == 0 ? Text(v) : (object)v).OfType<object, string>().Map(static s => s.Length)),
    ];

    /// <summary>Formats a value as invariant text.</summary>
    /// <param name="value">The value to format.</param>
    /// <returns>The text.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string Text(int value) => value.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>Checks the async observer rules: nothing after completion or disposal, and at most one completion.</summary>
    private sealed class AsyncProtocolWitness : IObserverAsync<int>
    {
        /// <summary>The completions received.</summary>
        private int _completions;

        /// <summary>Whether the subscription has been disposed.</summary>
        private bool _disposed;

        /// <summary>Whether a notification arrived when it must not.</summary>
        private bool _broke;

        /// <summary>Gets a value indicating whether the operator followed the rules.</summary>
        internal bool FollowedTheRules => !_broke && _completions <= 1;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnNextAsync(int value, CancellationToken cancellationToken) => Arrive();

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnErrorResumeAsync(Exception error, CancellationToken cancellationToken) => Arrive();

        /// <inheritdoc/>
        public ValueTask OnCompletedAsync(Result result)
        {
            _broke |= _disposed;
            _completions++;
            return default;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask DisposeAsync() => default;

        /// <summary>Records that the subscription was disposed, after which nothing may arrive.</summary>
        internal void MarkDisposed() => _disposed = true;

        /// <summary>Records a value or resumable error, which must not follow completion or disposal.</summary>
        /// <returns>A completed task.</returns>
        private ValueTask Arrive()
        {
            _broke |= _completions > 0 || _disposed;
            return default;
        }
    }

    /// <summary>Sends scripts to the sources and disposes the operator's subscription after a set number of notifications.</summary>
    /// <param name="subscription">The operator's subscription.</param>
    /// <param name="witness">The witness told when disposal happens.</param>
    /// <param name="disposeAt">How many notifications, counted across both sources, before disposing.</param>
    private sealed class AsyncFuzzFeed(IAsyncDisposable subscription, AsyncProtocolWitness witness, int disposeAt)
    {
        /// <summary>The notifications sent so far.</summary>
        private int _sent;

        /// <summary>Sends a script, mapping values divisible by <see cref="FuzzResumeEvery"/> to resumable errors.</summary>
        /// <param name="target">The source to send to.</param>
        /// <param name="script">The script to send.</param>
        /// <returns>A task that completes once the script is sent.</returns>
        internal async Task SendAsync(SerialSignalAsync<int> target, NotificationScript script)
        {
            foreach (var value in script.Values)
            {
                await StepAsync();
                if (value % FuzzResumeEvery == 0)
                {
                    await target.OnErrorResumeAsync(new InvalidOperationException("Fuzzed resumable error"), CancellationToken.None);
                    continue;
                }

                await target.OnNextAsync(value, CancellationToken.None);
            }

            if (script.Ending == ScriptEnding.Open)
            {
                return;
            }

            await StepAsync();
            var result = script.Ending == ScriptEnding.Completed ? Result.Success : Result.Failure(new InvalidOperationException("Fuzzed failure"));
            await target.OnCompletedAsync(result);
        }

        /// <summary>Counts a notification and disposes the subscription once the count reaches the disposal point.</summary>
        /// <returns>A task that completes once any disposal finishes.</returns>
        private async ValueTask StepAsync()
        {
            _sent++;
            if (_sent != disposeAt)
            {
                return;
            }

            await subscription.DisposeAsync();
            witness.MarkDisposed();
        }
    }

    /// <summary>An async operator under fuzz, built over two sources.</summary>
    /// <param name="Name">The operator name, shown in the test name.</param>
    /// <param name="Build">Builds the operator from the primary source and a second source.</param>
    public sealed record AsyncFuzzOperator(string Name, Func<IObservableAsync<int>, IObservableAsync<int>, IObservableAsync<int>> Build)
    {
        /// <inheritdoc/>
        public override string ToString() => Name;
    }
}
