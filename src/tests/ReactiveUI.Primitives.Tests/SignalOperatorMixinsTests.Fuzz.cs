// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;
using ReactiveUI.Primitives.Tests.Shared;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Fuzzes every operator with generated notification scripts and checks the observer rules hold.</summary>
public partial class SignalOperatorMixinsTests
{
    /// <summary>The count used by counting operators.</summary>
    private const int FuzzCount = 2;

    /// <summary>The value that threshold and membership operators look for.</summary>
    private const int FuzzProbe = 3;

    /// <summary>The value appended or used as a default.</summary>
    private const int FuzzFill = 9;

    /// <summary>The largest disposal point, in notifications sent across both sources.</summary>
    private const int FuzzDisposeLimit = 40;

    /// <summary>A short operator delay, in virtual time.</summary>
    private static readonly TimeSpan FuzzDelay = TimeSpan.FromSeconds(1);

    /// <summary>How far virtual time advances once the scripts have run, past every operator delay.</summary>
    private static readonly TimeSpan FuzzSettle = TimeSpan.FromHours(1);

    /// <summary>Gets the operators under fuzz as test data.</summary>
    /// <returns>One factory per operator.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IEnumerable<Func<FuzzOperator>> FuzzOperators() =>
        FuzzOperatorTable()
            .Concat(ArityFuzzOperators())
            .Concat(WindowAndTimeFuzzOperators())
            .Concat(FlattenAndRecoverFuzzOperators())
            .Concat(SourceFuzzOperators())
            .Concat(SpecialisedPathFuzzOperators())
            .Concat(SubjectAndWitnessFuzzOperators())
            .Concat(BuildingBlockFuzzOperators())
            .Select(static entry => (Func<FuzzOperator>)(() => entry));

    /// <summary>
    /// For random scripts on both sources, and a disposal at a random point, the operator never delivers after its end
    /// or after disposal, ends at most once, and never throws back into the sources.
    /// </summary>
    /// <param name="entry">The operator under fuzz.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodDataSource(nameof(FuzzOperators))]
    public async Task OperatorFollowsTheObserverRulesForAnyScript(FuzzOperator entry) =>
        await Assert.That(() => Gen.Select(NotificationScript.Gen, NotificationScript.Gen, Gen.Int[0, FuzzDisposeLimit])
            .Sample((first, second, disposeAt) => FollowsTheRules(entry, first, second, disposeAt))).ThrowsNothing();

    /// <summary>Runs one operator over two scripts, disposing after <paramref name="disposeAt"/> sent notifications.</summary>
    /// <param name="entry">The operator under fuzz.</param>
    /// <param name="first">The script for the primary source.</param>
    /// <param name="second">The script for the second source.</param>
    /// <param name="disposeAt">How many notifications to send before disposing; past the end means never.</param>
    /// <returns>Whether the observer rules held.</returns>
    private static bool FollowsTheRules(FuzzOperator entry, NotificationScript first, NotificationScript second, int disposeAt)
    {
        VirtualClock clock = new();
        Signal<int> primary = new();
        Signal<int> other = new();
        ProtocolWitness<int> witness = new();
        var subscription = entry.Build(primary, other, clock).Subscribe(witness);
        FuzzFeedCount count = new();
        DisposingObserver feed = new(primary, disposeAt, subscription, witness, count);
        DisposingObserver otherFeed = new(other, disposeAt, subscription, witness, count);
        InvalidOperationException error = new("Fuzzed failure");
        first.SendTo(feed, error);
        second.SendTo(otherFeed, error);
        clock.AdvanceBy(FuzzSettle);
        subscription.Dispose();
        witness.MarkDisposed();
        return witness.FollowedTheRules;
    }

    /// <summary>Lists the operators under fuzz.</summary>
    /// <returns>The named operators.</returns>
    private static FuzzOperator[] FuzzOperatorTable() =>
    [
        new("map", static (a, _, _) => a.Map(static v => v * FuzzCount)),
        new("map indexed", static (a, _, _) => a.MapIndexed(static (v, i) => v + i)),
        new("keep", static (a, _, _) => a.Keep(static v => v % FuzzCount == 0)),
        new("keep with state", static (a, _, _) => a.KeepWith(FuzzCount, static (count, v) => v % count == 0)),
        new("choose", static (a, _, _) => a.Choose(static v => (v > 0, -v))),
        new("skip", static (a, _, _) => a.Skip(FuzzCount)),
        new("take", static (a, _, _) => a.Take(FuzzProbe)),
        new("skip while", static (a, _, _) => a.SkipWhile(static v => v < 0)),
        new("take while", static (a, _, _) => a.TakeWhile(static v => v < FuzzFill)),
        new("distinct", static (a, _, _) => a.Distinct()),
        new("distinct by", static (a, _, _) => a.DistinctBy(static v => v % FuzzProbe)),
        new("unique", static (a, _, _) => a.Unique()),
        new("unique by", static (a, _, _) => a.UniqueBy(static v => v % FuzzProbe)),
        new("scan", static (a, _, _) => a.Scan(0, static (acc, v) => acc + v)),
        new("fold", static (a, _, _) => a.Fold(0, static (acc, v) => acc + v)),
        new("reduce", static (a, _, _) => a.Reduce(0, static (acc, v) => acc + v)),
        new("aggregate", static (a, _, _) => a.Aggregate(0, static (acc, v) => acc + v)),
        new("count", static (a, _, _) => a.Count()),
        new("long count", static (a, _, _) => a.LongCount().Map(static c => (int)c)),
        new("any", static (a, _, _) => a.Any().Map(static b => b ? 1 : 0)),
        new("all", static (a, _, _) => a.All(static v => v > -FuzzProbe).Map(static b => b ? 1 : 0)),
        new("contains", static (a, _, _) => a.Contains(FuzzProbe).Map(static b => b ? 1 : 0)),
        new("is empty", static (a, _, _) => a.IsEmpty().Map(static b => b ? 1 : 0)),
        new("default if empty", static (a, _, _) => a.DefaultIfEmpty(FuzzFill)),
        new("start with", static (a, _, _) => a.StartWith(1)),
        new("prepend", static (a, _, _) => a.Prepend(1)),
        new("append", static (a, _, _) => a.Append(FuzzFill)),
        new("ignore elements", static (a, _, _) => a.IgnoreElements()),
        new("collect array", static (a, _, _) => a.CollectArray().Map(static values => values.Length)),
        new("to array", static (a, _, _) => a.ToArray().Map(static values => values.Length)),
        new("tap", static (a, _, _) => a.Tap(static _ => { })),
        new("finally", static (a, _, _) => a.Finally(static () => { })),
        new("catch", static (a, b, _) => a.Catch<int, InvalidOperationException>(_ => b)),
        new("on error resume next", static (a, b, _) => a.OnErrorResumeNext(b)),
        new("retry", static (a, _, _) => a.Retry(FuzzCount)),
        new("serialize", static (a, _, _) => a.Serialize()),
        new("synchronize", static (a, _, _) => a.Synchronize()),
        new("as observable", static (a, _, _) => a.AsObservable()),
        new("concat", static (a, b, _) => a.Concat(b)),
        new("merge", static (a, b, _) => a.Merge(b)),
        new("zip", static (a, b, _) => a.Zip(b, static (x, y) => x + y)),
        new("with latest from", static (a, b, _) => a.WithLatestFrom(b, static (x, y) => x + y)),
        new("race", static (a, b, _) => new[] { a, b }.ToSignal().Race()),
        new("take until", static (a, b, _) => a.TakeUntil(b)),
        new("flat map", static (a, b, _) => a.FlatMap(_ => b)),
        new("switch map", static (a, b, _) => a.SwitchMap(_ => b)),
        new("delay", static (a, _, c) => a.Delay(FuzzDelay, c)),
        new("throttle", static (a, _, c) => a.Throttle(FuzzDelay, c)),
        new("timeout", static (a, _, c) => a.Timeout(FuzzDelay, c)),
        new("sample", static (a, _, c) => a.Sample(FuzzDelay, c)),
        new("observe on", static (a, _, c) => a.ObserveOn(c)),
        new("subscribe on", static (a, _, c) => a.SubscribeOn(c)),
        new("delay subscription", static (a, _, c) => a.DelaySubscription(FuzzDelay, c)),
    ];

    /// <summary>Forwards a script to a source and disposes the operator's subscription after a set number of notifications.</summary>
    /// <param name="target">The source to forward to.</param>
    /// <param name="disposeAt">How many notifications, counted across both feeds, before disposing.</param>
    /// <param name="subscription">The operator's subscription.</param>
    /// <param name="witness">The witness told when disposal happens.</param>
    /// <param name="count">The notification count shared by both feeds.</param>
    private sealed class DisposingObserver(
        IObserver<int> target,
        int disposeAt,
        IDisposable subscription,
        ProtocolWitness<int> witness,
        FuzzFeedCount count) : IObserver<int>
    {
        /// <inheritdoc/>
        public void OnNext(int value)
        {
            Step();
            target.OnNext(value);
        }

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            Step();
            target.OnError(error);
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
            Step();
            target.OnCompleted();
        }

        /// <summary>Counts a notification and disposes the subscription once the count reaches the disposal point.</summary>
        private void Step()
        {
            count.Sent++;
            if (count.Sent != disposeAt)
            {
                return;
            }

            subscription.Dispose();
            witness.MarkDisposed();
        }
    }

    /// <summary>The notifications sent so far across both feeds.</summary>
    private sealed class FuzzFeedCount
    {
        /// <summary>Gets or sets the notifications sent so far.</summary>
        public int Sent { get; set; }
    }

    /// <summary>An operator under fuzz, built over two sources and a virtual clock.</summary>
    /// <param name="Name">The operator name, shown in the test name.</param>
    /// <param name="Build">Builds the operator from the primary source, a second source and the clock.</param>
    public sealed record FuzzOperator(string Name, Func<IObservable<int>, IObservable<int>, VirtualClock, IObservable<int>> Build)
    {
        /// <inheritdoc/>
        public override string ToString() => Name;
    }
}
